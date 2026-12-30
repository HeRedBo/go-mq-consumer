package integration_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	amqp "github.com/rabbitmq/amqp091-go"
	"gorm.io/gorm"

	"github.com/HeRedBo/go-mq-consumer/internal/config"
	"github.com/HeRedBo/go-mq-consumer/internal/consumer"
	"github.com/HeRedBo/go-mq-consumer/internal/handler"
	"github.com/HeRedBo/go-mq-consumer/internal/message"
	"github.com/HeRedBo/go-mq-consumer/internal/partition"
	"github.com/HeRedBo/go-mq-consumer/internal/rabbitmq"
	"github.com/HeRedBo/go-mq-consumer/internal/repository"
)

const (
	rabbitHost         = "127.0.0.1"
	rabbitPort         = 5672
	testConfigPath     = "../../configs/config.yaml"
	testMessageTimeout = 5 * time.Second
)

func testRabbitConfig() config.RabbitMQConfig {
	return config.RabbitMQConfig{
		Host:     rabbitHost,
		Port:     rabbitPort,
		VHost:    "/",
		Username: "guest",
		Password: "guest",
	}
}

func requireRabbitMQ(t *testing.T) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("%s:%d", rabbitHost, rabbitPort), 2*time.Second)
	if err != nil {
		t.Skipf("RabbitMQ is not available at %s:%d: %v", rabbitHost, rabbitPort, err)
	}
	_ = conn.Close()
}

func openConnection(t *testing.T) *amqp.Connection {
	t.Helper()
	requireRabbitMQ(t)

	conn, err := rabbitmq.Connect(testRabbitConfig())
	if err != nil {
		t.Fatalf("connect RabbitMQ: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func openChannel(t *testing.T, conn *amqp.Connection) *amqp.Channel {
	t.Helper()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open RabbitMQ channel: %v", err)
	}
	t.Cleanup(func() { _ = ch.Close() })
	return ch
}

func setupQueue(t *testing.T, conn *amqp.Connection) string {
	t.Helper()

	queue := fmt.Sprintf("go_mq_order_test_queue_it_%d", time.Now().UnixNano())
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open channel for queue declare: %v", err)
	}
	if err := rabbitmq.DeclareQueues(ch, queue); err != nil {
		_ = ch.Close()
		t.Fatalf("declare test queues: %v", err)
	}
	if err := ch.Close(); err != nil {
		t.Fatalf("close declare channel: %v", err)
	}

	t.Cleanup(func() {
		cleanupConn, err := rabbitmq.Connect(testRabbitConfig())
		if err != nil {
			t.Logf("cleanup queue %q: connect RabbitMQ: %v", queue, err)
			return
		}
		defer cleanupConn.Close()

		cleanupCh, err := cleanupConn.Channel()
		if err != nil {
			t.Logf("cleanup queue %q: open channel: %v", queue, err)
			return
		}
		defer cleanupCh.Close()

		for _, name := range []string{queue, rabbitmq.DLQName(queue)} {
			if _, err := cleanupCh.QueueDelete(name, false, false, false); err != nil {
				t.Logf("cleanup queue %q: delete: %v", name, err)
			}
		}
	})

	return queue
}

func publishMessage(t *testing.T, ch *amqp.Channel, queue, body, messageID string) {
	t.Helper()
	err := ch.PublishWithContext(
		context.Background(),
		"",
		queue,
		false,
		false,
		amqp.Publishing{
			ContentType: "application/json",
			MessageId:   messageID,
			Body:        []byte(body),
		},
	)
	if err != nil {
		t.Fatalf("publish message to %q: %v", queue, err)
	}
}

type recordingHandler struct {
	mu            sync.Mutex
	calls         []message.Message
	errFor        map[string]error
	errForMessage map[string]error
	delay         time.Duration
	started       chan message.Message
	called        chan message.Message
}

func (h *recordingHandler) Handle(ctx context.Context, msg message.Message) error {
	if h.started != nil {
		select {
		case h.started <- msg:
		default:
		}
	}

	if h.delay > 0 {
		timer := time.NewTimer(h.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	h.mu.Lock()
	h.calls = append(h.calls, msg)
	h.mu.Unlock()

	if h.called != nil {
		select {
		case h.called <- msg:
		default:
		}
	}

	if err, ok := h.errForMessage[msg.MessageID]; ok {
		return err
	}
	if err, ok := h.errFor[msg.BusinessID]; ok {
		return err
	}
	return nil
}

func (h *recordingHandler) snapshot() []message.Message {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]message.Message(nil), h.calls...)
}

type gatedHandler struct {
	gates   map[string]chan struct{}
	started chan message.Message
	called  chan message.Message
}

func newGatedHandler(gates map[string]chan struct{}) *gatedHandler {
	return &gatedHandler{
		gates:   gates,
		started: make(chan message.Message, 16),
		called:  make(chan message.Message, 16),
	}
}

func (h *gatedHandler) Handle(ctx context.Context, msg message.Message) error {
	select {
	case h.started <- msg:
	default:
	}

	if gate := h.gates[msg.BusinessID]; gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	select {
	case h.called <- msg:
	default:
	}
	return nil
}

type orderEvent struct {
	businessID string
	messageID  string
	start      time.Time
	end        time.Time
}

type orderHandler struct {
	mu       sync.Mutex
	active   map[string]string
	overlaps []string
	events   []orderEvent
	delay    time.Duration
	done     chan orderEvent
}

func newOrderHandler(delay time.Duration, total int) *orderHandler {
	return &orderHandler{
		active: make(map[string]string),
		delay:  delay,
		done:   make(chan orderEvent, total),
	}
}

func (h *orderHandler) Handle(ctx context.Context, msg message.Message) error {
	start := time.Now()
	h.mu.Lock()
	if activeID, ok := h.active[msg.BusinessID]; ok {
		h.overlaps = append(h.overlaps, fmt.Sprintf("%s started while %s active", msg.MessageID, activeID))
	}
	h.active[msg.BusinessID] = msg.MessageID
	h.mu.Unlock()

	timer := time.NewTimer(h.delay)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		h.mu.Lock()
		delete(h.active, msg.BusinessID)
		h.mu.Unlock()
		return ctx.Err()
	}

	ev := orderEvent{
		businessID: msg.BusinessID,
		messageID:  msg.MessageID,
		start:      start,
		end:        time.Now(),
	}
	h.mu.Lock()
	delete(h.active, msg.BusinessID)
	h.events = append(h.events, ev)
	h.mu.Unlock()

	select {
	case h.done <- ev:
	default:
	}
	return nil
}

func (h *orderHandler) snapshot() ([]orderEvent, []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]orderEvent(nil), h.events...), append([]string(nil), h.overlaps...)
}

type runningConsumer struct {
	cancel context.CancelFunc
	done   chan error
	c      *consumer.Consumer
}

func startConsumer(
	t *testing.T,
	conn *amqp.Connection,
	queue string,
	partitionCount int,
	prefetch int,
	shutdownTimeout time.Duration,
	logger *slog.Logger,
	h handler.Handler,
) *runningConsumer {
	t.Helper()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open consumer channel: %v", err)
	}

	c, err := consumer.New(consumer.Options{
		Channel:         ch,
		Connection:      conn,
		Queue:           queue,
		PartitionCount:  partitionCount,
		Prefetch:        prefetch,
		MessageTimeout:  testMessageTimeout,
		ShutdownTimeout: shutdownTimeout,
		Logger:          logger,
		Handler:         h,
	})
	if err != nil {
		_ = ch.Close()
		t.Fatalf("create consumer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		_ = ch.Close()
	})

	return &runningConsumer{cancel: cancel, done: done, c: c}
}

func waitRun(t *testing.T, done <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		t.Fatal("timed out waiting for consumer.Run to return")
		return nil
	}
}

func waitCalled(t *testing.T, called <-chan message.Message, n int, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for i := 0; i < n; i++ {
		select {
		case <-called:
		case <-timer.C:
			t.Fatalf("timed out waiting for handler call %d/%d", i+1, n)
		}
	}
}

func waitMessageFor(
	t *testing.T,
	ch <-chan message.Message,
	businessID string,
	timeout time.Duration,
) message.Message {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case msg := <-ch:
			if msg.BusinessID == businessID {
				return msg
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for message with business_id %q", businessID)
			return message.Message{}
		}
	}
}

func waitQueueEmpty(t *testing.T, ch *amqp.Channel, queue string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		info, err := ch.QueueInspect(queue)
		if err != nil {
			t.Fatalf("inspect queue %q: %v", queue, err)
		}
		if info.Messages == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %q still has %d messages after %s", queue, info.Messages, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitConsumerCount(t *testing.T, ch *amqp.Channel, queue string, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		info, err := ch.QueueInspect(queue)
		if err != nil {
			t.Fatalf("inspect queue %q: %v", queue, err)
		}
		if info.Consumers == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %q consumers = %d, want %d after %s", queue, info.Consumers, want, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func findDistinctKeys(t *testing.T, router *partition.HashRouter, count int) []string {
	t.Helper()
	seen := make(map[int]bool, count)
	keys := make([]string, 0, count)
	for i := 0; len(keys) < count && i < 10000; i++ {
		key := fmt.Sprintf("key-%d", i)
		id, err := router.Route(message.Message{BusinessID: key})
		if err != nil {
			t.Fatalf("route key %q: %v", key, err)
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		keys = append(keys, key)
	}
	if len(keys) < count {
		t.Fatalf("found keys for %d distinct partitions, want %d", len(keys), count)
	}
	return keys
}

func totalStats(stats []consumer.PartitionStat) (processed, failed uint64) {
	for _, s := range stats {
		processed += s.Processed
		failed += s.Failed
	}
	return processed, failed
}

func TestConsumerProcessesValidMessages(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	sent := []struct {
		body      string
		messageID string
	}{
		{
			body:      `{"order_id":"A100","m_id":"M1","product_id":"P1","goods_sku":"SKU1","num":2}`,
			messageID: "msg-1",
		},
		{
			body:      `{"order_id":12345,"m_id":1,"product_id":2,"goods_sku":"SKU2","num":1}`,
			messageID: "msg-2",
		},
		{
			body:      `{"order_id":"B200","extra":"ignored"}`,
			messageID: "msg-3",
		},
	}
	for _, item := range sent {
		publishMessage(t, pubCh, queue, item.body, item.messageID)
	}

	h := &recordingHandler{called: make(chan message.Message, len(sent))}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	const partitionCount = 8
	rc := startConsumer(t, conn, queue, partitionCount, 10, 2*time.Second, logger, h)

	waitCalled(t, h.called, len(sent), 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	calls := h.snapshot()
	if len(calls) != len(sent) {
		t.Fatalf("handler calls = %d, want %d", len(calls), len(sent))
	}
	byBusinessID := make(map[string]message.Message, len(calls))
	for _, call := range calls {
		byBusinessID[call.BusinessID] = call
	}

	wantBusinessIDs := []string{"A100", "12345", "B200"}
	for i, want := range wantBusinessIDs {
		got, ok := byBusinessID[want]
		if !ok {
			t.Errorf("missing handled message for business_id %q", want)
			continue
		}
		if string(got.Payload) != sent[i].body {
			t.Errorf("business %q Payload = %q, want %q", want, got.Payload, sent[i].body)
		}
		if got.MessageID != sent[i].messageID {
			t.Errorf("business %q MessageID = %q, want %q", want, got.MessageID, sent[i].messageID)
		}
		if got.EventType != "" {
			t.Errorf("business %q EventType = %q, want empty", want, got.EventType)
		}
		if got.ReceivedAt.IsZero() {
			t.Errorf("business %q ReceivedAt is zero, want receive time", want)
		}
	}

	stats := rc.c.Stats()
	if len(stats) != partitionCount {
		t.Errorf("Stats() len = %d, want %d", len(stats), partitionCount)
	}
	processed, failed := totalStats(stats)
	if processed != uint64(len(sent)) || failed != 0 {
		t.Errorf("stats processed/failed = %d/%d, want %d/0", processed, failed, len(sent))
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
}

func TestConsumerSendsInvalidJSONToDLQAndContinues(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	publishMessage(t, pubCh, queue, "not-json", "")
	validBody := `{"order_id":"A200","m_id":"M2","product_id":"P2","goods_sku":"SKU2","num":1}`
	publishMessage(t, pubCh, queue, validBody, "msg-valid")

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	h := &recordingHandler{called: make(chan message.Message, 4)}
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, h)

	waitCalled(t, h.called, 1, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	calls := h.snapshot()
	if len(calls) != 1 {
		t.Fatalf("handler calls = %d, want 1", len(calls))
	}
	if calls[0].BusinessID != "A200" || string(calls[0].Payload) != validBody {
		t.Errorf("handled message = %+v, want business_id=A200 payload=%q", calls[0], validBody)
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)

	// 非法 JSON 改为写入 DLQ 并 ACK 原消息，不再只 Nack。
	dlqMsg := getDLQMessage(t, pubCh, queue, 2*time.Second)
	if string(dlqMsg.Body) != "not-json" {
		t.Errorf("dlq body = %q, want original invalid body", dlqMsg.Body)
	}
	if dlqMsg.MessageId != "" {
		t.Errorf("dlq message_id = %q, want empty", dlqMsg.MessageId)
	}
	if got := requireHeaderString(t, dlqMsg, "x-business-id"); got != "" {
		t.Errorf("dlq x-business-id = %q, want empty", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error-class"); got != "permanent" {
		t.Errorf("dlq x-error-class = %q, want permanent", got)
	}
	if got := requireHeaderInt32(t, dlqMsg, "x-attempts"); got != 1 {
		t.Errorf("dlq x-attempts = %d, want 1", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error"); !strings.Contains(got, "invalid json") {
		t.Errorf("dlq x-error = %q, want invalid json error", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-failed-at"); got == "" {
		t.Error("dlq x-failed-at is empty")
	}
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)

	logs := logBuf.String()
	for _, want := range []string{
		"failed to decode message",
		"delivery_tag=1",
		"redelivered=false",
		"message failed and sent to dlq",
		"message processed",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}

func TestConsumerSendsHandlerFailureToDLQAndContinues(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	// 同一 business_id 的两条消息：第一条 Handler 返回非瞬时错误，写 DLQ 后 ACK；
	// 第二条仍应继续处理，不越序也不阻塞分区。
	failBody := `{"order_id":"FAIL-1","step":1}`
	publishMessage(t, pubCh, queue, failBody, "msg-fail")
	publishMessage(t, pubCh, queue, `{"order_id":"FAIL-1","step":2}`, "msg-ok")

	h := &recordingHandler{
		errForMessage: map[string]error{"msg-fail": errors.New("handler failed")},
		called:        make(chan message.Message, 4),
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, h)

	waitCalled(t, h.called, 2, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	calls := h.snapshot()
	if len(calls) != 2 {
		t.Fatalf("handler calls = %d, want 2", len(calls))
	}
	if calls[0].MessageID != "msg-fail" || calls[1].MessageID != "msg-ok" {
		t.Fatalf("handled message IDs = [%s %s], want [msg-fail msg-ok]", calls[0].MessageID, calls[1].MessageID)
	}
	if calls[0].BusinessID != "FAIL-1" || calls[1].BusinessID != "FAIL-1" {
		t.Fatalf("handled business IDs = [%s %s], want [FAIL-1 FAIL-1]", calls[0].BusinessID, calls[1].BusinessID)
	}
	failCount := 0
	for _, call := range calls {
		if call.MessageID == "msg-fail" {
			failCount++
		}
	}
	if failCount != 1 {
		t.Errorf("msg-fail handler call count = %d, want 1 (permanent errors must not retry)", failCount)
	}

	processed, failed := totalStats(rc.c.Stats())
	if processed != 1 || failed != 1 {
		t.Errorf("stats processed/failed = %d/%d, want 1/1", processed, failed)
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)

	dlqMsg := getDLQMessage(t, pubCh, queue, 2*time.Second)
	if string(dlqMsg.Body) != failBody {
		t.Errorf("dlq body = %q, want %q", dlqMsg.Body, failBody)
	}
	if dlqMsg.MessageId != "msg-fail" {
		t.Errorf("dlq message_id = %q, want msg-fail", dlqMsg.MessageId)
	}
	if got := requireHeaderString(t, dlqMsg, "x-business-id"); got != "FAIL-1" {
		t.Errorf("dlq x-business-id = %q, want FAIL-1", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error-class"); got != "permanent" {
		t.Errorf("dlq x-error-class = %q, want permanent", got)
	}
	if got := requireHeaderInt32(t, dlqMsg, "x-attempts"); got != 1 {
		t.Errorf("dlq x-attempts = %d, want 1", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error"); got != "handler failed" {
		t.Errorf("dlq x-error = %q, want handler failed", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-failed-at"); got == "" {
		t.Error("dlq x-failed-at is empty")
	}
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)
}

func TestConsumerGracefulShutdownDrainsDeliveredMessages(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	const total = 5
	// 同一 business_id 进入同一分区串行处理，确保取消时仍有已投递消息待 drain。
	for i := 0; i < total; i++ {
		publishMessage(t, pubCh, queue,
			fmt.Sprintf(`{"order_id":"G","seq":%d}`, i+1),
			fmt.Sprintf("g-%d", i+1),
		)
	}

	h := &recordingHandler{
		delay:   60 * time.Millisecond,
		started: make(chan message.Message, total),
		called:  make(chan message.Message, total),
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	shutdownTimeout := 3 * time.Second
	rc := startConsumer(t, conn, queue, 8, total, shutdownTimeout, logger, h)

	select {
	case <-h.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for consumer to start handling messages")
	}

	// 等一小段时间，确保 prefetch 批次已投递到客户端后再触发优雅退出。
	time.Sleep(100 * time.Millisecond)
	cancelAt := time.Now()
	rc.cancel()

	if err := waitRun(t, rc.done, shutdownTimeout+2*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	if elapsed := time.Since(cancelAt); elapsed > shutdownTimeout {
		t.Errorf("Run() returned after %s, want within shutdown timeout %s", elapsed, shutdownTimeout)
	}

	calls := h.snapshot()
	if len(calls) != total {
		t.Fatalf("handled %d messages, want all %d delivered messages", len(calls), total)
	}
	for i, call := range calls {
		if call.BusinessID != "G" {
			t.Errorf("calls[%d].BusinessID = %q, want G", i, call.BusinessID)
		}
	}
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
}

func TestConsumerReturnsErrorWhenConnectionClosed(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	h := &recordingHandler{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, h)

	waitConsumerCount(t, pubCh, queue, 1, 5*time.Second)

	if err := conn.Close(); err != nil {
		t.Fatalf("close RabbitMQ connection: %v", err)
	}

	err := waitRun(t, rc.done, 3*time.Second)
	if err == nil {
		t.Fatal("Run() error = nil, want non-nil error after connection closed")
	}
}

func TestConsumerPreservesOrderPerBusinessID(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	type published struct {
		businessID string
		messageID  string
	}
	sequence := []published{
		{businessID: "order-A", messageID: "A-1"},
		{businessID: "order-B", messageID: "B-1"},
		{businessID: "order-A", messageID: "A-2"},
		{businessID: "order-C", messageID: "C-1"},
		{businessID: "order-B", messageID: "B-2"},
		{businessID: "order-A", messageID: "A-3"},
		{businessID: "order-C", messageID: "C-2"},
	}
	for _, item := range sequence {
		body := fmt.Sprintf(`{"order_id":%q,"message_id":%q}`, item.businessID, item.messageID)
		publishMessage(t, pubCh, queue, body, item.messageID)
	}

	const total = 7
	h := newOrderHandler(30*time.Millisecond, total)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, 8, 20, 2*time.Second, logger, h)

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	received := 0
	for received < total {
		select {
		case <-h.done:
			received++
		case <-timer.C:
			t.Fatalf("timed out waiting for %d order events, got %d", total, received)
		}
	}

	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	events, overlaps := h.snapshot()
	if len(overlaps) != 0 {
		t.Errorf("same business_id overlapped: %v", overlaps)
	}
	if len(events) != total {
		t.Fatalf("order events = %d, want %d", len(events), total)
	}

	grouped := make(map[string][]orderEvent)
	for _, ev := range events {
		grouped[ev.businessID] = append(grouped[ev.businessID], ev)
	}
	wantOrder := map[string][]string{
		"order-A": {"A-1", "A-2", "A-3"},
		"order-B": {"B-1", "B-2"},
		"order-C": {"C-1", "C-2"},
	}
	for businessID, wantIDs := range wantOrder {
		gotEvents := grouped[businessID]
		if len(gotEvents) != len(wantIDs) {
			t.Errorf("business %q events = %d, want %d", businessID, len(gotEvents), len(wantIDs))
			continue
		}
		for i, wantID := range wantIDs {
			if gotEvents[i].messageID != wantID {
				t.Errorf("business %q event[%d] = %q, want %q", businessID, i, gotEvents[i].messageID, wantID)
			}
			if i > 0 && gotEvents[i].start.Before(gotEvents[i-1].end) {
				t.Errorf("business %q message %q started before previous message %q finished",
					businessID, gotEvents[i].messageID, gotEvents[i-1].messageID)
			}
		}
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
}

func TestConsumerProcessesDifferentPartitionsConcurrently(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	const partitionCount = 8
	router, err := partition.NewHashRouter(partitionCount)
	if err != nil {
		t.Fatalf("NewHashRouter() error = %v", err)
	}
	keys := findDistinctKeys(t, router, 2)
	keyA, keyB := keys[0], keys[1]

	publishMessage(t, pubCh, queue, fmt.Sprintf(`{"order_id":%q}`, keyA), "A-1")
	publishMessage(t, pubCh, queue, fmt.Sprintf(`{"order_id":%q}`, keyB), "B-1")

	gateA := make(chan struct{})
	var releaseOnce sync.Once
	releaseA := func() {
		releaseOnce.Do(func() { close(gateA) })
	}
	defer releaseA()

	h := newGatedHandler(map[string]chan struct{}{keyA: gateA})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, partitionCount, 10, 2*time.Second, logger, h)

	waitMessageFor(t, h.started, keyA, 2*time.Second)
	waitMessageFor(t, h.called, keyB, 2*time.Second)

	releaseA()
	waitMessageFor(t, h.called, keyA, 2*time.Second)

	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	processed, failed := totalStats(rc.c.Stats())
	if processed != 2 || failed != 0 {
		t.Errorf("stats processed/failed = %d/%d, want 2/0", processed, failed)
	}
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
}

func TestConsumerHotPartitionDoesNotBlockOtherPartitions(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	const (
		partitionCount = 16
		prefetch       = 4
	)
	router, err := partition.NewHashRouter(partitionCount)
	if err != nil {
		t.Fatalf("NewHashRouter() error = %v", err)
	}
	keys := findDistinctKeys(t, router, 2)
	keyA, keyB := keys[0], keys[1]

	// prefetch=4：3 条 keyA（1 条在 handler 阻塞 + 2 条在分区 channel 缓冲）+ 1 条 keyB。
	for i := 1; i <= 3; i++ {
		publishMessage(t, pubCh, queue,
			fmt.Sprintf(`{"order_id":%q,"seq":%d}`, keyA, i),
			fmt.Sprintf("A-%d", i),
		)
	}
	publishMessage(t, pubCh, queue, fmt.Sprintf(`{"order_id":%q}`, keyB), "B-1")

	gateA := make(chan struct{})
	var releaseOnce sync.Once
	releaseA := func() {
		releaseOnce.Do(func() { close(gateA) })
	}
	defer releaseA()

	h := newGatedHandler(map[string]chan struct{}{keyA: gateA})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, partitionCount, prefetch, 2*time.Second, logger, h)

	waitMessageFor(t, h.started, keyA, 2*time.Second)
	waitMessageFor(t, h.called, keyB, 2*time.Second)

	aPartitionID, err := router.Route(message.Message{BusinessID: keyA})
	if err != nil {
		t.Fatalf("route keyA: %v", err)
	}
	if got := rc.c.Stats()[aPartitionID].Length; got != 2 {
		t.Errorf("hot partition %d buffered length = %d, want 2 A messages waiting", aPartitionID, got)
	}

	releaseA()
	for i := 0; i < 3; i++ {
		waitMessageFor(t, h.called, keyA, 2*time.Second)
	}

	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	processed, failed := totalStats(rc.c.Stats())
	if processed != 4 || failed != 0 {
		t.Errorf("stats processed/failed = %d/%d, want 4/0", processed, failed)
	}
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
}

type handlerEvent struct {
	messageID  string
	businessID string
	err        error
}

// observedHandler 包装 handler，记录每次调用结果并通知测试，便于等待真实 Handler 完成。
type observedHandler struct {
	next          handler.Handler
	errForMessage map[string]error
	mu            sync.Mutex
	events        []handlerEvent
	notify        chan handlerEvent
}

func newObservedHandler(next handler.Handler, buffer int) *observedHandler {
	return &observedHandler{
		next:   next,
		notify: make(chan handlerEvent, buffer),
	}
}

func (h *observedHandler) Handle(ctx context.Context, msg message.Message) error {
	var err error
	if injected, ok := h.errForMessage[msg.MessageID]; ok {
		err = injected
	} else {
		err = h.next.Handle(ctx, msg)
	}
	ev := handlerEvent{messageID: msg.MessageID, businessID: msg.BusinessID, err: err}
	h.mu.Lock()
	h.events = append(h.events, ev)
	h.mu.Unlock()
	select {
	case h.notify <- ev:
	default:
	}
	return err
}

func (h *observedHandler) snapshot() []handlerEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]handlerEvent(nil), h.events...)
}

func waitObserved(t *testing.T, ch <-chan handlerEvent, n int, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for i := 0; i < n; i++ {
		select {
		case <-ch:
		case <-timer.C:
			t.Fatalf("timed out waiting for handler event %d/%d", i+1, n)
		}
	}
}

type handlerFunc func(ctx context.Context, msg message.Message) error

func (f handlerFunc) Handle(ctx context.Context, msg message.Message) error {
	return f(ctx, msg)
}

type sequenceRecorder struct {
	mu    sync.Mutex
	items []string
}

func (r *sequenceRecorder) add(messageID string) {
	r.mu.Lock()
	r.items = append(r.items, messageID)
	r.mu.Unlock()
}

func (r *sequenceRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.items...)
}

type recordingOrderHandler struct {
	next    handler.Handler
	delay   time.Duration
	seq     *sequenceRecorder
	success chan struct{}
}

func (h *recordingOrderHandler) Handle(ctx context.Context, msg message.Message) error {
	if h.delay > 0 {
		timer := time.NewTimer(h.delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	err := h.next.Handle(ctx, msg)
	if err == nil {
		h.seq.add(msg.MessageID)
		if h.success != nil {
			select {
			case h.success <- struct{}{}:
			default:
			}
		}
	}
	return err
}

func getDLQMessage(t *testing.T, ch *amqp.Channel, queue string, timeout time.Duration) amqp.Delivery {
	t.Helper()
	dlq := rabbitmq.DLQName(queue)
	deadline := time.Now().Add(timeout)
	for {
		d, ok, err := ch.Get(dlq, false)
		if err != nil {
			t.Fatalf("get message from dlq %q: %v", dlq, err)
		}
		if ok {
			if err := d.Ack(false); err != nil {
				t.Fatalf("ack dlq message from %q: %v", dlq, err)
			}
			return d
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for dlq message on %q", timeout, dlq)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func requireHeaderString(t *testing.T, d amqp.Delivery, key string) string {
	t.Helper()
	value, ok := d.Headers[key]
	if !ok {
		t.Fatalf("dlq message headers missing %q: %#v", key, d.Headers)
	}
	s, ok := value.(string)
	if !ok {
		t.Fatalf("dlq message header %q = %#v (%T), want string", key, value, value)
	}
	return s
}

func requireHeaderInt32(t *testing.T, d amqp.Delivery, key string) int32 {
	t.Helper()
	value, ok := d.Headers[key]
	if !ok {
		t.Fatalf("dlq message headers missing %q: %#v", key, d.Headers)
	}
	n, ok := value.(int32)
	if !ok {
		t.Fatalf("dlq message header %q = %#v (%T), want int32", key, value, value)
	}
	return n
}

func requireMySQL(t *testing.T) *gorm.DB {
	t.Helper()
	cfg, err := config.Load(testConfigPath)
	if err != nil {
		t.Fatalf("load test config %q: %v", testConfigPath, err)
	}
	dsnCfg, err := gomysql.ParseDSN(cfg.MySQL.DSN)
	if err != nil {
		t.Fatalf("parse mysql dsn: %v", err)
	}
	addr := dsnCfg.Addr
	if addr == "" {
		addr = "127.0.0.1:3306"
	}
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Skipf("MySQL is not available at %s: %v", addr, err)
	}
	_ = conn.Close()

	db, err := repository.Open(cfg.MySQL.DSN)
	if err != nil {
		t.Skipf("MySQL is not available: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		_ = repository.Close(db)
		t.Skipf("MySQL is not available: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sqlDB.PingContext(ctx); err != nil {
		_ = repository.Close(db)
		t.Skipf("MySQL is not available: %v", err)
	}
	t.Cleanup(func() {
		if err := repository.Close(db); err != nil {
			t.Logf("close test mysql: %v", err)
		}
	})
	return db
}

func uniquePrefix() string {
	return fmt.Sprintf("it_%d_", time.Now().UnixNano())
}

func cleanupMySQLData(t *testing.T, db *gorm.DB, prefix string) {
	t.Helper()
	t.Cleanup(func() {
		if err := db.Exec("DELETE FROM orders WHERE order_id LIKE ?", prefix+"%").Error; err != nil {
			t.Logf("cleanup orders prefix %q: %v", prefix, err)
		}
		if err := db.Exec(
			"DELETE FROM consumer_inbox WHERE business_id LIKE ? OR message_id LIKE ?",
			prefix+"%", prefix+"%",
		).Error; err != nil {
			t.Logf("cleanup consumer_inbox prefix %q: %v", prefix, err)
		}
	})
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, desc)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

type orderRow struct {
	OrderID   string
	MID       string
	ProductID string
	GoodsSKU  string
	Num       int
	Status    string
	SyncCount int
	CreatedAt time.Time
	UpdatedAt time.Time
}

func queryOrderRow(t *testing.T, db *gorm.DB, orderID string) (orderRow, bool) {
	t.Helper()
	var row orderRow
	err := db.Raw(
		`SELECT order_id, m_id, product_id, goods_sku, num, status, sync_count, created_at, updated_at FROM orders WHERE order_id = ?`,
		orderID,
	).Row().Scan(
		&row.OrderID,
		&row.MID,
		&row.ProductID,
		&row.GoodsSKU,
		&row.Num,
		&row.Status,
		&row.SyncCount,
		&row.CreatedAt,
		&row.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return orderRow{}, false
	}
	if err != nil {
		t.Fatalf("query orders %q: %v", orderID, err)
	}
	return row, true
}

type inboxRow struct {
	MessageID   string
	BusinessID  string
	Status      string
	CreatedAt   time.Time
	ProcessedAt time.Time
}

func queryInboxRow(t *testing.T, db *gorm.DB, messageID string) (inboxRow, bool) {
	t.Helper()
	var row inboxRow
	err := db.Raw(
		`SELECT message_id, business_id, status, created_at, processed_at FROM consumer_inbox WHERE message_id = ?`,
		messageID,
	).Row().Scan(
		&row.MessageID,
		&row.BusinessID,
		&row.Status,
		&row.CreatedAt,
		&row.ProcessedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return inboxRow{}, false
	}
	if err != nil {
		t.Fatalf("query consumer_inbox %q: %v", messageID, err)
	}
	return row, true
}

func countInboxRows(t *testing.T, db *gorm.DB, businessID string) int {
	t.Helper()
	var n int64
	if err := db.Raw(
		`SELECT COUNT(*) FROM consumer_inbox WHERE business_id = ?`,
		businessID,
	).Row().Scan(&n); err != nil {
		t.Fatalf("count consumer_inbox for %q: %v", businessID, err)
	}
	return int(n)
}

func TestOrderSyncPersistsOrderAndInbox(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)
	db := requireMySQL(t)
	prefix := uniquePrefix()
	cleanupMySQLData(t, db, prefix)

	orderID := prefix + "order-normal"
	messageID := prefix + "msg-normal"
	body := fmt.Sprintf(`{"order_id":%q,"m_id":"M1","product_id":"P1","goods_sku":"SKU1","num":2}`, orderID)
	publishMessage(t, pubCh, queue, body, messageID)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	realHandler := handler.NewOrderSyncHandler(db, repository.NewOrderRepository(), logger)
	observed := newObservedHandler(realHandler, 4)
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, observed)

	waitObserved(t, observed.notify, 1, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	row, ok := queryOrderRow(t, db, orderID)
	if !ok {
		t.Fatalf("orders row for %q not found", orderID)
	}
	if row.MID != "M1" || row.ProductID != "P1" || row.GoodsSKU != "SKU1" || row.Num != 2 {
		t.Errorf("orders row = %+v, want M1/P1/SKU1/num=2", row)
	}
	if row.Status != "synced" {
		t.Errorf("orders status = %q, want synced", row.Status)
	}
	if row.SyncCount != 1 {
		t.Errorf("orders sync_count = %d, want 1", row.SyncCount)
	}
	if row.CreatedAt.IsZero() || row.UpdatedAt.IsZero() {
		t.Errorf("orders timestamps = (%v, %v), want non-zero", row.CreatedAt, row.UpdatedAt)
	}

	inbox, ok := queryInboxRow(t, db, messageID)
	if !ok {
		t.Fatalf("consumer_inbox row for %q not found", messageID)
	}
	if inbox.BusinessID != orderID || inbox.Status != "processed" {
		t.Errorf("inbox row = %+v, want business_id=%q status=processed", inbox, orderID)
	}
	if inbox.CreatedAt.IsZero() || inbox.ProcessedAt.IsZero() {
		t.Errorf("inbox timestamps = (%v, %v), want non-zero", inbox.CreatedAt, inbox.ProcessedAt)
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)
	if processed, failed := totalStats(rc.c.Stats()); processed != 1 || failed != 0 {
		t.Errorf("stats processed/failed = %d/%d, want 1/0", processed, failed)
	}
}

func TestOrderSyncDuplicateMessageIDIsIdempotent(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)
	db := requireMySQL(t)
	prefix := uniquePrefix()
	cleanupMySQLData(t, db, prefix)

	orderID := prefix + "order-dup"
	messageID := prefix + "msg-dup"
	body := fmt.Sprintf(`{"order_id":%q,"m_id":"M2","product_id":"P2","goods_sku":"SKU2","num":3}`, orderID)
	// 同一 message_id 重复投递两次。
	publishMessage(t, pubCh, queue, body, messageID)
	publishMessage(t, pubCh, queue, body, messageID)

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	realHandler := handler.NewOrderSyncHandler(db, repository.NewOrderRepository(), logger)
	observed := newObservedHandler(realHandler, 4)
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, observed)

	waitObserved(t, observed.notify, 2, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	// 两条消息都应已 ACK：消费者停止后主队列为空（未 ACK 消息会被 RabbitMQ 重新入队）。
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)

	row, ok := queryOrderRow(t, db, orderID)
	if !ok {
		t.Fatalf("orders row for %q not found", orderID)
	}
	if row.SyncCount != 1 || row.Status != "synced" {
		t.Errorf("orders sync_count/status = %d/%q, want 1/synced", row.SyncCount, row.Status)
	}
	if got := countInboxRows(t, db, orderID); got != 1 {
		t.Errorf("consumer_inbox rows = %d, want 1", got)
	}
	if inbox, ok := queryInboxRow(t, db, messageID); !ok || inbox.BusinessID != orderID {
		t.Errorf("consumer_inbox row = %+v (ok=%v), want business_id=%q", inbox, ok, orderID)
	}

	events := observed.snapshot()
	if len(events) != 2 || events[0].err != nil || events[1].err != nil {
		t.Errorf("handler events = %+v, want 2 successful calls", events)
	}
	if processed, failed := totalStats(rc.c.Stats()); processed != 2 || failed != 0 {
		t.Errorf("stats processed/failed = %d/%d, want 2/0", processed, failed)
	}
	if !strings.Contains(logBuf.String(), "duplicate message skipped") {
		t.Errorf("logs = %q, want duplicate message skipped", logBuf.String())
	}
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)
}

func TestOrderSyncDerivesMessageIDWhenMissing(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)
	db := requireMySQL(t)
	prefix := uniquePrefix()
	cleanupMySQLData(t, db, prefix)

	orderID := prefix + "order-derive"
	body1 := fmt.Sprintf(`{"order_id":%q,"m_id":"M3","product_id":"P3","goods_sku":"SKU3","num":1}`, orderID)
	body2 := fmt.Sprintf(`{"order_id":%q,"m_id":"M3","product_id":"P3","goods_sku":"SKU3","num":5}`, orderID)
	// 无 message_id：body1 重复投递应按内容哈希去重；body2 为同订单的不同消息，不应被误判为重复。
	publishMessage(t, pubCh, queue, body1, "")
	publishMessage(t, pubCh, queue, body1, "")
	publishMessage(t, pubCh, queue, body2, "")

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	realHandler := handler.NewOrderSyncHandler(db, repository.NewOrderRepository(), logger)
	observed := newObservedHandler(realHandler, 4)
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, observed)

	waitObserved(t, observed.notify, 3, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)

	derived1 := message.DeriveMessageID(orderID, []byte(body1))
	derived2 := message.DeriveMessageID(orderID, []byte(body2))
	if len(derived1) != 64 || derived1 == derived2 {
		t.Fatalf("derived IDs = %q / %q, want distinct 64-hex", derived1, derived2)
	}
	if _, ok := queryInboxRow(t, db, derived1); !ok {
		t.Errorf("consumer_inbox missing derived message_id %q", derived1)
	}
	if _, ok := queryInboxRow(t, db, derived2); !ok {
		t.Errorf("consumer_inbox missing derived message_id %q", derived2)
	}
	if got := countInboxRows(t, db, orderID); got != 2 {
		t.Errorf("consumer_inbox rows = %d, want 2", got)
	}
	row, ok := queryOrderRow(t, db, orderID)
	if !ok {
		t.Fatalf("orders row for %q not found", orderID)
	}
	if row.SyncCount != 2 {
		t.Errorf("orders sync_count = %d, want 2", row.SyncCount)
	}
	if row.Num != 5 {
		t.Errorf("orders num = %d, want 5 (latest message)", row.Num)
	}
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)
}

func TestOrderSyncTransactionRollback(t *testing.T) {
	db := requireMySQL(t)
	prefix := uniquePrefix()
	cleanupMySQLData(t, db, prefix)

	repo := repository.NewOrderRepository()
	orderID := prefix + "order-rollback"
	messageID := prefix + "msg-rollback"

	err := db.WithContext(context.Background()).Transaction(func(tx *gorm.DB) error {
		now := time.Now()
		inserted, err := repo.InsertInbox(tx, messageID, orderID, now)
		if err != nil {
			return err
		}
		if !inserted {
			return errors.New("first InsertInbox() inserted = false, want true")
		}
		if err := repo.ApplyOrderSync(tx, repository.OrderSyncPayload{
			OrderID:   orderID,
			MID:       "M",
			ProductID: "P",
			GoodsSKU:  "SKU",
			Num:       1,
		}, now); err != nil {
			return err
		}
		// 事务中途执行必然失败的 SQL（查询不存在的表），触发整条消息事务回滚。
		return tx.Exec("INSERT INTO table_does_not_exist_phase3_rollback (id) VALUES (1)").Error
	})
	if err == nil {
		t.Fatal("transaction error = nil, want SQL error")
	}
	if !strings.Contains(err.Error(), "table_does_not_exist_phase3_rollback") {
		t.Fatalf("transaction error = %v, want missing-table SQL error", err)
	}

	if _, ok := queryOrderRow(t, db, orderID); ok {
		t.Error("orders row persisted after rollback, want no residue")
	}
	if got := countInboxRows(t, db, orderID); got != 0 {
		t.Errorf("consumer_inbox rows after rollback = %d, want 0", got)
	}
	if _, ok := queryInboxRow(t, db, messageID); ok {
		t.Error("consumer_inbox row persisted after rollback, want no residue")
	}
}

func TestOrderSyncPermanentFailureGoesToDLQAndContinues(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)
	db := requireMySQL(t)
	prefix := uniquePrefix()
	cleanupMySQLData(t, db, prefix)

	badOrderID := prefix + "order-bad"
	badMessageID := prefix + "msg-bad"
	badBody := fmt.Sprintf(`{"order_id":%q,"num":"not-an-int"}`, badOrderID)
	goodOrderID := prefix + "order-good"
	goodMessageID := prefix + "msg-good"
	goodBody := fmt.Sprintf(`{"order_id":%q,"m_id":"M4","product_id":"P4","goods_sku":"SKU4","num":4}`, goodOrderID)

	// 非瞬时错误（payload 字段类型错误，num 非整数）：一次尝试后进 DLQ 并 ACK，后续消息继续处理。
	publishMessage(t, pubCh, queue, badBody, badMessageID)
	publishMessage(t, pubCh, queue, goodBody, goodMessageID)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	realHandler := handler.NewOrderSyncHandler(db, repository.NewOrderRepository(), logger)
	observed := newObservedHandler(realHandler, 4)
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, observed)

	waitObserved(t, observed.notify, 2, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)

	dlqMsg := getDLQMessage(t, pubCh, queue, 2*time.Second)
	if string(dlqMsg.Body) != badBody {
		t.Errorf("dlq body = %q, want %q", dlqMsg.Body, badBody)
	}
	if dlqMsg.MessageId != badMessageID {
		t.Errorf("dlq message_id = %q, want %q", dlqMsg.MessageId, badMessageID)
	}
	if dlqMsg.DeliveryMode != amqp.Persistent {
		t.Errorf("dlq delivery mode = %d, want Persistent", dlqMsg.DeliveryMode)
	}
	if got := requireHeaderString(t, dlqMsg, "x-business-id"); got != badOrderID {
		t.Errorf("dlq x-business-id = %q, want %q", got, badOrderID)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error-class"); got != "permanent" {
		t.Errorf("dlq x-error-class = %q, want permanent", got)
	}
	if got := requireHeaderInt32(t, dlqMsg, "x-attempts"); got != 1 {
		t.Errorf("dlq x-attempts = %d, want 1", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error"); !strings.Contains(got, "invalid num") {
		t.Errorf("dlq x-error = %q, want invalid num error", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-failed-at"); got == "" {
		t.Error("dlq x-failed-at is empty")
	}
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)

	// 失败消息未被写入业务表，且后续有效消息正常落库。
	if _, ok := queryOrderRow(t, db, badOrderID); ok {
		t.Error("orders row exists for permanently failed payload, want none")
	}
	goodRow, ok := queryOrderRow(t, db, goodOrderID)
	if !ok {
		t.Fatalf("orders row for %q not found", goodOrderID)
	}
	if goodRow.SyncCount != 1 || goodRow.Status != "synced" || goodRow.Num != 4 {
		t.Errorf("good orders row = %+v, want sync_count=1 status=synced num=4", goodRow)
	}
	if _, ok := queryInboxRow(t, db, goodMessageID); !ok {
		t.Errorf("consumer_inbox missing good message %q", goodMessageID)
	}
	if got := countInboxRows(t, db, badOrderID); got != 0 {
		t.Errorf("consumer_inbox rows for failed message = %d, want 0", got)
	}
	if processed, failed := totalStats(rc.c.Stats()); processed != 1 || failed != 1 {
		t.Errorf("stats processed/failed = %d/%d, want 1/1", processed, failed)
	}
}

func TestOrderSyncTransientRetryExhaustedGoesToDLQWithAttempts(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	prefix := uniquePrefix()
	orderID := prefix + "order-transient"
	messageID := prefix + "msg-transient"
	body := fmt.Sprintf(`{"order_id":%q,"num":1}`, orderID)
	publishMessage(t, pubCh, queue, body, messageID)

	deadlockErr := &gomysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}
	var calls atomic.Int32
	h := handlerFunc(func(context.Context, message.Message) error {
		calls.Add(1)
		return deadlockErr
	})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, h)

	// 默认重试策略：总共 3 次尝试（initial + 2 retries），带抖动退避不超过 300ms。
	dlqMsg := getDLQMessage(t, pubCh, queue, 5*time.Second)
	if got := calls.Load(); got != 3 {
		t.Errorf("handler calls = %d, want 3 (initial + 2 retries)", got)
	}
	if string(dlqMsg.Body) != body {
		t.Errorf("dlq body = %q, want %q", dlqMsg.Body, body)
	}
	if dlqMsg.MessageId != messageID {
		t.Errorf("dlq message_id = %q, want %q", dlqMsg.MessageId, messageID)
	}
	if got := requireHeaderString(t, dlqMsg, "x-business-id"); got != orderID {
		t.Errorf("dlq x-business-id = %q, want %q", got, orderID)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error-class"); got != "transient" {
		t.Errorf("dlq x-error-class = %q, want transient", got)
	}
	if got := requireHeaderInt32(t, dlqMsg, "x-attempts"); got != 3 {
		t.Errorf("dlq x-attempts = %d, want 3", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-error"); !strings.Contains(got, "Deadlock") {
		t.Errorf("dlq x-error = %q, want Deadlock error", got)
	}
	if got := requireHeaderString(t, dlqMsg, "x-failed-at"); got == "" {
		t.Error("dlq x-failed-at is empty")
	}

	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)
	if processed, failed := totalStats(rc.c.Stats()); processed != 0 || failed != 1 {
		t.Errorf("stats processed/failed = %d/%d, want 0/1", processed, failed)
	}
}

func TestOrderSyncFailureDoesNotOvertakeSameBusiness(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)
	db := requireMySQL(t)
	prefix := uniquePrefix()
	cleanupMySQLData(t, db, prefix)

	orderID := prefix + "order-sequence"
	failMessageID := prefix + "msg-fail"
	goodMessageID := prefix + "msg-good"
	failBody := fmt.Sprintf(`{"order_id":%q,"num":1}`, orderID)
	goodBody := fmt.Sprintf(`{"order_id":%q,"m_id":"M5","product_id":"P5","goods_sku":"SKU5","num":2}`, orderID)

	// 同一 business_id 先失败（终态进 DLQ）后成功，后续消息不得越过失败消息先执行。
	publishMessage(t, pubCh, queue, failBody, failMessageID)
	publishMessage(t, pubCh, queue, goodBody, goodMessageID)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	realHandler := handler.NewOrderSyncHandler(db, repository.NewOrderRepository(), logger)
	observed := newObservedHandler(realHandler, 4)
	observed.errForMessage = map[string]error{failMessageID: errors.New("permanent failure")}
	rc := startConsumer(t, conn, queue, 8, 10, 2*time.Second, logger, observed)

	waitObserved(t, observed.notify, 2, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)

	events := observed.snapshot()
	if len(events) != 2 {
		t.Fatalf("handler events = %d, want 2", len(events))
	}
	if events[0].messageID != failMessageID || events[0].err == nil {
		t.Errorf("event[0] = %+v, want failed %q first", events[0], failMessageID)
	}
	if events[1].messageID != goodMessageID || events[1].err != nil {
		t.Errorf("event[1] = %+v, want successful %q second", events[1], goodMessageID)
	}

	dlqMsg := getDLQMessage(t, pubCh, queue, 2*time.Second)
	if dlqMsg.MessageId != failMessageID {
		t.Errorf("dlq message_id = %q, want %q", dlqMsg.MessageId, failMessageID)
	}
	if got := requireHeaderInt32(t, dlqMsg, "x-attempts"); got != 1 {
		t.Errorf("dlq x-attempts = %d, want 1", got)
	}
	waitQueueEmpty(t, pubCh, rabbitmq.DLQName(queue), 2*time.Second)

	row, ok := queryOrderRow(t, db, orderID)
	if !ok {
		t.Fatalf("orders row for %q not found", orderID)
	}
	if row.SyncCount != 1 || row.Num != 2 || row.Status != "synced" {
		t.Errorf("orders row = %+v, want sync_count=1 num=2 status=synced", row)
	}
	if _, ok := queryInboxRow(t, db, failMessageID); ok {
		t.Error("consumer_inbox has row for failed message, want none")
	}
	if _, ok := queryInboxRow(t, db, goodMessageID); !ok {
		t.Error("consumer_inbox missing row for good message")
	}
}

func TestReconnectNewConsumerPreservesOrderPerBusiness(t *testing.T) {
	connA := openConnection(t)
	queue := setupQueue(t, connA)
	pubCh := openChannel(t, connA)
	db := requireMySQL(t)
	prefix := uniquePrefix()
	cleanupMySQLData(t, db, prefix)

	orderID := prefix + "order-reconnect"
	const total = 4
	messageIDs := make([]string, total)
	for i := 1; i <= total; i++ {
		messageIDs[i-1] = fmt.Sprintf("%smsg-%d", prefix, i)
		body := fmt.Sprintf(
			`{"order_id":%q,"m_id":"MR","product_id":"PR","goods_sku":"SKUR","num":%d}`,
			orderID, i,
		)
		publishMessage(t, pubCh, queue, body, messageIDs[i-1])
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	realHandler := handler.NewOrderSyncHandler(db, repository.NewOrderRepository(), logger)
	seq := &sequenceRecorder{}
	firstSuccess := make(chan struct{}, 1)
	handlerA := &recordingOrderHandler{
		next:    realHandler,
		delay:   80 * time.Millisecond,
		seq:     seq,
		success: firstSuccess,
	}
	rcA := startConsumer(t, connA, queue, 8, 10, 2*time.Second, logger, handlerA)

	select {
	case <-firstSuccess:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first message processed before disconnect")
	}

	// 模拟断线：关闭连接，消费者 Run 必须返回错误并丢弃旧管道在途消息。
	if err := connA.Close(); err != nil {
		t.Fatalf("close first RabbitMQ connection: %v", err)
	}
	if err := waitRun(t, rcA.done, 3*time.Second); err == nil {
		t.Fatal("first consumer Run() error = nil, want non-nil error after disconnect")
	}

	// 新消费者使用新连接接管同一队列，继续消费剩余/重投消息。
	connB := openConnection(t)
	checkCh := openChannel(t, connB)
	handlerB := &recordingOrderHandler{
		next: realHandler,
		seq:  seq,
	}
	rcB := startConsumer(t, connB, queue, 8, 10, 2*time.Second, logger, handlerB)

	waitForCondition(t, 5*time.Second, "orders sync_count reaches 4 via new consumer", func() bool {
		row, ok := queryOrderRow(t, db, orderID)
		return ok && row.SyncCount == total && row.Status == "synced"
	})

	rcB.cancel()
	if err := waitRun(t, rcB.done, 3*time.Second); err != nil {
		t.Fatalf("second consumer Run() error = %v, want nil", err)
	}
	waitQueueEmpty(t, checkCh, queue, 2*time.Second)
	waitQueueEmpty(t, checkCh, rabbitmq.DLQName(queue), 2*time.Second)

	row, ok := queryOrderRow(t, db, orderID)
	if !ok {
		t.Fatalf("orders row for %q not found", orderID)
	}
	if row.SyncCount != total || row.Num != total || row.Status != "synced" {
		t.Errorf("orders row = %+v, want sync_count=%d num=%d status=synced", row, total, total)
	}
	if got := countInboxRows(t, db, orderID); got != total {
		t.Errorf("consumer_inbox rows = %d, want %d", got, total)
	}

	// 跨断线重连，同一 business_id 的处理顺序不倒退。
	recorded := seq.snapshot()
	if len(recorded) == 0 {
		t.Fatal("no successful handler calls recorded")
	}
	index := make(map[string]int, total)
	for i, id := range messageIDs {
		index[id] = i + 1
	}
	seen := make(map[string]bool, total)
	last := 0
	for _, id := range recorded {
		orderNum, ok := index[id]
		if !ok {
			t.Fatalf("unexpected recorded message id %q", id)
		}
		if orderNum < last {
			t.Errorf("message processing order not preserved across reconnect: %v", recorded)
			break
		}
		last = orderNum
		seen[id] = true
	}
	if !seen[messageIDs[0]] {
		t.Errorf("first message %q was not processed", messageIDs[0])
	}
	if len(seen) != total {
		t.Errorf("processed distinct messages = %d, want %d (recorded=%v)", len(seen), total, recorded)
	}
}
