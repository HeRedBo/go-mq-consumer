package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/HeRedBo/go-mq-consumer/internal/config"
	"github.com/HeRedBo/go-mq-consumer/internal/consumer"
	"github.com/HeRedBo/go-mq-consumer/internal/handler"
	"github.com/HeRedBo/go-mq-consumer/internal/message"
	"github.com/HeRedBo/go-mq-consumer/internal/partition"
	"github.com/HeRedBo/go-mq-consumer/internal/rabbitmq"
)

const (
	rabbitHost = "127.0.0.1"
	rabbitPort = 5672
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
	if err := rabbitmq.DeclareQueue(ch, queue); err != nil {
		_ = ch.Close()
		t.Fatalf("declare test queue: %v", err)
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

		if _, err := cleanupCh.QueueDelete(queue, false, false, false); err != nil {
			t.Logf("cleanup queue %q: delete: %v", queue, err)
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

func TestConsumerNacksInvalidJSONWithoutRequeue(t *testing.T) {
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

	logs := logBuf.String()
	for _, want := range []string{"failed to decode message", "delivery_tag=1", "redelivered=false", "message processed"} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}

func TestConsumerDoesNotAckHandlerFailure(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	// 同一 business_id 的两条消息：第一条 Handler 失败 Nack(false)，第二条仍应继续处理（用户确认口径）。
	publishMessage(t, pubCh, queue, `{"order_id":"FAIL-1","step":1}`, "msg-fail")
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
		t.Errorf("msg-fail handler call count = %d, want 1", failCount)
	}

	processed, failed := totalStats(rc.c.Stats())
	if processed != 1 || failed != 1 {
		t.Errorf("stats processed/failed = %d/%d, want 1/1", processed, failed)
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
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
