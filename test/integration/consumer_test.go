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
	mu      sync.Mutex
	calls   []message.Message
	errFor  map[string]error
	delay   time.Duration
	started chan message.Message
	called  chan message.Message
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

type runningConsumer struct {
	cancel context.CancelFunc
	done   chan error
}

func startConsumer(
	t *testing.T,
	conn *amqp.Connection,
	queue string,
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

	c := consumer.New(ch, conn, queue, prefetch, shutdownTimeout, logger, h)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		_ = ch.Close()
	})

	return &runningConsumer{cancel: cancel, done: done}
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
			body: `{"order_id":"B200","extra":"ignored"}`,
		},
	}
	for _, item := range sent {
		publishMessage(t, pubCh, queue, item.body, item.messageID)
	}

	h := &recordingHandler{called: make(chan message.Message, len(sent))}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, 10, 2*time.Second, logger, h)

	waitCalled(t, h.called, len(sent), 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	calls := h.snapshot()
	if len(calls) != len(sent) {
		t.Fatalf("handler calls = %d, want %d", len(calls), len(sent))
	}

	wantBusinessIDs := []string{"A100", "12345", "B200"}
	for i, want := range wantBusinessIDs {
		if calls[i].BusinessID != want {
			t.Errorf("calls[%d].BusinessID = %q, want %q", i, calls[i].BusinessID, want)
		}
		if string(calls[i].Payload) != sent[i].body {
			t.Errorf("calls[%d].Payload = %q, want %q", i, calls[i].Payload, sent[i].body)
		}
		if calls[i].MessageID != sent[i].messageID {
			t.Errorf("calls[%d].MessageID = %q, want %q", i, calls[i].MessageID, sent[i].messageID)
		}
		if calls[i].EventType != "" {
			t.Errorf("calls[%d].EventType = %q, want empty", i, calls[i].EventType)
		}
		if calls[i].ReceivedAt.IsZero() {
			t.Errorf("calls[%d].ReceivedAt is zero, want receive time", i)
		}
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
	rc := startConsumer(t, conn, queue, 10, 2*time.Second, logger, h)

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

	publishMessage(t, pubCh, queue, `{"order_id":"FAIL-1"}`, "msg-fail")
	publishMessage(t, pubCh, queue, `{"order_id":"OK-1"}`, "msg-ok")

	h := &recordingHandler{
		errFor: map[string]error{"FAIL-1": errors.New("handler failed")},
		called: make(chan message.Message, 4),
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, 10, 2*time.Second, logger, h)

	waitCalled(t, h.called, 2, 5*time.Second)
	rc.cancel()
	if err := waitRun(t, rc.done, 3*time.Second); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	calls := h.snapshot()
	if len(calls) != 2 {
		t.Fatalf("handler calls = %d, want 2 (failed message must not be redelivered)", len(calls))
	}
	if calls[0].BusinessID != "FAIL-1" || calls[1].BusinessID != "OK-1" {
		t.Fatalf("handled business IDs = [%s %s], want [FAIL-1 OK-1]", calls[0].BusinessID, calls[1].BusinessID)
	}
	failCount := 0
	for _, call := range calls {
		if call.BusinessID == "FAIL-1" {
			failCount++
		}
	}
	if failCount != 1 {
		t.Errorf("FAIL-1 handler call count = %d, want 1", failCount)
	}

	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
}

func TestConsumerGracefulShutdownDrainsDeliveredMessages(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	const total = 5
	for i := 0; i < total; i++ {
		publishMessage(t, pubCh, queue, fmt.Sprintf(`{"order_id":"G-%d"}`, i+1), "")
	}

	h := &recordingHandler{
		delay:   60 * time.Millisecond,
		started: make(chan message.Message, total),
		called:  make(chan message.Message, total),
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	shutdownTimeout := 3 * time.Second
	rc := startConsumer(t, conn, queue, total, shutdownTimeout, logger, h)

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
	waitQueueEmpty(t, pubCh, queue, 2*time.Second)
}

func TestConsumerReturnsErrorWhenConnectionClosed(t *testing.T) {
	conn := openConnection(t)
	queue := setupQueue(t, conn)
	pubCh := openChannel(t, conn)

	h := &recordingHandler{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rc := startConsumer(t, conn, queue, 10, 2*time.Second, logger, h)

	waitConsumerCount(t, pubCh, queue, 1, 5*time.Second)

	if err := conn.Close(); err != nil {
		t.Fatalf("close RabbitMQ connection: %v", err)
	}

	err := waitRun(t, rc.done, 3*time.Second)
	if err == nil {
		t.Fatal("Run() error = nil, want non-nil error after connection closed")
	}
}
