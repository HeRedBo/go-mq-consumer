package partition

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gomysql "github.com/go-sql-driver/mysql"

	"github.com/HeRedBo/go-mq-consumer/internal/handler"
	"github.com/HeRedBo/go-mq-consumer/internal/message"
	"github.com/HeRedBo/go-mq-consumer/internal/retry"
)

type dlqCall struct {
	ctx context.Context
	msg retry.DLQMessage
}

type fakeDLQ struct {
	mu    sync.Mutex
	calls []dlqCall
	err   error
}

func (f *fakeDLQ) Publish(ctx context.Context, msg retry.DLQMessage) error {
	f.mu.Lock()
	f.calls = append(f.calls, dlqCall{ctx: ctx, msg: msg})
	err := f.err
	f.mu.Unlock()
	return err
}

func (f *fakeDLQ) snapshot() []dlqCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]dlqCall(nil), f.calls...)
}

func newTestExecutor(
	p *Partition,
	h handler.Handler,
	acker Acker,
	dlq DLQPublisher,
	logger *slog.Logger,
	timeout time.Duration,
	state *ShutdownState,
	policy retry.Policy,
) *Executor {
	return NewExecutor(ExecutorOptions{
		Partition:      p,
		Handler:        h,
		Acker:          acker,
		DLQ:            dlq,
		Logger:         logger,
		MessageTimeout: timeout,
		State:          state,
		RetryPolicy:    policy,
		DLQName:        "test.dlq",
	})
}

func TestExecutorRetriesTransientErrorThenSucceeds(t *testing.T) {
	p := New(0, 1)
	submitTestTasks(t, p, 1)
	p.Close()

	var calls atomic.Int32
	h := handlerFunc(func(ctx context.Context, _ message.Message) error {
		if _, ok := ctx.Deadline(); !ok {
			return errors.New("handler context missing deadline")
		}
		if calls.Add(1) < 3 {
			return &gomysql.MySQLError{Number: 1213, Message: "Deadlock found"}
		}
		return nil
	})

	// jitter=1 时默认指数退避：第 1 次 10ms，第 2 次 20ms，共约 30ms。
	// Phase 3 无 DB Limiter，退避等待在可取消 timer 中完成且不持有任何 DB 许可。
	policy := retry.NewPolicy(2, 10*time.Millisecond, 50*time.Millisecond, func() float64 { return 1 })
	dlq := &fakeDLQ{}
	acker := &fakeAcker{}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	exec := newTestExecutor(p, h, acker, dlq, logger, time.Second, &ShutdownState{}, policy)

	startedAt := time.Now()
	exec.Run(context.Background())
	elapsed := time.Since(startedAt)

	if got := calls.Load(); got != 3 {
		t.Errorf("handler calls = %d, want 3", got)
	}
	assertAckRecords(t, acker.snapshot(), []ackRecord{{tag: 1}})
	if calls := dlq.snapshot(); len(calls) != 0 {
		t.Errorf("dlq calls = %d, want 0", len(calls))
	}
	stats := p.Stats()
	if stats.Processed != 1 || stats.Failed != 0 {
		t.Errorf("Stats = %+v, want processed=1 failed=0", stats)
	}
	if elapsed < 25*time.Millisecond {
		t.Errorf("elapsed = %s, want >= 25ms to prove backoff wait happened", elapsed)
	}
	if elapsed > 2*time.Second {
		t.Errorf("elapsed = %s, want < 2s", elapsed)
	}
	logs := logBuf.String()
	for _, want := range []string{
		"transient error, retrying message",
		"error_class=transient",
		"msg=\"message processed\"",
		"attempts=3",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}

func TestExecutorRetriesExhaustedSendsDLQWithAttempts(t *testing.T) {
	p := New(0, 1)
	submitTestTasks(t, p, 1)
	p.Close()

	var calls atomic.Int32
	h := handlerFunc(func(context.Context, message.Message) error {
		calls.Add(1)
		return &gomysql.MySQLError{Number: 1213, Message: "Deadlock found"}
	})

	policy := retry.NewPolicy(2, time.Millisecond, 5*time.Millisecond, func() float64 { return 0 })
	dlq := &fakeDLQ{}
	acker := &fakeAcker{}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	exec := newTestExecutor(p, h, acker, dlq, logger, time.Second, &ShutdownState{}, policy)
	exec.Run(context.Background())

	if got := calls.Load(); got != 3 {
		t.Errorf("handler calls = %d, want 3 (initial + 2 retries)", got)
	}
	assertAckRecords(t, acker.snapshot(), []ackRecord{{tag: 1}})

	callsList := dlq.snapshot()
	if len(callsList) != 1 {
		t.Fatalf("dlq calls = %d, want 1", len(callsList))
	}
	msg := callsList[0].msg
	if msg.Attempts != 3 {
		t.Errorf("dlq attempts = %d, want 3", msg.Attempts)
	}
	if msg.ErrorClass != retry.ErrorClassTransient {
		t.Errorf("dlq error_class = %q, want transient", msg.ErrorClass)
	}
	if msg.MessageID != "msg-1" || msg.BusinessID != "biz" {
		t.Errorf("dlq message_id/business_id = %q/%q, want msg-1/biz", msg.MessageID, msg.BusinessID)
	}
	if !strings.Contains(msg.Error, "Deadlock") {
		t.Errorf("dlq error = %q, want it to contain Deadlock", msg.Error)
	}

	stats := p.Stats()
	if stats.Processed != 0 || stats.Failed != 1 {
		t.Errorf("Stats = %+v, want processed=0 failed=1", stats)
	}
	logs := logBuf.String()
	for _, want := range []string{
		"message failed and sent to dlq",
		"attempts=3",
		"error_class=transient",
		"dlq=test.dlq",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}

func TestExecutorPermanentErrorSkipsRetryAndSendsDLQ(t *testing.T) {
	p := New(0, 1)
	submitTestTasks(t, p, 1)
	p.Close()

	var calls atomic.Int32
	h := handlerFunc(func(context.Context, message.Message) error {
		calls.Add(1)
		return errors.New("invalid num: must be integer")
	})

	policy := retry.NewPolicy(2, 100*time.Millisecond, 500*time.Millisecond, func() float64 { return 1 })
	dlq := &fakeDLQ{}
	acker := &fakeAcker{}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	exec := newTestExecutor(p, h, acker, dlq, logger, time.Second, &ShutdownState{}, policy)
	exec.Run(context.Background())

	if got := calls.Load(); got != 1 {
		t.Errorf("handler calls = %d, want 1 (permanent errors must not retry)", got)
	}
	assertAckRecords(t, acker.snapshot(), []ackRecord{{tag: 1}})
	callsList := dlq.snapshot()
	if len(callsList) != 1 {
		t.Fatalf("dlq calls = %d, want 1", len(callsList))
	}
	if callsList[0].msg.ErrorClass != retry.ErrorClassPermanent || callsList[0].msg.Attempts != 1 {
		t.Errorf("dlq error_class/attempts = %q/%d, want permanent/1",
			callsList[0].msg.ErrorClass, callsList[0].msg.Attempts)
	}
	if callsList[0].msg.Error != "invalid num: must be integer" {
		t.Errorf("dlq error = %q, want original handler error", callsList[0].msg.Error)
	}
	if stats := p.Stats(); stats.Processed != 0 || stats.Failed != 1 {
		t.Errorf("Stats = %+v, want processed=0 failed=1", stats)
	}
}

func TestExecutorDLQFailureNacksWithRequeue(t *testing.T) {
	p := New(0, 1)
	submitTestTasks(t, p, 1)
	p.Close()

	h := handlerFunc(func(context.Context, message.Message) error {
		return errors.New("invalid num: must be integer")
	})
	dlq := &fakeDLQ{err: errors.New("publish channel closed")}
	acker := &fakeAcker{}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	exec := newTestExecutor(p, h, acker, dlq, logger, time.Second, &ShutdownState{}, retry.DefaultPolicy())
	exec.Run(context.Background())

	assertAckRecords(t, acker.snapshot(), []ackRecord{{tag: 1, nack: true, requeue: true}})
	if len(dlq.snapshot()) != 1 {
		t.Errorf("dlq calls = %d, want 1", len(dlq.snapshot()))
	}
	if stats := p.Stats(); stats.Processed != 0 || stats.Failed != 1 {
		t.Errorf("Stats = %+v, want processed=0 failed=1", stats)
	}
	logs := logBuf.String()
	for _, want := range []string{"failed to publish message to dlq", "publish channel closed"} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}

func TestExecutorMessageTimeoutCancelsBackoffAndSendsDLQ(t *testing.T) {
	p := New(0, 1)
	submitTestTasks(t, p, 1)
	p.Close()

	var calls atomic.Int32
	h := handlerFunc(func(context.Context, message.Message) error {
		calls.Add(1)
		return &gomysql.MySQLError{Number: 1213, Message: "Deadlock found"}
	})

	// 第 1 次重试退避在 jitter=0 时为 50ms，大于 message_timeout 25ms，
	// 退避等待应被消息总 context 取消并进入终态失败（DLQ）。
	policy := retry.NewPolicy(2, 100*time.Millisecond, 500*time.Millisecond, func() float64 { return 0 })
	dlq := &fakeDLQ{}
	acker := &fakeAcker{}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	exec := newTestExecutor(p, h, acker, dlq, logger, 25*time.Millisecond, &ShutdownState{}, policy)

	startedAt := time.Now()
	exec.Run(context.Background())
	elapsed := time.Since(startedAt)

	if got := calls.Load(); got != 1 {
		t.Errorf("handler calls = %d, want 1 (backoff should be canceled by message timeout)", got)
	}
	if elapsed < 20*time.Millisecond {
		t.Errorf("elapsed = %s, want >= 20ms (message timeout)", elapsed)
	}
	if elapsed > time.Second {
		t.Errorf("elapsed = %s, want < 1s", elapsed)
	}
	assertAckRecords(t, acker.snapshot(), []ackRecord{{tag: 1}})
	callsList := dlq.snapshot()
	if len(callsList) != 1 {
		t.Fatalf("dlq calls = %d, want 1", len(callsList))
	}
	if callsList[0].msg.Attempts != 1 || callsList[0].msg.ErrorClass != retry.ErrorClassPermanent {
		t.Errorf("dlq attempts/error_class = %d/%q, want 1/permanent",
			callsList[0].msg.Attempts, callsList[0].msg.ErrorClass)
	}
	if !strings.Contains(callsList[0].msg.Error, "context deadline exceeded") {
		t.Errorf("dlq error = %q, want context deadline exceeded", callsList[0].msg.Error)
	}
	if stats := p.Stats(); stats.Processed != 0 || stats.Failed != 1 {
		t.Errorf("Stats = %+v, want processed=0 failed=1", stats)
	}
}
