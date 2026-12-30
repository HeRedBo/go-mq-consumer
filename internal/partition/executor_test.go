package partition

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HeRedBo/go-mq-consumer/internal/message"
	"github.com/HeRedBo/go-mq-consumer/internal/retry"
)

type ackRecord struct {
	tag     uint64
	nack    bool
	requeue bool
}

type fakeAcker struct {
	mu      sync.Mutex
	records []ackRecord
}

func (f *fakeAcker) Ack(tag uint64) {
	f.mu.Lock()
	f.records = append(f.records, ackRecord{tag: tag})
	f.mu.Unlock()
}

func (f *fakeAcker) Nack(tag uint64, requeue bool) {
	f.mu.Lock()
	f.records = append(f.records, ackRecord{tag: tag, nack: true, requeue: requeue})
	f.mu.Unlock()
}

func (f *fakeAcker) snapshot() []ackRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ackRecord(nil), f.records...)
}

type handlerFunc func(ctx context.Context, msg message.Message) error

func (h handlerFunc) Handle(ctx context.Context, msg message.Message) error {
	return h(ctx, msg)
}

func testMessage(tag uint64) message.Message {
	return message.Message{
		MessageID:  fmt.Sprintf("msg-%d", tag),
		BusinessID: "biz",
		Payload:    []byte(fmt.Sprintf(`{"order_id":"biz","seq":%d}`, tag)),
	}
}

func submitTestTasks(t *testing.T, p *Partition, tags ...uint64) {
	t.Helper()
	for _, tag := range tags {
		err := p.Submit(context.Background(), Task{
			DeliveryTag: tag,
			Message:     testMessage(tag),
		})
		if err != nil {
			t.Fatalf("Submit(tag=%d) error = %v", tag, err)
		}
	}
}

func TestExecutorProcessesSeriallyInFIFOOrder(t *testing.T) {
	p := New(0, 4)
	submitTestTasks(t, p, 1, 2, 3)
	p.Close()

	var (
		mu        sync.Mutex
		order     []string
		active    int
		maxActive int
	)
	h := handlerFunc(func(_ context.Context, msg message.Message) error {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()

		time.Sleep(5 * time.Millisecond)

		mu.Lock()
		order = append(order, msg.MessageID)
		active--
		mu.Unlock()
		return nil
	})

	acker := &fakeAcker{}
	state := &ShutdownState{}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	exec := NewExecutor(ExecutorOptions{
		Partition:      p,
		Handler:        h,
		Acker:          acker,
		DLQ:            &fakeDLQ{},
		Logger:         logger,
		MessageTimeout: time.Second,
		State:          state,
	})
	exec.Run(context.Background())

	wantOrder := []string{"msg-1", "msg-2", "msg-3"}
	if len(order) != len(wantOrder) {
		t.Fatalf("handler order = %v, want %v", order, wantOrder)
	}
	for i, want := range wantOrder {
		if order[i] != want {
			t.Errorf("handler order[%d] = %q, want %q", i, order[i], want)
		}
	}
	if maxActive != 1 {
		t.Errorf("maxActive = %d, want 1 (partition must be serial)", maxActive)
	}

	wantAcks := []ackRecord{{tag: 1}, {tag: 2}, {tag: 3}}
	assertAckRecords(t, acker.snapshot(), wantAcks)

	stats := p.Stats()
	if stats.Processed != 3 || stats.Failed != 0 {
		t.Errorf("Stats = %+v, want processed=3 failed=0", stats)
	}
	if stats.LastProcessingDuration <= 0 {
		t.Errorf("LastProcessingDuration = %s, want > 0", stats.LastProcessingDuration)
	}
}

func TestExecutorPermanentFailureSendsDLQThenAcksAndContinues(t *testing.T) {
	p := New(0, 4)
	submitTestTasks(t, p, 1, 2, 3)
	p.Close()

	var (
		mu    sync.Mutex
		order []uint64
	)
	h := handlerFunc(func(_ context.Context, msg message.Message) error {
		var tag uint64
		if _, err := fmt.Sscanf(msg.MessageID, "msg-%d", &tag); err != nil {
			return err
		}
		mu.Lock()
		order = append(order, tag)
		mu.Unlock()
		if tag == 1 {
			return errors.New("boom")
		}
		return nil
	})

	acker := &fakeAcker{}
	dlq := &fakeDLQ{}
	state := &ShutdownState{}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	exec := NewExecutor(ExecutorOptions{
		Partition:      p,
		Handler:        h,
		Acker:          acker,
		DLQ:            dlq,
		Logger:         logger,
		MessageTimeout: time.Second,
		State:          state,
		DLQName:        "test.dlq",
	})
	exec.Run(context.Background())

	if len(order) != 3 || order[0] != 1 || order[1] != 2 || order[2] != 3 {
		t.Fatalf("handler order = %v, want [1 2 3]", order)
	}
	wantAcks := []ackRecord{
		{tag: 1},
		{tag: 2},
		{tag: 3},
	}
	assertAckRecords(t, acker.snapshot(), wantAcks)

	calls := dlq.snapshot()
	if len(calls) != 1 {
		t.Fatalf("dlq calls = %d, want 1", len(calls))
	}
	if calls[0].msg.MessageID != "msg-1" || calls[0].msg.BusinessID != "biz" {
		t.Errorf("dlq msg id/business = %q/%q, want msg-1/biz", calls[0].msg.MessageID, calls[0].msg.BusinessID)
	}
	if calls[0].msg.ErrorClass != retry.ErrorClassPermanent || calls[0].msg.Attempts != 1 {
		t.Errorf("dlq error_class/attempts = %q/%d, want permanent/1", calls[0].msg.ErrorClass, calls[0].msg.Attempts)
	}

	stats := p.Stats()
	if stats.Processed != 2 || stats.Failed != 1 {
		t.Errorf("Stats = %+v, want processed=2 failed=1", stats)
	}
}

func TestExecutorShutdownFailureRequeuesAndUsesShutdownDeadline(t *testing.T) {
	p := New(0, 2)
	submitTestTasks(t, p, 7)
	p.Close()

	state := &ShutdownState{}
	deadline := time.Now().Add(time.Second)
	state.BeginShutdown(deadline)

	var gotDeadline time.Time
	h := handlerFunc(func(ctx context.Context, _ message.Message) error {
		if d, ok := ctx.Deadline(); ok {
			gotDeadline = d
		}
		return errors.New("drain failure")
	})

	acker := &fakeAcker{}
	dlq := &fakeDLQ{}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	exec := NewExecutor(ExecutorOptions{
		Partition:      p,
		Handler:        h,
		Acker:          acker,
		DLQ:            dlq,
		Logger:         logger,
		MessageTimeout: time.Second,
		State:          state,
		DLQName:        "test.dlq",
	})
	exec.Run(context.Background())

	if !gotDeadline.Equal(deadline) {
		t.Errorf("handler ctx deadline = %s, want shutdown deadline %s", gotDeadline, deadline)
	}
	assertAckRecords(t, acker.snapshot(), []ackRecord{{tag: 7, nack: true, requeue: true}})
	if calls := dlq.snapshot(); len(calls) != 0 {
		t.Errorf("dlq calls = %d, want 0 during shutdown drain", len(calls))
	}
	if stats := p.Stats(); stats.Processed != 0 || stats.Failed != 1 {
		t.Errorf("Stats = %+v, want processed=0 failed=1", stats)
	}
}

func TestExecutorStopsRemainingTasksAfterShutdownDeadline(t *testing.T) {
	p := New(0, 4)
	submitTestTasks(t, p, 1, 2, 3)
	p.Close()

	state := &ShutdownState{}
	state.BeginShutdown(time.Now().Add(time.Minute))

	var calls atomic.Int32
	h := handlerFunc(func(_ context.Context, _ message.Message) error {
		calls.Add(1)
		// 第一条处理完后把统一截止时间改为已过期，验证后续任务被放弃。
		state.BeginShutdown(time.Now().Add(-time.Millisecond))
		return nil
	})

	acker := &fakeAcker{}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	exec := NewExecutor(ExecutorOptions{
		Partition:      p,
		Handler:        h,
		Acker:          acker,
		DLQ:            &fakeDLQ{},
		Logger:         logger,
		MessageTimeout: time.Second,
		State:          state,
	})
	exec.Run(context.Background())

	if got := calls.Load(); got != 1 {
		t.Errorf("handler calls = %d, want 1 (remaining tasks must be dropped)", got)
	}
	assertAckRecords(t, acker.snapshot(), []ackRecord{{tag: 1}})
	if !strings.Contains(logBuf.String(), "partition executor stopping after shutdown deadline") {
		t.Errorf("logs = %q, want deadline stop warning", logBuf.String())
	}
}

func TestExecutorPipelineCancelDropsBufferedTasks(t *testing.T) {
	p := New(0, 4)
	submitTestTasks(t, p, 1, 2, 3)

	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	var calls atomic.Int32
	h := handlerFunc(func(handlerCtx context.Context, _ message.Message) error {
		calls.Add(1)
		close(started)
		<-handlerCtx.Done()
		return handlerCtx.Err()
	})

	acker := &fakeAcker{}
	dlq := &fakeDLQ{}
	state := &ShutdownState{}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	exec := NewExecutor(ExecutorOptions{
		Partition:      p,
		Handler:        h,
		Acker:          acker,
		DLQ:            dlq,
		Logger:         logger,
		MessageTimeout: time.Second,
		State:          state,
		DLQName:        "test.dlq",
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		exec.Run(ctx)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for handler to start")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for executor to stop after pipeline cancellation")
	}
	p.Close()

	if got := calls.Load(); got != 1 {
		t.Errorf("handler calls = %d, want 1 (buffered tasks must be dropped)", got)
	}
	if got := acker.snapshot(); len(got) != 0 {
		t.Errorf("ack records = %+v, want none after pipeline cancellation", got)
	}
	if calls := dlq.snapshot(); len(calls) != 0 {
		t.Errorf("dlq calls = %d, want 0 after pipeline cancellation", len(calls))
	}
	stats := p.Stats()
	if stats.Processed != 0 || stats.Failed != 0 {
		t.Errorf("Stats = %+v, want no processed/failed after cancellation", stats)
	}
}

func assertAckRecords(t *testing.T, got, want []ackRecord) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("ack records = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("ack records[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}
