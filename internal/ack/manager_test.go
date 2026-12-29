package ack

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
)

type ackCall struct {
	tag      uint64
	nack     bool
	multiple bool
	requeue  bool
}

type fakeChannel struct {
	mu         sync.Mutex
	calls      []ackCall
	inUse      atomic.Bool
	overlaps   atomic.Int64
	delay      time.Duration
	ackErrors  map[uint64]error
	nackErrors map[uint64]error
}

func (f *fakeChannel) enter() {
	if !f.inUse.CompareAndSwap(false, true) {
		f.overlaps.Add(1)
	}
}

func (f *fakeChannel) leave() {
	f.inUse.Store(false)
}

func (f *fakeChannel) Ack(tag uint64, multiple bool) error {
	f.enter()
	defer f.leave()

	if f.delay > 0 {
		time.Sleep(f.delay)
	}

	f.mu.Lock()
	f.calls = append(f.calls, ackCall{tag: tag, multiple: multiple})
	err := f.ackErrors[tag]
	f.mu.Unlock()
	return err
}

func (f *fakeChannel) Nack(tag uint64, multiple, requeue bool) error {
	f.enter()
	defer f.leave()

	if f.delay > 0 {
		time.Sleep(f.delay)
	}

	f.mu.Lock()
	f.calls = append(f.calls, ackCall{tag: tag, nack: true, multiple: multiple, requeue: requeue})
	err := f.nackErrors[tag]
	f.mu.Unlock()
	return err
}

func (f *fakeChannel) snapshot() []ackCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ackCall(nil), f.calls...)
}

func TestManagerConcurrentSubmittersUseSingleWriter(t *testing.T) {
	fc := &fakeChannel{delay: 50 * time.Microsecond}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	m := NewManager(fc, 8, logger)

	const (
		submitters   = 16
		perSubmitter = 20
		total        = submitters * perSubmitter
	)

	var wg sync.WaitGroup
	for s := 0; s < submitters; s++ {
		wg.Add(1)
		go func(submitter int) {
			defer wg.Done()
			for i := 0; i < perSubmitter; i++ {
				tag := uint64(submitter*perSubmitter + i + 1)
				if i%2 == 0 {
					m.Ack(tag)
				} else {
					m.Nack(tag, i%4 == 3)
				}
			}
		}(s)
	}
	wg.Wait()

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := m.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}

	if got := fc.overlaps.Load(); got != 0 {
		t.Errorf("concurrent AMQP calls detected = %d, want 0 (single writer)", got)
	}

	calls := fc.snapshot()
	if len(calls) != total {
		t.Fatalf("AMQP calls = %d, want %d", len(calls), total)
	}
	seen := make(map[uint64]bool, total)
	for i, call := range calls {
		if call.multiple {
			t.Errorf("calls[%d].multiple = true, want false", i)
		}
		if seen[call.tag] {
			t.Errorf("duplicate delivery_tag %d", call.tag)
		}
		seen[call.tag] = true
	}

	stats := m.Stats()
	if stats.Acked+stats.Nacked != total || stats.Errors != 0 || stats.Dropped != 0 {
		t.Errorf("Stats = %+v, want acked+nacked=%d errors=0 dropped=0", stats, total)
	}
}

func TestManagerStopFlushesQueuedRequestsInOrder(t *testing.T) {
	fc := &fakeChannel{delay: 2 * time.Millisecond}
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	m := NewManager(fc, 10, logger)

	const total = 10
	for tag := uint64(1); tag <= total; tag++ {
		m.Ack(tag)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := m.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}

	calls := fc.snapshot()
	if len(calls) != total {
		t.Fatalf("AMQP calls after Stop = %d, want %d (queued requests must be flushed)", len(calls), total)
	}
	for i, call := range calls {
		if call.tag != uint64(i+1) || call.nack {
			t.Errorf("calls[%d] = %+v, want Ack(tag=%d) in FIFO order", i, call, i+1)
		}
	}
	if got := fc.overlaps.Load(); got != 0 {
		t.Errorf("concurrent AMQP calls detected = %d, want 0", got)
	}
	if stats := m.Stats(); stats.Acked != total || stats.Nacked != 0 || stats.Errors != 0 {
		t.Errorf("Stats = %+v, want acked=%d", stats, total)
	}

	if err := m.Stop(context.Background()); err != nil {
		t.Errorf("second Stop() error = %v, want nil", err)
	}
}

func TestManagerStopDropsRequestsAfterStop(t *testing.T) {
	fc := &fakeChannel{}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	m := NewManager(fc, 4, logger)

	if err := m.Stop(context.Background()); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}

	m.Ack(1)
	m.Nack(2, true)

	if calls := fc.snapshot(); len(calls) != 0 {
		t.Errorf("AMQP calls = %+v, want none after Stop", calls)
	}
	stats := m.Stats()
	if stats.Dropped != 2 || stats.Acked != 0 || stats.Nacked != 0 {
		t.Errorf("Stats = %+v, want dropped=2", stats)
	}

	logs := logBuf.String()
	for _, want := range []string{
		"ack manager stopped, dropping ack request",
		"delivery_tag=1",
		"delivery_tag=2",
		"requeue=true",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}

func TestManagerACKErrorLogsAndContinues(t *testing.T) {
	ackErr := errors.New("ack failed")
	nackErr := errors.New("nack failed")
	fc := &fakeChannel{
		ackErrors:  map[uint64]error{1: ackErr},
		nackErrors: map[uint64]error{2: nackErr},
	}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	m := NewManager(fc, 4, logger)

	m.Ack(1)
	m.Nack(2, true)
	m.Ack(3)
	m.Nack(4, false)

	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := m.Stop(stopCtx); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}

	calls := fc.snapshot()
	if len(calls) != 4 {
		t.Fatalf("AMQP calls = %d, want 4 (errors must not stop writer)", len(calls))
	}
	stats := m.Stats()
	if stats.Errors != 2 || stats.Acked != 1 || stats.Nacked != 1 || stats.Dropped != 0 {
		t.Errorf("Stats = %+v, want errors=2 acked=1 nacked=1", stats)
	}

	logs := logBuf.String()
	for _, want := range []string{
		"failed to ack message",
		"delivery_tag=1",
		"ack failed",
		"failed to nack message",
		"delivery_tag=2",
		"requeue=true",
		"nack failed",
	} {
		if !strings.Contains(logs, want) {
			t.Errorf("logs = %q, want it to contain %q", logs, want)
		}
	}
}
