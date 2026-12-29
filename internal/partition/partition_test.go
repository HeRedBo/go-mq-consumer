package partition

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestNewPartitionCapacity(t *testing.T) {
	for _, prefetch := range []int{1, 4, 200} {
		p := New(3, prefetch)
		if p.ID() != 3 {
			t.Errorf("ID() = %d, want 3", p.ID())
		}
		if p.Capacity() != prefetch || cap(p.tasks) != prefetch {
			t.Errorf("capacity = %d / %d, want %d", p.Capacity(), cap(p.tasks), prefetch)
		}
		stats := p.Stats()
		if stats.ID != 3 || stats.Length != 0 || stats.Processed != 0 || stats.Failed != 0 {
			t.Errorf("initial Stats() = %+v, want zero stats for id 3", stats)
		}
	}
}

func TestPartitionFIFOAndLength(t *testing.T) {
	p := New(1, 4)
	ctx := context.Background()

	for tag := uint64(1); tag <= 4; tag++ {
		task := Task{
			DeliveryTag: tag,
			Message:     testMessage(tag),
			Redelivered: tag%2 == 0,
		}
		if err := p.Submit(ctx, task); err != nil {
			t.Fatalf("Submit(tag=%d) error = %v", tag, err)
		}
	}
	if got := p.Stats().Length; got != 4 {
		t.Errorf("Length after filling = %d, want 4", got)
	}

	for want := uint64(1); want <= 4; want++ {
		got := <-p.tasks
		if got.DeliveryTag != want {
			t.Errorf("received DeliveryTag = %d, want %d (FIFO)", got.DeliveryTag, want)
		}
		if got.Message.BusinessID != "biz" {
			t.Errorf("received BusinessID = %q, want biz", got.Message.BusinessID)
		}
		if got.Redelivered != (want%2 == 0) {
			t.Errorf("received Redelivered = %v, want %v", got.Redelivered, want%2 == 0)
		}
	}
	if got := p.Stats().Length; got != 0 {
		t.Errorf("Length after drain = %d, want 0", got)
	}
}

func TestPartitionSubmitHonorsContextCancel(t *testing.T) {
	p := New(0, 1)
	if err := p.Submit(context.Background(), Task{DeliveryTag: 1}); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := p.Submit(ctx, Task{DeliveryTag: 2})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Submit() error = %v, want context.Canceled", err)
	}
	if got := p.Stats().Length; got != 1 {
		t.Errorf("Length = %d, want 1 (second task must not be buffered)", got)
	}
}

func TestPartitionStatsConcurrentAccess(t *testing.T) {
	p := New(0, 8)

	const (
		writers            = 8
		processedPerWriter = 200
		failedPerWriter    = 100
		readers            = 4
		readsPerReader     = 500
	)

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < processedPerWriter; i++ {
				p.recordProcessed(time.Duration(i+1) * time.Microsecond)
			}
			for i := 0; i < failedPerWriter; i++ {
				p.recordFailed(time.Duration(i+1) * time.Microsecond)
			}
		}()
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < readsPerReader; i++ {
				_ = p.Stats()
			}
		}()
	}
	wg.Wait()

	stats := p.Stats()
	if stats.Processed != writers*processedPerWriter {
		t.Errorf("Processed = %d, want %d", stats.Processed, writers*processedPerWriter)
	}
	if stats.Failed != writers*failedPerWriter {
		t.Errorf("Failed = %d, want %d", stats.Failed, writers*failedPerWriter)
	}
}
