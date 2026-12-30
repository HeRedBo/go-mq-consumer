package retry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type publishedCall struct {
	exchange  string
	key       string
	mandatory bool
	immediate bool
	msg       amqp.Publishing
}

type fakePublishChannel struct {
	mu        sync.Mutex
	calls     []publishedCall
	active    int
	maxActive int
	publishFn func(ctx context.Context, exchange, key string, msg amqp.Publishing) error
}

func (f *fakePublishChannel) PublishWithContext(
	ctx context.Context,
	exchange, key string,
	mandatory, immediate bool,
	msg amqp.Publishing,
) error {
	f.mu.Lock()
	f.active++
	if f.active > f.maxActive {
		f.maxActive = f.active
	}
	f.calls = append(f.calls, publishedCall{
		exchange:  exchange,
		key:       key,
		mandatory: mandatory,
		immediate: immediate,
		msg:       msg,
	})
	fn := f.publishFn
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		f.active--
		f.mu.Unlock()
	}()

	if fn != nil {
		return fn(ctx, exchange, key, msg)
	}
	return nil
}

func (f *fakePublishChannel) snapshot() (calls []publishedCall, maxActive int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]publishedCall(nil), f.calls...), f.maxActive
}

func TestPublisherPublishesDLQMessagePropertiesAndHeaders(t *testing.T) {
	fake := &fakePublishChannel{}
	pub := NewPublisher(fake, "orders.queue.dlq")
	failedAt := time.Date(2026, 12, 30, 10, 20, 30, 123456789, time.UTC)

	msg := DLQMessage{
		MessageID:  "msg-1",
		BusinessID: "ORDER-1",
		Payload:    []byte(`{"order_id":"ORDER-1"}`),
		Error:      "boom",
		ErrorClass: ErrorClassPermanent,
		Attempts:   3,
		FailedAt:   failedAt,
	}
	if err := pub.Publish(context.Background(), msg); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}
	pub.Stop()

	calls, _ := fake.snapshot()
	if len(calls) != 1 {
		t.Fatalf("publish calls = %d, want 1", len(calls))
	}
	call := calls[0]
	if call.exchange != "" || call.key != "orders.queue.dlq" {
		t.Errorf("exchange/key = %q/%q, want default exchange / orders.queue.dlq", call.exchange, call.key)
	}
	if call.mandatory || call.immediate {
		t.Errorf("mandatory/immediate = %v/%v, want false/false", call.mandatory, call.immediate)
	}
	if call.msg.MessageId != "msg-1" {
		t.Errorf("MessageId = %q, want msg-1", call.msg.MessageId)
	}
	if string(call.msg.Body) != `{"order_id":"ORDER-1"}` {
		t.Errorf("Body = %q, want original payload", call.msg.Body)
	}
	if call.msg.DeliveryMode != amqp.Persistent {
		t.Errorf("DeliveryMode = %d, want Persistent", call.msg.DeliveryMode)
	}

	wantHeaders := map[string]any{
		"x-business-id": "ORDER-1",
		"x-error":       "boom",
		"x-error-class": "permanent",
		"x-attempts":    int32(3),
		"x-failed-at":   failedAt.Format(time.RFC3339Nano),
	}
	for key, want := range wantHeaders {
		got, ok := call.msg.Headers[key]
		if !ok {
			t.Errorf("Headers missing %q", key)
			continue
		}
		if got != want {
			t.Errorf("Headers[%q] = %#v, want %#v", key, got, want)
		}
	}
}

func TestPublisherSerializesConcurrentPublishes(t *testing.T) {
	const workers = 12

	fake := &fakePublishChannel{
		publishFn: func(context.Context, string, string, amqp.Publishing) error {
			time.Sleep(2 * time.Millisecond)
			return nil
		},
	}
	pub := NewPublisher(fake, "q.dlq")

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errCh <- pub.Publish(context.Background(), DLQMessage{
				MessageID: fmt.Sprintf("msg-%d", i),
				Payload:   []byte("{}"),
			})
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Errorf("Publish() error = %v", err)
		}
	}
	pub.Stop()

	calls, maxActive := fake.snapshot()
	if len(calls) != workers {
		t.Errorf("publish calls = %d, want %d", len(calls), workers)
	}
	if maxActive != 1 {
		t.Errorf("max concurrent publish calls = %d, want 1 (single writer)", maxActive)
	}
}

func TestPublisherStopDrainsQueuedRequests(t *testing.T) {
	gate := make(chan struct{})
	firstStarted := make(chan struct{})
	var firstOnce sync.Once
	var callCount atomic.Int32

	fake := &fakePublishChannel{
		publishFn: func(ctx context.Context, _ string, _ string, _ amqp.Publishing) error {
			n := callCount.Add(1)
			if n == 1 {
				firstOnce.Do(func() { close(firstStarted) })
				<-gate
			}
			return nil
		},
	}
	pub := NewPublisher(fake, "q.dlq")

	const queued = 5
	errCh := make(chan error, queued+1)
	var publishWG sync.WaitGroup
	publishWG.Add(queued + 1)
	go func() {
		defer publishWG.Done()
		errCh <- pub.Publish(context.Background(), DLQMessage{MessageID: "msg-0"})
	}()

	select {
	case <-firstStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first publish to start")
	}

	for i := 1; i <= queued; i++ {
		go func(i int) {
			defer publishWG.Done()
			errCh <- pub.Publish(context.Background(), DLQMessage{MessageID: fmt.Sprintf("msg-%d", i)})
		}(i)
	}

	deadline := time.Now().Add(2 * time.Second)
	for len(pub.requests) < queued {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d queued requests, got %d", queued, len(pub.requests))
		}
		time.Sleep(time.Millisecond)
	}

	stopped := make(chan struct{})
	go func() {
		pub.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		t.Fatal("Stop() returned before queued requests were drained")
	case <-time.After(20 * time.Millisecond):
	}

	close(gate)

	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Stop() to drain and exit")
	}

	publishWG.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Errorf("queued Publish() error = %v", err)
		}
	}

	calls, _ := fake.snapshot()
	if len(calls) != queued+1 {
		t.Errorf("publish calls = %d, want %d", len(calls), queued+1)
	}

	// Stop 可重复调用；停止后的 Publish 必须立即报错而不 panic。
	pub.Stop()
	if err := pub.Publish(context.Background(), DLQMessage{}); err == nil {
		t.Fatal("Publish() after Stop error = nil, want error")
	}
}

func TestPublisherPublishErrorPropagates(t *testing.T) {
	fake := &fakePublishChannel{
		publishFn: func(context.Context, string, string, amqp.Publishing) error {
			return errors.New("channel closed")
		},
	}
	pub := NewPublisher(fake, "q.dlq")
	defer pub.Stop()

	err := pub.Publish(context.Background(), DLQMessage{MessageID: "msg-1"})
	if err == nil {
		t.Fatal("Publish() error = nil, want error")
	}
	for _, want := range []string{"publish dlq", "q.dlq", "channel closed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Publish() error = %q, want it to contain %q", err, want)
		}
	}
}
