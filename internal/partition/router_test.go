package partition

import (
	"fmt"
	"hash/fnv"
	"testing"

	"github.com/HeRedBo/go-mq-consumer/internal/message"
)

func TestNewHashRouterRejectsInvalidPartitionCount(t *testing.T) {
	for _, count := range []int{0, -1, -64} {
		if _, err := NewHashRouter(count); err == nil {
			t.Errorf("NewHashRouter(%d) error = nil, want error", count)
		}
	}
}

func TestHashRouterRouteStableAndInRange(t *testing.T) {
	const partitionCount = 64
	router, err := NewHashRouter(partitionCount)
	if err != nil {
		t.Fatalf("NewHashRouter() error = %v", err)
	}
	if router.PartitionCount() != partitionCount {
		t.Fatalf("PartitionCount() = %d, want %d", router.PartitionCount(), partitionCount)
	}

	keys := []string{"A100", "12345", "B200", "order-1", "订单-42"}
	for _, key := range keys {
		msg := message.Message{BusinessID: key}
		wantHash := fnv.New64a()
		if _, err := wantHash.Write([]byte(key)); err != nil {
			t.Fatalf("fnv write: %v", err)
		}
		want := int(wantHash.Sum64() % partitionCount)

		first, err := router.Route(msg)
		if err != nil {
			t.Fatalf("Route(%q) error = %v", key, err)
		}
		if first != want {
			t.Errorf("Route(%q) = %d, want %d", key, first, want)
		}
		if first < 0 || first >= partitionCount {
			t.Errorf("Route(%q) = %d, want in [0, %d)", key, first, partitionCount)
		}

		for i := 0; i < 100; i++ {
			got, err := router.Route(msg)
			if err != nil {
				t.Fatalf("Route(%q) run %d error = %v", key, i, err)
			}
			if got != first {
				t.Fatalf("Route(%q) changed: got %d on run %d, first %d", key, got, i, first)
			}
		}
	}
}

func TestHashRouterRouteCoversRange(t *testing.T) {
	const partitionCount = 8
	router, err := NewHashRouter(partitionCount)
	if err != nil {
		t.Fatalf("NewHashRouter() error = %v", err)
	}

	seen := make(map[int]bool, partitionCount)
	for i := 0; i < 1000; i++ {
		id, err := router.Route(message.Message{BusinessID: fmt.Sprintf("key-%d", i)})
		if err != nil {
			t.Fatalf("Route(key-%d) error = %v", i, err)
		}
		if id < 0 || id >= partitionCount {
			t.Fatalf("Route(key-%d) = %d, want in [0, %d)", i, id, partitionCount)
		}
		seen[id] = true
	}
	if len(seen) != partitionCount {
		t.Errorf("seen partitions = %d, want all %d", len(seen), partitionCount)
	}
}

func TestHashRouterRejectsEmptyBusinessID(t *testing.T) {
	router, err := NewHashRouter(16)
	if err != nil {
		t.Fatalf("NewHashRouter() error = %v", err)
	}
	for _, businessID := range []string{"", "   "} {
		if _, err := router.Route(message.Message{BusinessID: businessID}); err == nil {
			t.Errorf("Route(%q) error = nil, want error", businessID)
		}
	}
}
