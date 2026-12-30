package message

import (
	"bytes"
	"encoding/hex"
	"testing"
	"time"
)

func TestMessageFields(t *testing.T) {
	receivedAt := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	msg := Message{
		MessageID:  "msg-1",
		BusinessID: "biz-1",
		EventType:  "order.created",
		Payload:    []byte(`{"order_id":1}`),
		ReceivedAt: receivedAt,
	}

	if msg.MessageID != "msg-1" {
		t.Errorf("MessageID = %q, want %q", msg.MessageID, "msg-1")
	}
	if msg.BusinessID != "biz-1" {
		t.Errorf("BusinessID = %q, want %q", msg.BusinessID, "biz-1")
	}
	if msg.EventType != "order.created" {
		t.Errorf("EventType = %q, want %q", msg.EventType, "order.created")
	}
	if !bytes.Equal(msg.Payload, []byte(`{"order_id":1}`)) {
		t.Errorf("Payload = %q, want %q", msg.Payload, `{"order_id":1}`)
	}
	if !msg.ReceivedAt.Equal(receivedAt) {
		t.Errorf("ReceivedAt = %v, want %v", msg.ReceivedAt, receivedAt)
	}
}

func TestDeriveMessageID(t *testing.T) {
	payload := []byte(`{"order_id":"ORDER-1","num":2}`)

	first := DeriveMessageID("ORDER-1", payload)
	second := DeriveMessageID("ORDER-1", payload)
	if first != second {
		t.Fatalf("DeriveMessageID not deterministic: %q != %q", first, second)
	}
	if len(first) != 64 {
		t.Errorf("DeriveMessageID length = %d, want 64 (sha256 hex)", len(first))
	}
	if _, err := hex.DecodeString(first); err != nil {
		t.Errorf("DeriveMessageID = %q is not hex: %v", first, err)
	}

	if got := DeriveMessageID("ORDER-2", payload); got == first {
		t.Errorf("DeriveMessageID for different business_id = %q, want different from %q", got, first)
	}
	if got := DeriveMessageID("ORDER-1", []byte(`{"order_id":"ORDER-1","num":3}`)); got == first {
		t.Errorf("DeriveMessageID for different payload = %q, want different from %q", got, first)
	}
}
