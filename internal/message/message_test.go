package message

import (
	"bytes"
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
