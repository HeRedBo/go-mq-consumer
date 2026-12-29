package handler

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/HeRedBo/go-mq-consumer/internal/message"
)

func TestLogHandlerHandle(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	h := NewLogHandler(logger)

	msg := message.Message{
		BusinessID: "ORDER-100",
		MessageID:  "msg-1",
		EventType:  "order.created",
		Payload:    []byte(`{"order_id":"ORDER-100"}`),
	}

	if err := h.Handle(context.Background(), msg); err != nil {
		t.Fatalf("Handle() error = %v, want nil", err)
	}

	out := buf.String()
	for _, want := range []string{
		`"msg":"message handled"`,
		`"business_id":"ORDER-100"`,
		`"message_id":"msg-1"`,
		`"event_type":"order.created"`,
		`"payload_bytes":24`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("log output = %q, want it to contain %q", out, want)
		}
	}
}
