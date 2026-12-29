package message

import (
	"reflect"
	"strings"
	"testing"
)

func TestDecodeValidMessages(t *testing.T) {
	tests := []struct {
		name           string
		body           string
		wantBusinessID string
	}{
		{
			name:           "string order_id",
			body:           `{"order_id":"A100","m_id":"M1","product_id":"P1","goods_sku":"SKU1","num":2}`,
			wantBusinessID: "A100",
		},
		{
			name:           "numeric order_id",
			body:           `{"order_id":12345,"m_id":"M1","product_id":"P1","goods_sku":"SKU1","num":2}`,
			wantBusinessID: "12345",
		},
		{
			name:           "large numeric order_id keeps literal form",
			body:           `{"order_id":9007199254740993}`,
			wantBusinessID: "9007199254740993",
		},
		{
			name:           "unknown extra fields tolerated",
			body:           `{"order_id":"A100","extra":"ignored","nested":{"a":1}}`,
			wantBusinessID: "A100",
		},
		{
			name:           "other fields not strictly validated",
			body:           `{"order_id":"A100","m_id":null,"num":"not-a-number"}`,
			wantBusinessID: "A100",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg, err := Decode([]byte(tt.body))
			if err != nil {
				t.Fatalf("Decode() error = %v", err)
			}
			if msg.BusinessID != tt.wantBusinessID {
				t.Errorf("BusinessID = %q, want %q", msg.BusinessID, tt.wantBusinessID)
			}
			if string(msg.Payload) != tt.body {
				t.Errorf("Payload = %q, want %q", msg.Payload, tt.body)
			}
			if msg.MessageID != "" || msg.EventType != "" || !msg.ReceivedAt.IsZero() {
				t.Errorf("MessageID=%q EventType=%q ReceivedAt=%v, want zero values", msg.MessageID, msg.EventType, msg.ReceivedAt)
			}
		})
	}
}

func TestDecodeCopiesPayload(t *testing.T) {
	body := []byte(`{"order_id":"A100"}`)
	msg, err := Decode(body)
	if err != nil {
		t.Fatalf("Decode() error = %v", err)
	}

	body[0] = 'X'
	if string(msg.Payload) == string(body) {
		t.Fatalf("Payload aliases input body; got %q", msg.Payload)
	}
	if !strings.Contains(string(msg.Payload), `"order_id":"A100"`) {
		t.Errorf("Payload = %q, want original body copy", msg.Payload)
	}
}

func TestDecodeErrors(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr string
	}{
		{name: "missing order_id", body: `{"m_id":1}`, wantErr: "order_id is required"},
		{name: "empty order_id string", body: `{"order_id":""}`, wantErr: "order_id is required"},
		{name: "whitespace order_id string", body: `{"order_id":"   "}`, wantErr: "order_id is required"},
		{name: "null order_id", body: `{"order_id":null}`, wantErr: "order_id is required"},
		{name: "boolean order_id", body: `{"order_id":true}`, wantErr: "invalid order_id"},
		{name: "object order_id", body: `{"order_id":{"id":1}}`, wantErr: "invalid order_id"},
		{name: "array order_id", body: `{"order_id":[1]}`, wantErr: "invalid order_id"},
		{name: "invalid json", body: `{"order_id":`, wantErr: "invalid json"},
		{name: "empty body", body: `   `, wantErr: "invalid json"},
		{name: "json array", body: `[{"order_id":"A100"}]`, wantErr: "expected object"},
		{name: "json string", body: `"A100"`, wantErr: "expected object"},
		{name: "json number", body: `123`, wantErr: "expected object"},
		{name: "json null", body: `null`, wantErr: "expected object"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg, err := Decode([]byte(tt.body))
			if err == nil {
				t.Fatalf("Decode() error = nil, want error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Decode() error = %q, want it to contain %q", err, tt.wantErr)
			}
			if tt.body != "" && strings.Contains(err.Error(), tt.body) && len(tt.body) > 10 {
				t.Errorf("Decode() error = %q, must not include full body", err)
			}
			if !reflect.DeepEqual(msg, Message{}) {
				t.Errorf("Decode() msg = %+v, want zero value on error", msg)
			}
		})
	}
}
