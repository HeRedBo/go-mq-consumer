package handler

import (
	"reflect"
	"strings"
	"testing"

	"github.com/HeRedBo/go-mq-consumer/internal/repository"
)

func TestParseOrderSyncPayloadValid(t *testing.T) {
	tests := []struct {
		name string
		body string
		want repository.OrderSyncPayload
	}{
		{
			name: "all fields",
			body: `{"order_id":"ORDER-1","m_id":"M1","product_id":"P1","goods_sku":"SKU1","num":2}`,
			want: repository.OrderSyncPayload{
				OrderID:   "ORDER-1",
				MID:       "M1",
				ProductID: "P1",
				GoodsSKU:  "SKU1",
				Num:       2,
			},
		},
		{
			name: "numeric order_id",
			body: `{"order_id":12345,"m_id":"M1","product_id":"P1","goods_sku":"SKU1","num":1}`,
			want: repository.OrderSyncPayload{
				OrderID:   "12345",
				MID:       "M1",
				ProductID: "P1",
				GoodsSKU:  "SKU1",
				Num:       1,
			},
		},
		{
			name: "missing optional fields tolerate zero values",
			body: `{"order_id":"ORDER-2"}`,
			want: repository.OrderSyncPayload{OrderID: "ORDER-2"},
		},
		{
			name: "null optional fields tolerate zero values",
			body: `{"order_id":"ORDER-3","m_id":null,"product_id":null,"goods_sku":null,"num":null}`,
			want: repository.OrderSyncPayload{OrderID: "ORDER-3"},
		},
		{
			name: "unknown fields ignored",
			body: `{"order_id":"ORDER-4","extra":"ignored","nested":{"a":1},"num":3}`,
			want: repository.OrderSyncPayload{OrderID: "ORDER-4", Num: 3},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseOrderSyncPayload([]byte(tt.body))
			if err != nil {
				t.Fatalf("ParseOrderSyncPayload() error = %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ParseOrderSyncPayload() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestParseOrderSyncPayloadErrors(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr string
	}{
		{name: "empty body", body: "   ", wantErr: "empty body"},
		{name: "invalid json", body: `{"order_id":`, wantErr: "invalid payload json"},
		{name: "array body", body: `[{"order_id":"A"}]`, wantErr: "expected object"},
		{name: "missing order_id", body: `{"m_id":"M1"}`, wantErr: "order_id is required"},
		{name: "empty order_id", body: `{"order_id":""}`, wantErr: "order_id is required"},
		{name: "blank order_id", body: `{"order_id":"   "}`, wantErr: "order_id is required"},
		{name: "null order_id", body: `{"order_id":null}`, wantErr: "order_id is required"},
		{name: "boolean order_id", body: `{"order_id":true}`, wantErr: "invalid order_id"},
		{name: "object order_id", body: `{"order_id":{"id":1}}`, wantErr: "invalid order_id"},
		{name: "m_id wrong type", body: `{"order_id":"A","m_id":123}`, wantErr: "invalid m_id"},
		{name: "product_id wrong type", body: `{"order_id":"A","product_id":{"id":1}}`, wantErr: "invalid product_id"},
		{name: "goods_sku wrong type", body: `{"order_id":"A","goods_sku":true}`, wantErr: "invalid goods_sku"},
		{name: "num string", body: `{"order_id":"A","num":"2"}`, wantErr: "invalid num"},
		{name: "num decimal", body: `{"order_id":"A","num":1.5}`, wantErr: "invalid num"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseOrderSyncPayload([]byte(tt.body))
			if err == nil {
				t.Fatalf("ParseOrderSyncPayload() error = nil, want error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("ParseOrderSyncPayload() error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}
