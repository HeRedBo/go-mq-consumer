package message

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Decode 将 RabbitMQ 消息体解析为内部 Message。
//
// 当前契约（草案）要求顶层 JSON 对象中的 order_id 必填且非空，
// 允许字符串或数字，数字按原始字面量转为字符串作为 BusinessID。
// 其余字段暂不强制校验，未知字段容忍。MessageID 与 EventType 由调用方决定，这里留空。
func Decode(body []byte) (Message, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return Message{}, errors.New("invalid json: empty body")
	}
	if trimmed[0] != '{' {
		return Message{}, errors.New("invalid json: expected object")
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return Message{}, fmt.Errorf("invalid json: %w", err)
	}

	orderRaw, ok := fields["order_id"]
	if !ok {
		return Message{}, errors.New("order_id is required")
	}
	orderRaw = bytes.TrimSpace(orderRaw)
	if len(orderRaw) == 0 || bytes.Equal(orderRaw, []byte("null")) {
		return Message{}, errors.New("order_id is required")
	}

	businessID, err := decodeOrderID(orderRaw)
	if err != nil {
		return Message{}, err
	}

	payload := make([]byte, len(body))
	copy(payload, body)

	return Message{
		BusinessID: businessID,
		Payload:    payload,
	}, nil
}

func decodeOrderID(raw []byte) (string, error) {
	switch raw[0] {
	case '"':
		var id string
		if err := json.Unmarshal(raw, &id); err != nil {
			return "", fmt.Errorf("invalid order_id: %w", err)
		}
		if strings.TrimSpace(id) == "" {
			return "", errors.New("order_id is required")
		}
		return id, nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		var number json.Number
		if err := json.Unmarshal(raw, &number); err != nil {
			return "", fmt.Errorf("invalid order_id: %w", err)
		}
		return number.String(), nil
	default:
		return "", errors.New("invalid order_id: must be string or number")
	}
}
