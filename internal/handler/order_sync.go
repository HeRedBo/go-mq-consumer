package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/HeRedBo/go-mq-consumer/internal/message"
	"github.com/HeRedBo/go-mq-consumer/internal/repository"
)

// OrderSyncHandler 是 Phase 3 的示例业务 Handler：将订单同步消息幂等写入 MySQL。
// 每条消息一个事务：先插 consumer_inbox，重复消息跳过业务更新并视为成功，
// 否则更新/插入 orders 演示表。
type OrderSyncHandler struct {
	db     *gorm.DB
	repo   *repository.OrderRepository
	logger *slog.Logger
}

// NewOrderSyncHandler 创建订单同步 Handler。
func NewOrderSyncHandler(db *gorm.DB, repo *repository.OrderRepository, logger *slog.Logger) *OrderSyncHandler {
	return &OrderSyncHandler{db: db, repo: repo, logger: logger}
}

// Handle 解析订单 payload 并在单个事务中完成幂等落库。
func (h *OrderSyncHandler) Handle(ctx context.Context, msg message.Message) error {
	if h.db == nil || h.repo == nil || h.logger == nil {
		return errors.New("order sync handler: dependencies are required")
	}

	payload, err := ParseOrderSyncPayload(msg.Payload)
	if err != nil {
		return err
	}

	businessID := msg.BusinessID
	if strings.TrimSpace(businessID) == "" {
		businessID = payload.OrderID
	}
	messageID := msg.MessageID
	if messageID == "" {
		messageID = message.DeriveMessageID(businessID, msg.Payload)
	}

	return h.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := time.Now()
		inserted, err := h.repo.InsertInbox(tx, messageID, businessID, now)
		if err != nil {
			return err
		}
		if !inserted {
			h.logger.Info("duplicate message skipped",
				"message_id", messageID,
				"business_id", businessID,
			)
			return nil
		}
		return h.repo.ApplyOrderSync(tx, payload, now)
	})
}

// ParseOrderSyncPayload 解析订单同步消息的业务字段。
// order_id 必填且允许字符串或数字；m_id/product_id/goods_sku/num 缺失时宽容按零值，
// 出现类型不符时返回错误。未知字段忽略。
func ParseOrderSyncPayload(payload []byte) (repository.OrderSyncPayload, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return repository.OrderSyncPayload{}, errors.New("invalid payload: empty body")
	}
	if trimmed[0] != '{' {
		return repository.OrderSyncPayload{}, errors.New("invalid payload: expected object")
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return repository.OrderSyncPayload{}, fmt.Errorf("invalid payload json: %w", err)
	}

	orderRaw, ok := fields["order_id"]
	if !ok {
		return repository.OrderSyncPayload{}, errors.New("order_id is required")
	}
	orderID, err := parsePayloadOrderID(orderRaw)
	if err != nil {
		return repository.OrderSyncPayload{}, err
	}

	mID, err := parsePayloadString(fields, "m_id")
	if err != nil {
		return repository.OrderSyncPayload{}, err
	}
	productID, err := parsePayloadString(fields, "product_id")
	if err != nil {
		return repository.OrderSyncPayload{}, err
	}
	goodsSKU, err := parsePayloadString(fields, "goods_sku")
	if err != nil {
		return repository.OrderSyncPayload{}, err
	}
	num, err := parsePayloadInt(fields, "num")
	if err != nil {
		return repository.OrderSyncPayload{}, err
	}

	return repository.OrderSyncPayload{
		OrderID:   orderID,
		MID:       mID,
		ProductID: productID,
		GoodsSKU:  goodsSKU,
		Num:       num,
	}, nil
}

func parsePayloadOrderID(raw json.RawMessage) (string, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return "", errors.New("order_id is required")
	}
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

func parsePayloadString(fields map[string]json.RawMessage, key string) (string, error) {
	raw, ok := fields[key]
	if !ok {
		return "", nil
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return "", nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("invalid %s: must be string", key)
	}
	return value, nil
}

func parsePayloadInt(fields map[string]json.RawMessage, key string) (int, error) {
	raw, ok := fields[key]
	if !ok {
		return 0, nil
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return 0, nil
	}
	var value int
	if err := json.Unmarshal(raw, &value); err != nil {
		return 0, fmt.Errorf("invalid %s: must be integer", key)
	}
	return value, nil
}
