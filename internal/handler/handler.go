// Package handler 定义消息业务处理接口与 Phase 1 的占位实现。
package handler

import (
	"context"
	"log/slog"

	"github.com/HeRedBo/go-mq-consumer/internal/message"
	"github.com/gookit/goutil/dump"
)

// Handler 是业务处理入口，操作成功后返回 nil，失败返回 error。
// Handler 不负责 RabbitMQ ACK；ACK 由消费层在成功返回后执行。
type Handler interface {
	Handle(ctx context.Context, msg message.Message) error
}

// LogHandler 是 Phase 1 的占位 Handler，仅记录结构化日志，不做业务或数据库操作。
type LogHandler struct {
	logger *slog.Logger
}

// NewLogHandler 创建 LogHandler。
func NewLogHandler(logger *slog.Logger) *LogHandler {
	return &LogHandler{logger: logger}
}

// Handle 输出一条 "message handled" 日志并返回 nil。
func (h *LogHandler) Handle(_ context.Context, msg message.Message) error {
	dump.P(string(msg.Payload))
	h.logger.Info("message handled",
		"business_id", msg.BusinessID,
		"message_id", msg.MessageID,
		"event_type", msg.EventType,
		"payload_bytes", len(msg.Payload),
	)
	return nil
}
