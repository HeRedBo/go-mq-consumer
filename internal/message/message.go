// Package message 定义消费端统一使用的消息结构。
package message

import "time"

// Message 是内部消息模型（契约 V1），不含业务序号字段。
type Message struct {
	// MessageID 是消息唯一标识，用于幂等和日志追踪。
	MessageID string
	// BusinessID 是分区路由键，同一 BusinessID 的消息必须串行处理。
	BusinessID string
	// EventType 是业务事件类型。
	EventType string
	// Payload 保存原始业务数据。
	Payload []byte
	// ReceivedAt 是消费端接收该消息的时间。
	ReceivedAt time.Time
}
