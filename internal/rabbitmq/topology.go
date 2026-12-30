package rabbitmq

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

const dlqSuffix = ".dlq"

// DLQName 由主队列名推导死信队列名，固定为主队列名加 ".dlq"。
func DLQName(queue string) string {
	return queue + dlqSuffix
}

// DeclareQueue 幂等声明 durable、非独占、非自动删除的队列。
// 队列已存在且参数一致时，RabbitMQ 会直接返回成功。
func DeclareQueue(ch *amqp.Channel, queue string) error {
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %q: %w", queue, err)
	}
	return nil
}

// DeclareQueues 同时声明主队列与对应的 DLQ（均为 durable、非独占、非自动删除）。
func DeclareQueues(ch *amqp.Channel, queue string) error {
	if err := DeclareQueue(ch, queue); err != nil {
		return err
	}
	if err := DeclareQueue(ch, DLQName(queue)); err != nil {
		return err
	}
	return nil
}
