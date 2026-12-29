// Package consumer 实现 Phase 1 的单 goroutine 同步串行消费。
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/HeRedBo/go-mq-consumer/internal/handler"
	"github.com/HeRedBo/go-mq-consumer/internal/message"
)

const maxBodyLogBytes = 256

// Consumer 单 goroutine 串行读取 Delivery、解析、调用 Handler 并手动 ACK。
type Consumer struct {
	channel         *amqp.Channel
	connection      *amqp.Connection
	queue           string
	prefetch        int
	shutdownTimeout time.Duration
	logger          *slog.Logger
	handler         handler.Handler
}

// New 创建消费者。channel 与 connection 由调用方负责关闭，Consumer 自身不关闭它们。
func New(
	ch *amqp.Channel,
	conn *amqp.Connection,
	queue string,
	prefetch int,
	shutdownTimeout time.Duration,
	logger *slog.Logger,
	h handler.Handler,
) *Consumer {
	return &Consumer{
		channel:         ch,
		connection:      conn,
		queue:           queue,
		prefetch:        prefetch,
		shutdownTimeout: shutdownTimeout,
		logger:          logger,
		handler:         h,
	}
}

// Run 启动消费循环并阻塞，直到收到退出信号并完成在途消息处理，或连接/channel 异常关闭。
//
// 正常退出（ctx 取消后在截止时间内处理完已投递消息）返回 nil；
// 非退出场景下的断线或 deliveries 关闭返回非 nil error。
func (c *Consumer) Run(ctx context.Context) error {
	chClose := c.channel.NotifyClose(make(chan *amqp.Error, 1))
	connClose := c.connection.NotifyClose(make(chan *amqp.Error, 1))

	if err := c.channel.Qos(c.prefetch, 0, false); err != nil {
		return fmt.Errorf("set qos on queue %q: %w", c.queue, err)
	}

	// consumerTag 传空串，由 amqp091-go 生成唯一 tag；实际 tag 从 Delivery.ConsumerTag 获取。
	deliveries, err := c.channel.Consume(c.queue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume queue %q: %w", c.queue, err)
	}

	var (
		consumerTag      string
		shuttingDown     bool
		shutdownTimer    *time.Timer
		deadline         <-chan time.Time
		shutdownDeadline time.Time
	)
	defer func() {
		if shutdownTimer != nil {
			shutdownTimer.Stop()
		}
	}()

	ctxDone := ctx.Done()
	beginShutdown := func() {
		shuttingDown = true
		ctxDone = nil
		c.logger.Info("shutdown signal received, stopping consumer", "queue", c.queue)
		if consumerTag != "" {
			if err := c.channel.Cancel(consumerTag, false); err != nil {
				c.logger.Error("failed to cancel consumer",
					"queue", c.queue,
					"consumer_tag", consumerTag,
					"error", err,
				)
			}
		}
		shutdownDeadline = time.Now().Add(c.shutdownTimeout)
		shutdownTimer = time.NewTimer(c.shutdownTimeout)
		deadline = shutdownTimer.C
	}

	for {
		// 优先响应退出信号，避免持续有消息时一直选中 deliveries。
		if !shuttingDown {
			select {
			case <-ctxDone:
				beginShutdown()
			default:
			}
		}

		if shuttingDown && consumerTag == "" {
			// 尚未收到任何 Delivery，库生成的 consumerTag 未知，无法显式 Cancel。
			// 直接返回后由调用方关闭连接，任何未 ACK 消息会被 RabbitMQ 重新投递。
			return nil
		}

		select {
		case <-ctxDone:
			beginShutdown()
		case <-deadline:
			c.logger.Warn("shutdown timeout, unacked messages will be requeued", "queue", c.queue)
			return nil
		case d, ok := <-deliveries:
			if !ok {
				if shuttingDown {
					return nil
				}
				return c.unexpectedClose(chClose, connClose)
			}
			if consumerTag == "" {
				consumerTag = d.ConsumerTag
			}
			if shuttingDown && time.Now().After(shutdownDeadline) {
				c.logger.Warn("shutdown timeout, unacked messages will be requeued", "queue", c.queue)
				return nil
			}
			c.handleDelivery(ctx, d, shuttingDown, shutdownDeadline)
		case closeErr, ok := <-chClose:
			return c.handleCloseEvent("channel", closeErr, ok)
		case closeErr, ok := <-connClose:
			return c.handleCloseEvent("connection", closeErr, ok)
		}
	}
}

func (c *Consumer) handleDelivery(runCtx context.Context, d amqp.Delivery, shuttingDown bool, shutdownDeadline time.Time) {
	receivedAt := time.Now()

	msg, err := message.Decode(d.Body)
	if err != nil {
		c.logger.Error("failed to decode message",
			"delivery_tag", d.DeliveryTag,
			"message_id", d.MessageId,
			"redelivered", d.Redelivered,
			"error", err,
			"body", bodyPreview(d.Body),
		)
		c.nack(d, shuttingDown || runCtx.Err() != nil)
		return
	}

	msg.MessageID = d.MessageId
	msg.ReceivedAt = receivedAt

	var (
		msgCtx context.Context
		cancel context.CancelFunc
	)
	if shuttingDown {
		msgCtx, cancel = context.WithDeadline(context.WithoutCancel(runCtx), shutdownDeadline)
	} else {
		msgCtx, cancel = context.WithTimeout(context.WithoutCancel(runCtx), c.shutdownTimeout)
	}
	defer cancel()

	if err := c.handler.Handle(msgCtx, msg); err != nil {
		c.logger.Error("message handling failed",
			"delivery_tag", d.DeliveryTag,
			"message_id", msg.MessageID,
			"business_id", msg.BusinessID,
			"error", err,
		)
		c.nack(d, shuttingDown || runCtx.Err() != nil)
		return
	}

	if err := d.Ack(false); err != nil {
		c.logger.Error("failed to ack message",
			"delivery_tag", d.DeliveryTag,
			"message_id", msg.MessageID,
			"business_id", msg.BusinessID,
			"error", err,
		)
	}

	c.logger.Info("message processed",
		"delivery_tag", d.DeliveryTag,
		"message_id", msg.MessageID,
		"business_id", msg.BusinessID,
		"duration_ms", time.Since(receivedAt).Milliseconds(),
	)
}

func (c *Consumer) nack(d amqp.Delivery, requeue bool) {
	if err := d.Nack(false, requeue); err != nil {
		c.logger.Error("failed to nack message",
			"delivery_tag", d.DeliveryTag,
			"requeue", requeue,
			"error", err,
		)
	}
}

func (c *Consumer) handleCloseEvent(source string, closeErr *amqp.Error, ok bool) error {
	reason := "unknown reason"
	if ok && closeErr != nil {
		reason = closeErr.Error()
	}
	c.logger.Error("rabbitmq connection lost", "source", source, "reason", reason)
	return fmt.Errorf("rabbitmq %s closed unexpectedly: %s", source, reason)
}

func (c *Consumer) unexpectedClose(chClose, connClose <-chan *amqp.Error) error {
	select {
	case closeErr, ok := <-chClose:
		return c.handleCloseEvent("channel", closeErr, ok)
	default:
	}
	select {
	case closeErr, ok := <-connClose:
		return c.handleCloseEvent("connection", closeErr, ok)
	default:
	}
	err := errors.New("rabbitmq deliveries channel closed unexpectedly")
	c.logger.Error("rabbitmq deliveries channel closed unexpectedly", "queue", c.queue)
	return err
}

func bodyPreview(body []byte) string {
	if len(body) > maxBodyLogBytes {
		body = body[:maxBodyLogBytes]
	}
	return fmt.Sprintf("%q", body)
}
