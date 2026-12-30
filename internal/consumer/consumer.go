// Package consumer 实现按 business_id 分区的并发消费。
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/HeRedBo/go-mq-consumer/internal/ack"
	"github.com/HeRedBo/go-mq-consumer/internal/handler"
	"github.com/HeRedBo/go-mq-consumer/internal/message"
	"github.com/HeRedBo/go-mq-consumer/internal/partition"
	"github.com/HeRedBo/go-mq-consumer/internal/rabbitmq"
	"github.com/HeRedBo/go-mq-consumer/internal/retry"
)

const (
	consumerTag     = "go-mq-consumer"
	maxBodyLogBytes = 256
)

// Options 是创建 Consumer 所需的依赖与参数。
type Options struct {
	Channel         *amqp.Channel
	Connection      *amqp.Connection
	Queue           string
	PartitionCount  int
	Prefetch        int
	MessageTimeout  time.Duration
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
	Handler         handler.Handler
}

// PartitionStat 是单个分区对外暴露的统计快照。
type PartitionStat struct {
	ID                     int
	Length                 int
	Processed              uint64
	Failed                 uint64
	LastProcessingDuration time.Duration
}

// Consumer 负责接收 Delivery、解析、路由到分区 channel，并管理分区执行器与 ACK 写协程的生命周期。
type Consumer struct {
	channel         *amqp.Channel
	connection      *amqp.Connection
	queue           string
	prefetch        int
	messageTimeout  time.Duration
	shutdownTimeout time.Duration
	logger          *slog.Logger
	handler         handler.Handler
	router          *partition.HashRouter
	partitions      []*partition.Partition
}

// New 创建消费者。Channel 与 Connection 由调用方负责关闭，Consumer 自身不关闭它们。
func New(opts Options) (*Consumer, error) {
	if opts.Channel == nil {
		return nil, errors.New("consumer: channel is required")
	}
	if opts.Connection == nil {
		return nil, errors.New("consumer: connection is required")
	}
	if strings.TrimSpace(opts.Queue) == "" {
		return nil, errors.New("consumer: queue is required")
	}
	if opts.PartitionCount < 1 {
		return nil, errors.New("consumer: partition count must be at least 1")
	}
	if opts.Prefetch < 1 {
		return nil, errors.New("consumer: prefetch must be at least 1")
	}
	if opts.MessageTimeout <= 0 {
		return nil, errors.New("consumer: message timeout must be greater than 0")
	}
	if opts.ShutdownTimeout <= 0 {
		return nil, errors.New("consumer: shutdown timeout must be greater than 0")
	}
	if opts.Logger == nil {
		return nil, errors.New("consumer: logger is required")
	}
	if opts.Handler == nil {
		return nil, errors.New("consumer: handler is required")
	}

	router, err := partition.NewHashRouter(opts.PartitionCount)
	if err != nil {
		return nil, fmt.Errorf("create partition router: %w", err)
	}

	partitions := make([]*partition.Partition, opts.PartitionCount)
	for i := range partitions {
		partitions[i] = partition.New(i, opts.Prefetch)
	}

	return &Consumer{
		channel:         opts.Channel,
		connection:      opts.Connection,
		queue:           opts.Queue,
		prefetch:        opts.Prefetch,
		messageTimeout:  opts.MessageTimeout,
		shutdownTimeout: opts.ShutdownTimeout,
		logger:          opts.Logger,
		handler:         opts.Handler,
		router:          router,
		partitions:      partitions,
	}, nil
}

// Stats 返回所有分区的统计快照，可在 Run 运行期间并发调用。
func (c *Consumer) Stats() []PartitionStat {
	stats := make([]PartitionStat, len(c.partitions))
	for i, p := range c.partitions {
		s := p.Stats()
		stats[i] = PartitionStat{
			ID:                     s.ID,
			Length:                 s.Length,
			Processed:              s.Processed,
			Failed:                 s.Failed,
			LastProcessingDuration: s.LastProcessingDuration,
		}
	}
	return stats
}

// Run 启动接收循环、分区执行器与 ACK 写协程并阻塞，
// 直到收到退出信号并完成在途消息处理，或连接/channel 异常关闭。
//
// 正常退出（ctx 取消后在统一 shutdownDeadline 内完成剩余已投递消息）返回 nil；
// 非退出场景下的断线或 deliveries 非预期关闭返回非 nil error。
func (c *Consumer) Run(ctx context.Context) error {
	chClose := c.channel.NotifyClose(make(chan *amqp.Error, 1))
	connClose := c.connection.NotifyClose(make(chan *amqp.Error, 1))

	if err := c.channel.Qos(c.prefetch, 0, false); err != nil {
		return fmt.Errorf("set qos on queue %q: %w", c.queue, err)
	}

	// consumerTag 使用固定非空常量，优雅停机时可直接 ch.Cancel(consumerTag, false)。
	deliveries, err := c.channel.Consume(c.queue, consumerTag, false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("consume queue %q: %w", c.queue, err)
	}

	// DLQ 发布使用独立于消费 Channel 的发布 Channel（AMQP Channel 非并发安全）。
	publishCh, err := c.connection.Channel()
	if err != nil {
		return fmt.Errorf("open dlq publish channel for queue %q: %w", c.queue, err)
	}
	dlqPublisher := retry.NewPublisher(publishCh, rabbitmq.DLQName(c.queue))

	// pipelineCtx 仅在异常断线时取消，用于立刻中断在途 handler；
	// 优雅停机不会取消它，而是由统一 shutdownDeadline 控制剩余处理时间。
	pipelineCtx, cancelPipeline := context.WithCancel(context.Background())
	defer cancelPipeline()

	ackManager := ack.NewManager(c.channel, c.prefetch, c.logger)
	shutdownState := &partition.ShutdownState{}

	var executorWG sync.WaitGroup
	executorWG.Add(len(c.partitions))
	for _, p := range c.partitions {
		executor := partition.NewExecutor(partition.ExecutorOptions{
			Partition:      p,
			Handler:        c.handler,
			Acker:          ackManager,
			DLQ:            dlqPublisher,
			Logger:         c.logger,
			MessageTimeout: c.messageTimeout,
			State:          shutdownState,
			Classify:       retry.Classify,
			RetryPolicy:    retry.DefaultPolicy(),
			DLQName:        rabbitmq.DLQName(c.queue),
		})
		go func(ex *partition.Executor) {
			defer executorWG.Done()
			ex.Run(pipelineCtx)
		}(executor)
	}

	var (
		shuttingDown     bool
		shutdownDeadline time.Time
		shutdownTimer    *time.Timer
		deadlineC        <-chan time.Time
		ctxDone          = ctx.Done()
	)
	defer func() {
		if shutdownTimer != nil {
			shutdownTimer.Stop()
		}
	}()

	beginShutdown := func() {
		if shuttingDown {
			return
		}
		shuttingDown = true
		ctxDone = nil
		shutdownDeadline = time.Now().Add(c.shutdownTimeout)
		shutdownState.BeginShutdown(shutdownDeadline)

		c.logger.Info("shutdown signal received, stopping consumer", "queue", c.queue)
		if err := c.channel.Cancel(consumerTag, false); err != nil {
			c.logger.Error("failed to cancel consumer",
				"queue", c.queue,
				"consumer_tag", consumerTag,
				"error", err,
			)
		}

		shutdownTimer = time.NewTimer(time.Until(shutdownDeadline))
		deadlineC = shutdownTimer.C
	}

	var runErr error
	graceful := false

receiveLoop:
	for {
		// 优先响应退出信号，避免持续有消息时一直选中 deliveries。
		if !shuttingDown {
			select {
			case <-ctxDone:
				beginShutdown()
			default:
			}
		}

		if shuttingDown && !time.Now().Before(shutdownDeadline) {
			c.logger.Warn("shutdown timeout, unacked messages will be requeued", "queue", c.queue)
			graceful = true
			break receiveLoop
		}

		select {
		case <-ctxDone:
			beginShutdown()
		case <-deadlineC:
			c.logger.Warn("shutdown timeout, unacked messages will be requeued", "queue", c.queue)
			graceful = true
			break receiveLoop
		case d, ok := <-deliveries:
			if !ok {
				if shuttingDown {
					graceful = true
					break receiveLoop
				}
				runErr = c.unexpectedClose(chClose, connClose)
				break receiveLoop
			}
			if shuttingDown && !time.Now().Before(shutdownDeadline) {
				c.logger.Warn("shutdown timeout, unacked messages will be requeued", "queue", c.queue)
				graceful = true
				break receiveLoop
			}
			if err := c.dispatch(d, ackManager, dlqPublisher, shuttingDown, pipelineCtx); err != nil {
				c.logger.Error("failed to dispatch message", "delivery_tag", d.DeliveryTag, "error", err)
				runErr = err
				break receiveLoop
			}
		case closeErr, ok := <-chClose:
			runErr = c.handleCloseEvent("channel", closeErr, ok)
			break receiveLoop
		case closeErr, ok := <-connClose:
			runErr = c.handleCloseEvent("connection", closeErr, ok)
			break receiveLoop
		}
	}

	if graceful {
		c.closePartitions()
		executorWG.Wait()

		dlqPublisher.Stop()

		stopCtx, stopCancel := context.WithDeadline(context.Background(), shutdownDeadline)
		if err := ackManager.Stop(stopCtx); err != nil {
			c.logger.Warn("ack manager did not stop before shutdown deadline", "error", err)
		}
		stopCancel()

		closePublishChannel(publishCh, c.logger)
		c.logShutdownStats()
		return nil
	}

	if runErr == nil {
		runErr = errors.New("consumer stopped unexpectedly")
	}

	// 异常断线：先取消在途 handler，再关闭分区 channel 让执行器丢弃缓冲中未处理的任务。
	cancelPipeline()
	c.closePartitions()
	executorWG.Wait()

	dlqPublisher.Stop()

	stopCtx, stopCancel := context.WithTimeout(context.Background(), c.shutdownTimeout)
	if err := ackManager.Stop(stopCtx); err != nil {
		c.logger.Warn("ack manager stop failed", "error", err)
	}
	stopCancel()

	closePublishChannel(publishCh, c.logger)

	return runErr
}

// dispatch 解析单条 Delivery 并写入对应分区；解析或路由失败时按失败策略写 DLQ 后 ACK，
// DLQ 写入失败则 Nack(requeue=true)，停机 drain 期不写 DLQ 直接 Nack(requeue=true)。
func (c *Consumer) dispatch(
	d amqp.Delivery,
	ackManager *ack.Manager,
	dlqPublisher *retry.Publisher,
	shuttingDown bool,
	pipelineCtx context.Context,
) error {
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
		c.rejectDelivery(d, ackManager, dlqPublisher, shuttingDown, pipelineCtx, "", d.MessageId, err)
		return nil
	}

	msg.MessageID = d.MessageId
	if msg.MessageID == "" {
		msg.MessageID = message.DeriveMessageID(msg.BusinessID, msg.Payload)
	}
	msg.ReceivedAt = receivedAt

	partitionID, err := c.router.Route(msg)
	if err != nil {
		c.logger.Error("failed to route message",
			"delivery_tag", d.DeliveryTag,
			"message_id", msg.MessageID,
			"business_id", msg.BusinessID,
			"error", err,
		)
		c.rejectDelivery(d, ackManager, dlqPublisher, shuttingDown, pipelineCtx, msg.MessageID, msg.BusinessID, err)
		return nil
	}

	task := partition.Task{
		DeliveryTag: d.DeliveryTag,
		Message:     msg,
		Redelivered: d.Redelivered,
	}
	if err := c.partitions[partitionID].Submit(pipelineCtx, task); err != nil {
		return fmt.Errorf("submit message to partition %d: %w", partitionID, err)
	}
	return nil
}

// rejectDelivery 处理解析/路由阶段的失败消息：
// 正常期先把原始 body 写入 DLQ，成功后 ACK 原消息；DLQ 失败则 Nack(requeue=true) 不丢消息。
// 停机 drain 期不写 DLQ，直接 Nack(requeue=true)；pipeline 取消（断线）不 ACK 不 NACK。
func (c *Consumer) rejectDelivery(
	d amqp.Delivery,
	ackManager *ack.Manager,
	dlqPublisher *retry.Publisher,
	shuttingDown bool,
	pipelineCtx context.Context,
	messageID, businessID string,
	cause error,
) {
	dlqName := rabbitmq.DLQName(c.queue)

	if shuttingDown {
		ackManager.Nack(d.DeliveryTag, true)
		return
	}
	if pipelineCtx.Err() != nil {
		c.logger.Warn("message rejected after pipeline cancellation, skipping ack/nack",
			"delivery_tag", d.DeliveryTag,
			"message_id", messageID,
			"business_id", businessID,
			"error", cause,
		)
		return
	}

	dlqCtx, cancel := context.WithTimeout(pipelineCtx, c.messageTimeout)
	publishErr := dlqPublisher.Publish(dlqCtx, retry.DLQMessage{
		MessageID:  messageID,
		BusinessID: businessID,
		Payload:    d.Body,
		Error:      cause.Error(),
		ErrorClass: retry.ErrorClassPermanent,
		Attempts:   1,
		FailedAt:   time.Now(),
	})
	cancel()

	if pipelineCtx.Err() != nil {
		c.logger.Warn("dlq publish interrupted by pipeline cancellation, skipping ack/nack",
			"delivery_tag", d.DeliveryTag,
			"message_id", messageID,
			"business_id", businessID,
		)
		return
	}

	if publishErr != nil {
		c.logger.Error("failed to publish message to dlq",
			"delivery_tag", d.DeliveryTag,
			"message_id", messageID,
			"business_id", businessID,
			"dlq", dlqName,
			"error", publishErr,
			"original_error", cause,
		)
		ackManager.Nack(d.DeliveryTag, true)
		return
	}

	ackManager.Ack(d.DeliveryTag)
	c.logger.Error("message failed and sent to dlq",
		"delivery_tag", d.DeliveryTag,
		"message_id", messageID,
		"business_id", businessID,
		"attempts", 1,
		"error_class", retry.ErrorClassPermanent.String(),
		"dlq", dlqName,
		"error", cause,
	)
}

func closePublishChannel(ch *amqp.Channel, logger *slog.Logger) {
	if err := ch.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		logger.Warn("failed to close dlq publish channel", "error", err)
	}
}

func (c *Consumer) closePartitions() {
	for _, p := range c.partitions {
		p.Close()
	}
}

func (c *Consumer) logShutdownStats() {
	for _, s := range c.Stats() {
		if s.Length == 0 && s.Processed == 0 && s.Failed == 0 {
			continue
		}
		c.logger.Info("partition shutdown stats",
			"partition_id", s.ID,
			"channel_length", s.Length,
			"processed", s.Processed,
			"failed", s.Failed,
			"last_processing_duration_ms", s.LastProcessingDuration.Milliseconds(),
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
