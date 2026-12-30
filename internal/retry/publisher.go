package retry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// publisherQueueSize 是有界 DLQ 发布请求通道的容量。
	publisherQueueSize = 64

	headerBusinessID = "x-business-id"
	headerError      = "x-error"
	headerErrorClass = "x-error-class"
	headerAttempts   = "x-attempts"
	headerFailedAt   = "x-failed-at"
)

// PublishChannel 是 DLQ 发布器依赖的最小 AMQP Channel 接口（便于单测注入）。
type PublishChannel interface {
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
}

// DLQMessage 是写入 DLQ 的失败消息描述。
type DLQMessage struct {
	// MessageID 对应 AMQP message_id 属性（幂等键）。
	MessageID string
	// BusinessID 对应原消息业务分区键；解析失败时为空。
	BusinessID string
	// Payload 是原始消息体。
	Payload []byte
	// Error 是失败原因摘要。
	Error string
	// ErrorClass 是错误分类（transient/permanent，解析失败等归为 permanent）。
	ErrorClass ErrorClass
	// Attempts 是本条消息已尝试处理的次数。
	Attempts int
	// FailedAt 是判定终态失败的时间。
	FailedAt time.Time
}

// Publisher 使用独立于消费 Channel 的发布 Channel，在单个写协程中串行发布 DLQ 消息。
// AMQP Channel 非并发安全，因此所有 PublishWithContext 调用都在同一协程内完成。
type Publisher struct {
	channel    PublishChannel
	routingKey string
	requests   chan publishRequest

	stopMu   sync.RWMutex
	stopped  bool
	stopOnce sync.Once
	done     chan struct{}
}

type publishRequest struct {
	ctx  context.Context
	msg  DLQMessage
	done chan error
}

// NewPublisher 创建 DLQ 发布器并启动单个写协程。
// dlqQueue 是目标 DLQ 名，经默认交换机 direct 投递。
func NewPublisher(ch PublishChannel, dlqQueue string) *Publisher {
	p := &Publisher{
		channel:    ch,
		routingKey: dlqQueue,
		requests:   make(chan publishRequest, publisherQueueSize),
		done:       make(chan struct{}),
	}
	go p.run()
	return p
}

// Publish 同步等待 DLQ 发布结果；AMQP Channel 由内部单写协程串行访问。
func (p *Publisher) Publish(ctx context.Context, msg DLQMessage) error {
	req := publishRequest{
		ctx:  ctx,
		msg:  msg,
		done: make(chan error, 1),
	}

	p.stopMu.RLock()
	if p.stopped {
		p.stopMu.RUnlock()
		return errors.New("retry: dlq publisher stopped")
	}
	select {
	case p.requests <- req:
		p.stopMu.RUnlock()
	case <-ctx.Done():
		p.stopMu.RUnlock()
		return fmt.Errorf("enqueue dlq publish: %w", ctx.Err())
	}

	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		// done 有缓冲 1，写协程不会被阻塞；结果被丢弃但调用方已超时。
		return fmt.Errorf("wait dlq publish: %w", ctx.Err())
	}
}

// Stop 停止接收新请求，排空已入队的发布请求后等待写协程退出。可重复调用。
func (p *Publisher) Stop() {
	p.stopOnce.Do(func() {
		p.stopMu.Lock()
		p.stopped = true
		close(p.requests)
		p.stopMu.Unlock()
		<-p.done
	})
}

func (p *Publisher) run() {
	defer close(p.done)
	for req := range p.requests {
		err := p.publishOne(req.ctx, req.msg)
		req.done <- err
	}
}

func (p *Publisher) publishOne(ctx context.Context, msg DLQMessage) error {
	failedAt := msg.FailedAt
	if failedAt.IsZero() {
		failedAt = time.Now()
	}

	publishing := amqp.Publishing{
		MessageId:    msg.MessageID,
		DeliveryMode: amqp.Persistent,
		Body:         msg.Payload,
		Headers: amqp.Table{
			headerBusinessID: msg.BusinessID,
			headerError:      msg.Error,
			headerErrorClass: string(msg.ErrorClass),
			headerAttempts:   int32(msg.Attempts),
			headerFailedAt:   failedAt.UTC().Format(time.RFC3339Nano),
		},
	}

	// 经默认交换机 direct 投递到 DLQ 队列（routing key = 队列名）。
	if err := p.channel.PublishWithContext(ctx, "", p.routingKey, false, false, publishing); err != nil {
		return fmt.Errorf("publish dlq %q: %w", p.routingKey, err)
	}
	return nil
}
