package partition

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/HeRedBo/go-mq-consumer/internal/handler"
	"github.com/HeRedBo/go-mq-consumer/internal/retry"
)

const defaultMessageTimeout = 5 * time.Second

// Acker 是执行器依赖的最小确认接口，由 ack.Manager 实现。
type Acker interface {
	Ack(tag uint64)
	Nack(tag uint64, requeue bool)
}

// DLQPublisher 是执行器依赖的最小 DLQ 发布接口，由 retry.Publisher 实现。
type DLQPublisher interface {
	Publish(ctx context.Context, msg retry.DLQMessage) error
}

type shutdownDeadline struct {
	at time.Time
}

// ShutdownState 保存优雅停机是否开始以及统一截止时间，
// 接收循环写入，分区执行器并发读取。
type ShutdownState struct {
	deadline atomic.Pointer[shutdownDeadline]
}

// BeginShutdown 标记进入优雅停机并记录统一截止时间。
func (s *ShutdownState) BeginShutdown(deadline time.Time) {
	s.deadline.Store(&shutdownDeadline{at: deadline})
}

// Snapshot 返回当前是否处于优雅停机以及截止时间。
func (s *ShutdownState) Snapshot() (bool, time.Time) {
	d := s.deadline.Load()
	if d == nil {
		return false, time.Time{}
	}
	return true, d.at
}

// ExecutorOptions 是创建分区执行器的依赖与参数。
type ExecutorOptions struct {
	Partition      *Partition
	Handler        handler.Handler
	Acker          Acker
	DLQ            DLQPublisher
	Logger         *slog.Logger
	MessageTimeout time.Duration
	State          *ShutdownState
	// Classify 用于失败错误分类，nil 时使用 retry.Classify。
	Classify func(err error) retry.ErrorClass
	// RetryPolicy 控制瞬态错误重试次数与退避，零值时使用 retry.DefaultPolicy()。
	RetryPolicy retry.Policy
	// DLQName 仅用于终态失败日志。
	DLQName string
}

// Executor 串行执行单个分区内的任务，负责重试、错误分类与 DLQ 编排。
type Executor struct {
	partition      *Partition
	handler        handler.Handler
	acker          Acker
	dlq            DLQPublisher
	logger         *slog.Logger
	messageTimeout time.Duration
	state          *ShutdownState
	classify       func(err error) retry.ErrorClass
	retryPolicy    retry.Policy
	dlqName        string
}

// NewExecutor 创建分区执行器。
func NewExecutor(opts ExecutorOptions) *Executor {
	classify := opts.Classify
	if classify == nil {
		classify = retry.Classify
	}
	policy := opts.RetryPolicy
	if policy.MaxRetries == 0 && policy.BaseDelay == 0 && policy.MaxDelay == 0 {
		policy = retry.DefaultPolicy()
	}
	messageTimeout := opts.MessageTimeout
	if messageTimeout <= 0 {
		messageTimeout = defaultMessageTimeout
	}
	state := opts.State
	if state == nil {
		state = &ShutdownState{}
	}
	return &Executor{
		partition:      opts.Partition,
		handler:        opts.Handler,
		acker:          opts.Acker,
		dlq:            opts.DLQ,
		logger:         opts.Logger,
		messageTimeout: messageTimeout,
		state:          state,
		classify:       classify,
		retryPolicy:    policy,
		dlqName:        opts.DLQName,
	}
}

// Run 串行处理分区任务，直到分区 channel 关闭、停机截止时间到达或 pipeline ctx 取消。
//
// 优雅停机期间继续处理 channel 中剩余任务直到统一截止时间（不重试、不写 DLQ）；
// pipeline ctx 取消（异常断线）时立即停止并丢弃剩余未处理任务，不发送 ACK/NACK。
func (e *Executor) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case task, ok := <-e.partition.tasks:
			if !ok {
				return
			}
			if ctx.Err() != nil {
				return
			}

			shuttingDown, deadline := e.state.Snapshot()
			if shuttingDown && !time.Now().Before(deadline) {
				e.logger.Warn("partition executor stopping after shutdown deadline",
					"partition_id", e.partition.id,
					"delivery_tag", task.DeliveryTag,
					"business_id", task.Message.BusinessID,
				)
				return
			}
			e.process(ctx, task, shuttingDown, deadline)
		}
	}
}

func (e *Executor) process(pipelineCtx context.Context, task Task, shuttingDown bool, shutdownDeadline time.Time) {
	startedAt := time.Now()
	if shuttingDown {
		e.processShutdown(pipelineCtx, task, shutdownDeadline, startedAt)
		return
	}
	e.processNormal(pipelineCtx, task, startedAt)
}

func (e *Executor) processShutdown(
	pipelineCtx context.Context,
	task Task,
	shutdownDeadline, startedAt time.Time,
) {
	msgCtx, cancel := context.WithDeadline(pipelineCtx, shutdownDeadline)
	err := e.handler.Handle(msgCtx, task.Message)
	cancel()
	duration := time.Since(startedAt)

	if pipelineCtx.Err() != nil {
		e.logInterrupted(task, duration, err)
		return
	}

	if err != nil {
		e.partition.recordFailed(duration)
		e.logger.Error("message handling failed",
			"partition_id", e.partition.id,
			"delivery_tag", task.DeliveryTag,
			"message_id", task.Message.MessageID,
			"business_id", task.Message.BusinessID,
			"attempts", 1,
			"duration_ms", duration.Milliseconds(),
			"error", err,
		)
		// 停机 drain 期不重试、不写 DLQ，失败一律 Nack(requeue=true) 避免停机窗口丢消息。
		e.acker.Nack(task.DeliveryTag, true)
		return
	}

	e.partition.recordProcessed(duration)
	e.acker.Ack(task.DeliveryTag)
	e.logger.Info("message processed",
		"partition_id", e.partition.id,
		"delivery_tag", task.DeliveryTag,
		"message_id", task.Message.MessageID,
		"business_id", task.Message.BusinessID,
		"duration_ms", duration.Milliseconds(),
		"attempts", 1,
	)
}

func (e *Executor) processNormal(pipelineCtx context.Context, task Task, startedAt time.Time) {
	msgCtx, cancel := context.WithTimeout(pipelineCtx, e.messageTimeout)
	defer cancel()

	maxAttempts := e.retryPolicy.MaxAttempts()
	var (
		attempts int
		lastErr  error
		class    = retry.ErrorClassPermanent
	)

	for {
		attempts++
		err := e.handler.Handle(msgCtx, task.Message)
		if err == nil {
			if pipelineCtx.Err() != nil {
				e.logInterrupted(task, time.Since(startedAt), nil)
				return
			}
			duration := time.Since(startedAt)
			e.partition.recordProcessed(duration)
			e.acker.Ack(task.DeliveryTag)
			e.logger.Info("message processed",
				"partition_id", e.partition.id,
				"delivery_tag", task.DeliveryTag,
				"message_id", task.Message.MessageID,
				"business_id", task.Message.BusinessID,
				"duration_ms", duration.Milliseconds(),
				"attempts", attempts,
			)
			return
		}

		if pipelineCtx.Err() != nil {
			e.logInterrupted(task, time.Since(startedAt), err)
			return
		}

		lastErr = err
		class = e.classify(err)
		if class == retry.ErrorClassTransient && attempts < maxAttempts && msgCtx.Err() == nil {
			delay := e.retryPolicy.Delay(attempts)
			e.logger.Warn("transient error, retrying message",
				"partition_id", e.partition.id,
				"delivery_tag", task.DeliveryTag,
				"message_id", task.Message.MessageID,
				"business_id", task.Message.BusinessID,
				"attempt", attempts,
				"max_attempts", maxAttempts,
				"backoff_ms", delay.Milliseconds(),
				"error_class", class.String(),
				"error", err,
			)
			// 退避等待阶段可被消息总 context 取消。Phase 3 不引入 DB Limiter，
			// 重试循环结构上不存在任何 DB 许可/限流调用，退避期间不持有 DB 许可。
			if waitErr := waitBackoff(msgCtx, delay); waitErr != nil {
				if pipelineCtx.Err() != nil {
					e.logInterrupted(task, time.Since(startedAt), pipelineCtx.Err())
					return
				}
				// 消息总超时（message_timeout）在退避期间到期，进入终态失败。
				lastErr = msgCtx.Err()
				if lastErr == nil {
					lastErr = waitErr
				}
				class = retry.ErrorClassPermanent
				break
			}
			continue
		}
		break
	}

	if pipelineCtx.Err() != nil {
		e.logInterrupted(task, time.Since(startedAt), lastErr)
		return
	}

	e.publishTerminalFailure(pipelineCtx, task, attempts, lastErr, class, startedAt)
}

func (e *Executor) publishTerminalFailure(
	pipelineCtx context.Context,
	task Task,
	attempts int,
	lastErr error,
	class retry.ErrorClass,
	startedAt time.Time,
) {
	// DLQ 发布使用独立于业务尝试总超时的有界 context（仍以 pipelineCtx 为父，断线可取消），
	// 避免 message_timeout 已耗尽时无法写入 DLQ。
	dlqCtx, cancel := context.WithTimeout(pipelineCtx, e.messageTimeout)
	publishErr := e.dlq.Publish(dlqCtx, retry.DLQMessage{
		MessageID:  task.Message.MessageID,
		BusinessID: task.Message.BusinessID,
		Payload:    task.Message.Payload,
		Error:      lastErr.Error(),
		ErrorClass: class,
		Attempts:   attempts,
		FailedAt:   time.Now(),
	})
	cancel()

	if pipelineCtx.Err() != nil {
		e.logInterrupted(task, time.Since(startedAt), pipelineCtx.Err())
		return
	}

	duration := time.Since(startedAt)
	e.partition.recordFailed(duration)

	if publishErr != nil {
		e.logger.Error("failed to publish message to dlq",
			"partition_id", e.partition.id,
			"delivery_tag", task.DeliveryTag,
			"message_id", task.Message.MessageID,
			"business_id", task.Message.BusinessID,
			"attempts", attempts,
			"error_class", class.String(),
			"dlq", e.dlqName,
			"duration_ms", duration.Milliseconds(),
			"error", publishErr,
			"original_error", lastErr,
		)
		// DLQ 写入失败：Nack(requeue=true) 不丢原消息，等待后续重新投递。
		e.acker.Nack(task.DeliveryTag, true)
		return
	}

	e.acker.Ack(task.DeliveryTag)
	e.logger.Error("message failed and sent to dlq",
		"partition_id", e.partition.id,
		"delivery_tag", task.DeliveryTag,
		"message_id", task.Message.MessageID,
		"business_id", task.Message.BusinessID,
		"attempts", attempts,
		"error_class", class.String(),
		"dlq", e.dlqName,
		"duration_ms", duration.Milliseconds(),
		"error", lastErr,
	)
}

func (e *Executor) logInterrupted(task Task, duration time.Duration, err error) {
	e.logger.Warn("handler interrupted by pipeline cancellation",
		"partition_id", e.partition.id,
		"delivery_tag", task.DeliveryTag,
		"message_id", task.Message.MessageID,
		"business_id", task.Message.BusinessID,
		"duration_ms", duration.Milliseconds(),
		"error", err,
	)
}

// waitBackoff 使用可取消的 timer 等待退避时间，ctx 结束立即返回。
func waitBackoff(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
