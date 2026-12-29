package partition

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/HeRedBo/go-mq-consumer/internal/handler"
)

// Acker 是执行器依赖的最小确认接口，由 ack.Manager 实现。
type Acker interface {
	Ack(tag uint64)
	Nack(tag uint64, requeue bool)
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

// Executor 串行执行单个分区内的任务。
type Executor struct {
	partition       *Partition
	handler         handler.Handler
	acker           Acker
	logger          *slog.Logger
	shutdownTimeout time.Duration
	state           *ShutdownState
}

// NewExecutor 创建分区执行器。
func NewExecutor(
	p *Partition,
	h handler.Handler,
	a Acker,
	logger *slog.Logger,
	shutdownTimeout time.Duration,
	state *ShutdownState,
) *Executor {
	return &Executor{
		partition:       p,
		handler:         h,
		acker:           a,
		logger:          logger,
		shutdownTimeout: shutdownTimeout,
		state:           state,
	}
}

// Run 串行处理分区任务，直到分区 channel 关闭、停机截止时间到达或 pipeline ctx 取消。
//
// 优雅停机期间继续处理 channel 中剩余任务直到统一截止时间；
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

	var (
		msgCtx context.Context
		cancel context.CancelFunc
	)
	if shuttingDown {
		msgCtx, cancel = context.WithDeadline(pipelineCtx, shutdownDeadline)
	} else {
		msgCtx, cancel = context.WithTimeout(pipelineCtx, e.shutdownTimeout)
	}

	err := e.handler.Handle(msgCtx, task.Message)
	cancel()
	duration := time.Since(startedAt)

	if pipelineCtx.Err() != nil {
		// 异常断线：在途 handler 已被取消，不 ACK 也不 NACK，由 RabbitMQ 关闭 channel 后重投。
		e.logger.Warn("handler interrupted by pipeline cancellation",
			"partition_id", e.partition.id,
			"delivery_tag", task.DeliveryTag,
			"message_id", task.Message.MessageID,
			"business_id", task.Message.BusinessID,
			"error", pipelineCtx.Err(),
		)
		return
	}

	if err != nil {
		e.partition.recordFailed(duration)
		e.logger.Error("message handling failed",
			"partition_id", e.partition.id,
			"delivery_tag", task.DeliveryTag,
			"message_id", task.Message.MessageID,
			"business_id", task.Message.BusinessID,
			"error", err,
		)
		// Phase 2 用户确认口径：正常期失败 Nack(requeue=false) 且不暂停分区；
		// 停机 drain 期失败 Nack(requeue=true) 避免停机窗口丢消息。
		// Phase 3 再通过重试与 DLQ 补齐失败消息的顺序语义。
		e.acker.Nack(task.DeliveryTag, shuttingDown)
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
	)
}
