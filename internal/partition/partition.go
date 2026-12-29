package partition

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/HeRedBo/go-mq-consumer/internal/message"
)

// Task 是分区执行器处理的最小任务单元。
type Task struct {
	DeliveryTag uint64
	Message     message.Message
	Redelivered bool
}

// Stats 是单个分区的统计快照。
type Stats struct {
	ID                     int
	Length                 int
	Processed              uint64
	Failed                 uint64
	LastProcessingDuration time.Duration
}

// Partition 是容量固定的 FIFO 有界分区。
type Partition struct {
	id             int
	tasks          chan Task
	processed      atomic.Uint64
	failed         atomic.Uint64
	lastDurationNs atomic.Int64
}

// New 创建分区。channel 容量必须等于 prefetch，因此正常情况下分发路径不会被分区写满阻塞。
func New(id, capacity int) *Partition {
	if capacity < 1 {
		capacity = 1
	}
	return &Partition{
		id:    id,
		tasks: make(chan Task, capacity),
	}
}

// ID 返回分区编号。
func (p *Partition) ID() int {
	return p.id
}

// Capacity 返回分区 channel 容量。
func (p *Partition) Capacity() int {
	return cap(p.tasks)
}

// Submit 将任务写入分区 channel；写入使用 select 响应 ctx 取消。
func (p *Partition) Submit(ctx context.Context, task Task) error {
	select {
	case p.tasks <- task:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("submit task to partition %d: %w", p.id, ctx.Err())
	}
}

// Close 关闭分区 channel。接收循环是唯一发送方，也只能由它调用一次。
func (p *Partition) Close() {
	close(p.tasks)
}

// Stats 返回当前分区的统计快照，支持与执行器并发调用。
func (p *Partition) Stats() Stats {
	return Stats{
		ID:                     p.id,
		Length:                 len(p.tasks),
		Processed:              p.processed.Load(),
		Failed:                 p.failed.Load(),
		LastProcessingDuration: time.Duration(p.lastDurationNs.Load()),
	}
}

func (p *Partition) recordProcessed(duration time.Duration) {
	p.processed.Add(1)
	p.lastDurationNs.Store(duration.Nanoseconds())
}

func (p *Partition) recordFailed(duration time.Duration) {
	p.failed.Add(1)
	p.lastDurationNs.Store(duration.Nanoseconds())
}
