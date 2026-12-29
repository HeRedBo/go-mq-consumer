// Package ack 实现 RabbitMQ Channel 的单写协程 ACK/NACK 管理。
package ack

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
)

// Channel 是 ACK Manager 所需的最小 AMQP Channel 能力，便于单元测试注入 fake。
type Channel interface {
	Ack(tag uint64, multiple bool) error
	Nack(tag uint64, multiple bool, requeue bool) error
}

type request struct {
	tag     uint64
	nack    bool
	requeue bool
}

// Stats 是 ACK Manager 的统计快照。
type Stats struct {
	Acked   uint64
	Nacked  uint64
	Errors  uint64
	Dropped uint64
}

// Manager 将所有 Ack/Nack 请求通过有界 channel 交给唯一写协程串行调用 AMQP Channel。
type Manager struct {
	ch       Channel
	logger   *slog.Logger
	requests chan request
	done     chan struct{}

	stopMu  sync.RWMutex
	stopped bool

	acked   atomic.Uint64
	nacked  atomic.Uint64
	errors  atomic.Uint64
	dropped atomic.Uint64
}

// NewManager 启动唯一写协程。capacity 应与 prefetch 一致，保证未 ACK 总数不超过容量时不会阻塞调用方。
func NewManager(ch Channel, capacity int, logger *slog.Logger) *Manager {
	if capacity < 1 {
		capacity = 1
	}
	m := &Manager{
		ch:       ch,
		logger:   logger,
		requests: make(chan request, capacity),
		done:     make(chan struct{}),
	}
	go m.run()
	return m
}

func (m *Manager) run() {
	defer close(m.done)
	for req := range m.requests {
		if req.nack {
			if err := m.ch.Nack(req.tag, false, req.requeue); err != nil {
				m.errors.Add(1)
				m.logger.Error("failed to nack message",
					"delivery_tag", req.tag,
					"requeue", req.requeue,
					"error", err,
				)
				continue
			}
			m.nacked.Add(1)
			continue
		}

		if err := m.ch.Ack(req.tag, false); err != nil {
			m.errors.Add(1)
			m.logger.Error("failed to ack message",
				"delivery_tag", req.tag,
				"error", err,
			)
			continue
		}
		m.acked.Add(1)
	}
}

// Ack 提交成功确认请求；Stop 之后到达的请求会被记录 warn 并丢弃。
func (m *Manager) Ack(tag uint64) {
	m.enqueue(request{tag: tag})
}

// Nack 提交失败确认请求；Stop 之后到达的请求会被记录 warn 并丢弃。
func (m *Manager) Nack(tag uint64, requeue bool) {
	m.enqueue(request{tag: tag, nack: true, requeue: requeue})
}

func (m *Manager) enqueue(req request) {
	m.stopMu.RLock()
	if m.stopped {
		m.stopMu.RUnlock()
		m.dropped.Add(1)
		m.logger.Warn("ack manager stopped, dropping ack request",
			"delivery_tag", req.tag,
			"nack", req.nack,
			"requeue", req.requeue,
		)
		return
	}
	m.requests <- req
	m.stopMu.RUnlock()
}

// Stop 停止接收新请求，关闭请求队列，并等待写协程把已排队请求全部写完。
// ctx 超时则返回 ctx.Err()；requests 已关闭，写协程仍会在排空后退出。
func (m *Manager) Stop(ctx context.Context) error {
	m.stopMu.Lock()
	if !m.stopped {
		m.stopped = true
		close(m.requests)
	}
	m.stopMu.Unlock()

	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats 返回 ACK Manager 的统计快照。
func (m *Manager) Stats() Stats {
	return Stats{
		Acked:   m.acked.Load(),
		Nacked:  m.nacked.Load(),
		Errors:  m.errors.Load(),
		Dropped: m.dropped.Load(),
	}
}
