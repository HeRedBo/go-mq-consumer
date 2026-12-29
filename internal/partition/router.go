// Package partition 实现按 business_id 的稳定分区、有界分区缓冲与串行执行。
package partition

import (
	"errors"
	"fmt"
	"hash/fnv"
	"strings"

	"github.com/HeRedBo/go-mq-consumer/internal/message"
)

// HashRouter 使用 FNV-1a 将 business_id 稳定映射到固定逻辑分区。
// 相同 business_id 在任意进程、任意时刻都会得到相同分区。
type HashRouter struct {
	partitionCount int
}

// NewHashRouter 创建分区路由，分区数必须大于 0。
func NewHashRouter(partitionCount int) (*HashRouter, error) {
	if partitionCount <= 0 {
		return nil, fmt.Errorf("partition count must be greater than 0, got %d", partitionCount)
	}
	return &HashRouter{partitionCount: partitionCount}, nil
}

// PartitionCount 返回逻辑分区总数。
func (r *HashRouter) PartitionCount() int {
	return r.partitionCount
}

// Route 返回消息所属分区 ID，范围为 [0, partitionCount)。
// business_id 为空时返回错误。
func (r *HashRouter) Route(msg message.Message) (int, error) {
	if strings.TrimSpace(msg.BusinessID) == "" {
		return 0, errors.New("business_id is required for routing")
	}

	h := fnv.New64a()
	if _, err := h.Write([]byte(msg.BusinessID)); err != nil {
		return 0, fmt.Errorf("hash business_id %q: %w", msg.BusinessID, err)
	}
	return int(h.Sum64() % uint64(r.partitionCount)), nil
}
