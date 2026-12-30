package repository

import (
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"
)

const (
	insertInboxSQL = `
INSERT INTO consumer_inbox (message_id, business_id, status, created_at, processed_at)
VALUES (?, ?, 'processed', ?, ?)
ON DUPLICATE KEY UPDATE message_id = message_id`

	// 使用 MySQL 8.0.19+ 的 AS new 行别名写法，避免已弃用的 VALUES(col) 语法。
	applyOrderSyncSQL = `
INSERT INTO orders (order_id, m_id, product_id, goods_sku, num, status, sync_count, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, 'synced', 1, ?, ?) AS new
ON DUPLICATE KEY UPDATE
  m_id = new.m_id,
  product_id = new.product_id,
  goods_sku = new.goods_sku,
  num = new.num,
  status = 'synced',
  sync_count = orders.sync_count + 1,
  updated_at = new.updated_at`
)

// OrderSyncPayload 是订单同步演示消息的业务字段。
type OrderSyncPayload struct {
	OrderID   string
	MID       string
	ProductID string
	GoodsSKU  string
	Num       int
}

// OrderRepository 提供幂等收件箱与订单同步演示表的 SQL 操作。
type OrderRepository struct{}

// NewOrderRepository 创建 OrderRepository。
func NewOrderRepository() *OrderRepository {
	return &OrderRepository{}
}

// InsertInbox 在事务 tx 中插入幂等记录。
// 返回 inserted=true 表示首次处理；false 表示 message_id 已存在（重复消息）。
// 必须先插入 inbox 再更新业务行，保持固定的加锁顺序以减少死锁。
func (r *OrderRepository) InsertInbox(
	tx *gorm.DB,
	messageID, businessID string,
	now time.Time,
) (inserted bool, err error) {
	if tx == nil {
		return false, errors.New("repository: tx is required")
	}
	result := tx.Exec(insertInboxSQL, messageID, businessID, now, now)
	if result.Error != nil {
		return false, fmt.Errorf("insert consumer_inbox: %w", result.Error)
	}
	// MySQL 默认（clientFoundRows=false）：新插入 RowsAffected=1，重复且无字段变化时=0。
	return result.RowsAffected == 1, nil
}

// ApplyOrderSync 在事务 tx 中写入/更新订单同步结果，并累加 sync_count 以证明无重复副作用。
func (r *OrderRepository) ApplyOrderSync(tx *gorm.DB, payload OrderSyncPayload, now time.Time) error {
	if tx == nil {
		return errors.New("repository: tx is required")
	}
	result := tx.Exec(
		applyOrderSyncSQL,
		payload.OrderID,
		payload.MID,
		payload.ProductID,
		payload.GoodsSKU,
		payload.Num,
		now,
		now,
	)
	if result.Error != nil {
		return fmt.Errorf("apply order sync: %w", result.Error)
	}
	return nil
}
