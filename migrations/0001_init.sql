-- Phase 3 初始化表结构：幂等收件箱 + 订单同步演示表。
-- 仅提供手工执行 SQL，不做自动迁移器。

CREATE TABLE IF NOT EXISTS `consumer_inbox` (
  `message_id` varchar(128) NOT NULL COMMENT '幂等键：优先 AMQP message_id，缺失时为 business_id+payload 的 SHA-256',
  `business_id` varchar(128) NOT NULL COMMENT '业务分区键（演示场景为 order_id）',
  `status` varchar(32) NOT NULL DEFAULT 'processed' COMMENT '处理状态',
  `created_at` datetime(3) NOT NULL COMMENT '接收/处理时间',
  `processed_at` datetime(3) NOT NULL COMMENT '处理完成时间',
  PRIMARY KEY (`message_id`),
  KEY `idx_consumer_inbox_created_at` (`created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='消息幂等收件箱';

CREATE TABLE IF NOT EXISTS `orders` (
  `order_id` varchar(128) NOT NULL COMMENT '订单号（演示业务主键）',
  `m_id` varchar(128) NOT NULL DEFAULT '' COMMENT '消息/商户标识 m_id',
  `product_id` varchar(128) NOT NULL DEFAULT '' COMMENT '商品 ID',
  `goods_sku` varchar(128) NOT NULL DEFAULT '' COMMENT 'SKU',
  `num` int NOT NULL DEFAULT 0 COMMENT '数量',
  `status` varchar(32) NOT NULL DEFAULT '' COMMENT '同步状态，成功同步后为 synced',
  `sync_count` int NOT NULL DEFAULT 0 COMMENT '同步次数，用于验证幂等无重复副作用',
  `created_at` datetime(3) NOT NULL COMMENT '创建时间',
  `updated_at` datetime(3) NOT NULL COMMENT '更新时间',
  PRIMARY KEY (`order_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='订单同步演示表';
