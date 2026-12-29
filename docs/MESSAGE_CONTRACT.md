# 消息契约（草案）

> 状态：**草案 / 待与 PHP 生产端确认**。本文档未确认项均标记为「待确认」或「暂定」，消费端不得自行猜测。

## 1. V1 内部 Message 结构

字段与 `internal/message/message.go` 保持一致（V1 不含 `Sequence`）：

| 字段 | Go 类型 | 说明 | 当前映射（暂定，待与 PHP 确认） |
| --- | --- | --- | --- |
| `MessageID` | `string` | 消息唯一标识，用于幂等与日志追踪 | 暂取 AMQP 消息属性 `message_id`，缺失时留空 |
| `BusinessID` | `string` | 分区路由键，同一 `business_id` 必须串行处理 | 暂定取 `order_id`（字符串或数字，数字按字面量转字符串） |
| `EventType` | `string` | 业务事件类型 | 暂不设置（留空） |
| `Payload` | `[]byte` | 原始业务数据 | 保存原始 JSON 字节副本 |
| `ReceivedAt` | `time.Time` | 消费端接收该消息的时间 | 由消费层在接收时填充 |

顺序保证边界：V1 不含业务序号；在未提供业务序号的条件下，消费端只能保证 RabbitMQ 实际接收顺序，不能证明多个生产者并发发布时的业务事件顺序。

## 2. 测试消息格式（当前本地验证使用）

顶层 JSON 字段（暂不套 envelope）：

| 字段 | 含义 | 类型 / 约束 |
| --- | --- | --- |
| `order_id` | 订单 ID | 必填且非空；允许 JSON 字符串或数字，数字按字面量转为字符串；null、空串、缺失或其他类型按解析失败处理 |
| `m_id` | 商品 ID | 暂不强制校验存在性与类型（待确认） |
| `product_id` | 产品 ID | 暂不强制校验存在性与类型（待确认） |
| `goods_sku` | 商品 SKU | 暂不强制校验存在性与类型（待确认） |
| `num` | 商品数量 | 暂不强制校验存在性与类型（待确认） |

未知多余字段容忍。当前消费端仅强校验 `order_id`，其余字段类型与可空性待与 PHP 确认后再收紧。

示例：

```json
{
  "order_id": "A100",
  "m_id": "M1",
  "product_id": "P1",
  "goods_sku": "SKU1",
  "num": 2
}
```

## 3. 当前消费端处理策略（Phase 1 暂定）

- 解析失败：记录错误日志（含 `delivery_tag`、`message_id`、`redelivered` 与截断后的 body），`Nack(requeue=false)`，不重新入队。
- Handler 返回错误：不 ACK，记录错误日志后 `Nack(requeue=false)`；DLQ 与重试策略在 Phase 3 接入。
- 优雅退出期间处理剩余已投递消息时若失败，改为 `Nack(requeue=true)`，让重启后的消费者重新处理。
- 上述失败处置规则均为 Phase 1 的临时策略，最终业务处置规则待确认。

## 4. 待确认清单

| 序号 | 待确认项 | 结论 |
| --- | --- | --- |
| 1 | 生产真实 RabbitMQ Queue 名称与 VHost | 待确认（本地测试暂用队列 `go_mq_order_test_queue`，VHost `/`） |
| 2 | PHP 生产者消息 JSON 字段的完整列表、真实类型与是否可为空 | 部分确认（见第 2 节 5 个字段名）；类型与可空性待确认 |
| 3 | `business_id` 的字段路径与类型 | 暂定 `order_id`（字符串或数字）；生产字段待确认 |
| 4 | `MessageID` 是否由生产端提供；若缺失，消费端生成规则 | 待确认（暂取 AMQP 属性 `message_id`，缺失留空） |
| 5 | 是否有业务序号（`Sequence`） | 待确认 |
| 6 | 每条消息对应的实际 SQL 流程 | 待确认 |
| 7 | 失败消息的业务处置规则 | 待确认（当前为 Phase 1 临时策略） |
| 8 | 是否允许重复投递 | 待确认 |
