# 消息契约（草案）

> 状态：**草案 / 待与 PHP 生产端确认**。本文档未确认项均标记为「待确认」或「暂定」，消费端不得自行猜测。

## 1. V1 内部 Message 结构

字段与 `internal/message/message.go` 保持一致（V1 不含 `Sequence`）：

| 字段 | Go 类型 | 说明 | 当前映射（暂定，待与 PHP 确认） |
| --- | --- | --- | --- |
| `MessageID` | `string` | 消息唯一标识，用于幂等与日志追踪 | 优先取 AMQP 消息属性 `message_id`；为空时消费端按 `business_id + "\n" + 原始 payload` 计算 SHA-256（hex 64 位）作为兜底幂等键 |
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
| `m_id` | 商品 ID | 可选，字符串；缺失或 `null` 按空字符串处理，其他类型按解析失败处理 |
| `product_id` | 产品 ID | 可选，字符串；缺失或 `null` 按空字符串处理，其他类型按解析失败处理 |
| `goods_sku` | 商品 SKU | 可选，字符串；缺失或 `null` 按空字符串处理，其他类型按解析失败处理 |
| `num` | 商品数量 | 可选，整数；缺失或 `null` 按 0 处理，非整数（字符串、小数等）按解析失败处理 |

未知多余字段容忍。消费端 `message.Decode` 强校验 `order_id`；示例 `OrderSyncHandler` 对上述字段做类型校验，类型不符按非瞬时错误写入 DLQ。生产字段完整列表与类型仍待与 PHP 确认。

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

## 3. 当前消费端处理策略（Phase 3 暂定）

### 幂等与事务边界

- 每条消息独立一个 MySQL 事务（GORM Transaction）：`Begin -> 插入 consumer_inbox -> 写入/更新 orders -> Commit -> ACK`，事务内所有 SQL 使用同一个 `tx`。
- 幂等键 `MessageID`：优先 AMQP `message_id`；为空时消费端用 `business_id + "\n" + 原始 payload` 的 SHA-256（hex 64 位）兜底。同一订单的多条不同消息不会因只使用 `order_id` 而被误判为重复。
- `consumer_inbox` 以 `message_id` 为主键先插入判重：重复消息记录 info 日志（`duplicate message skipped`，含 `message_id`/`business_id`）并跳过业务更新，事务提交后 ACK 视为成功；首次消息才更新/插入业务行。
- Phase 3 使用演示表：`orders`（`order_id` 主键，字段 `m_id/product_id/goods_sku/num/status/sync_count/created_at/updated_at`），同步成功写入 `status='synced'`、`sync_count = sync_count + 1`、`updated_at=now`，用于证明重复消息不会产生重复副作用。真实业务接入时替换 Handler/Repository 与 SQL。
- 建表 SQL 见 `migrations/0001_init.sql`（InnoDB、utf8mb4、`CREATE TABLE IF NOT EXISTS`）；`consumer_inbox` 清理 SQL 见 `migrations/cleanup_consumer_inbox.sql`（按 `created_at` 删除超过 7 天记录，仅提供 SQL，不做自动迁移器）。
- 事务中途失败自动回滚并原样返回错误给执行器分类；只有事务提交成功后才 ACK。

### 错误分类、重试与超时

- 瞬时错误：MySQL 死锁 1213、锁等待超时 1205、驱动断连类错误（`driver.ErrBadConn`、`mysql.ErrInvalidConn`、`io.EOF`、`net.Error` 等，wrapped 后同样识别）。
- 非瞬时错误：其余错误，包括 `context canceled/deadline exceeded`、1062 等。
- 每条消息有独立总超时 `consumer.message_timeout`（默认 `5s`），覆盖该消息的全部尝试与退避；停机 drain 期改用统一 `app.shutdown_timeout` 截止时间。
- 正常期瞬时错误在分区内原地重试 2 次（总尝试 3 次），指数退避基 100ms、上限 500ms、带随机抖动，等待可被消息总超时取消。Phase 3 暂无 DB Limiter，重试退避不持有任何 DB 许可。
- 非瞬时错误不重试；非瞬时错误或瞬时错误重试耗尽/总超时到期后：同步写入 DLQ，成功后 ACK 原消息并记录 error 日志（含 `attempts`、`error_class`、`dlq`）。
- DLQ 名为 `<queue>.dlq`（如 `go_mq_order_test_queue.dlq`），启动时与主队列一起 durable 声明，经默认交换机 direct 投递。消息体为原始 payload，properties 保留原 `message_id`，headers 含 `x-business-id`、`x-error`、`x-error-class`、`x-attempts`、`x-failed-at`。
- DLQ 写入失败：记录 error 日志并 `Nack(requeue=true)`，不 ACK 原消息，避免丢消息。
- 解析失败或路由失败（decode 失败、拿不到 `business_id`）：原始 body 写入 DLQ（`x-error-class=permanent`、`x-attempts=1`）成功后 ACK；DLQ 写入失败则 `Nack(requeue=true)`。
- 停机 drain 期（已进入优雅退出）：每条消息只尝试一次，不重试、不写 DLQ；成功 ACK，失败 `Nack(requeue=true)`。
- 异常断线：取消在途任务并丢弃旧管道缓冲，不 ACK 不 NACK，`Run` 返回 error 由进程非 0 退出并由 Supervisor 拉起；不做进程内自动重连。
- 顺序语义：正常期同一 `business_id` 在单分区内串行；失败消息先完成重试与终态处置（写 DLQ 成功并 ACK，或 DLQ 失败并 `Nack(requeue=true)`）后才处理分区内后续消息。DLQ 写入成功并 ACK 后消息不再重投，后续同业务消息继续处理；若 DLQ 写入失败转为 `Nack(requeue=true)`，消息会重新入队等待重投（可能被后续新投递消息隔开，严格顺序保障依赖 DLQ 可用性）。

## 4. 待确认清单

| 序号 | 待确认项 | 结论 |
| --- | --- | --- |
| 1 | 生产真实 RabbitMQ Queue 名称与 VHost | 待确认（本地测试暂用队列 `go_mq_order_test_queue`，VHost `/`；DLQ 名暂定 `<queue>.dlq`） |
| 2 | PHP 生产者消息 JSON 字段的完整列表、真实类型与是否可为空 | 部分确认（见第 2 节 5 个字段名）；`order_id` 必填，其余暂定可选字符串/整数，类型与可空性待确认 |
| 3 | `business_id` 的字段路径与类型 | 暂定 `order_id`（字符串或数字）；生产字段待确认 |
| 4 | `MessageID` 是否由生产端提供；若缺失，消费端生成规则 | 消费端已实现：优先 AMQP `message_id`，为空时按 `business_id + "\n" + payload` SHA-256 hex；生产端是否始终提供待确认 |
| 5 | 是否有业务序号（`Sequence`） | 待确认 |
| 6 | 每条消息对应的实际 SQL 流程 | 演示表暂定 `orders` + `consumer_inbox`（见 `migrations/0001_init.sql`）；真实业务 SQL 待确认并替换 Handler/Repository |
| 7 | 失败消息的业务处置规则 | Phase 3 暂定口径（瞬时重试 2 次、非瞬时/耗尽写 DLQ 后 ACK、DLQ 失败 Nack requeue、drain 失败 Nack requeue）；业务处置待确认 |
| 8 | 是否允许重复投递 | 按允许重复投递设计（`message_id` 幂等）；待与生产端确认 |
| 9 | `consumer_inbox` 清理周期与 DLQ 消息运维处置 | 暂定清理超过 7 天记录（`migrations/cleanup_consumer_inbox.sql`）；DLQ 重放/告警流程待确认 |
