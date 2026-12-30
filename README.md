# go-mq-consumer

基于 Go + RabbitMQ + MySQL 的高并发消息消费框架：按 `business_id` 分区保证同一业务消息串行、不同业务并发。

## 本机依赖

- Go 1.26.x
- 本地 RabbitMQ（默认 `127.0.0.1:5672`，VHost `/`，`guest/guest`）
- 本地 MySQL 8（默认 `127.0.0.1:3306`，库 `go_mq_consumer`，表结构见 `migrations/0001_init.sql`）

## 目录结构

- `cmd/consumer/`：程序入口，监听 SIGINT/SIGTERM
- `configs/`：配置文件与示例配置（两份内容保持一致）
- `internal/app/`：启动组装与资源关闭（RabbitMQ、MySQL、Consumer）
- `internal/config/`：配置加载与校验（含 `app.shutdown_timeout`、`consumer.message_timeout`、`consumer.partition_count`、`consumer.prefetch`）
- `internal/consumer/`：接收循环、消息解析路由、优雅退出与断线处理
- `internal/partition/`：FNV-1a 分区 Router、容量 = prefetch 的有界分区 channel 与串行执行器（重试/错误分类/DLQ 编排）
- `internal/ack/`：单写协程 ACK/NACK Manager（串行操作 AMQP Channel）
- `internal/message/`：V1 内部消息结构、JSON 解析与 `MessageID` 兜底推导
- `internal/handler/`：`Handler` 接口、占位 `LogHandler` 与 Phase 3 示例 `OrderSyncHandler`
- `internal/repository/`：GORM MySQL 连接、幂等收件箱与订单同步演示表 SQL
- `internal/retry/`：错误分类（瞬时/非瞬时）、重试退避策略与 DLQ 发布器
- `internal/rabbitmq/`：连接、主队列与 `<queue>.dlq` 声明
- `internal/observability/`：结构化日志（基于标准库 `log/slog`）
- `migrations/`：`0001_init.sql` 建表 SQL 与 `cleanup_consumer_inbox.sql` 清理 SQL（手工执行，无自动迁移器）
- `internal/worker/`、`internal/scheduler/`、`internal/monitor/`、`scripts/`、`test/load/`：后续阶段占位
- `test/integration/`：依赖本机 RabbitMQ 与 MySQL 的集成测试
- `docs/DESIGN.md`：整体设计文档；`docs/MESSAGE_CONTRACT.md`：消息契约草案（待确认）

## 运行

先确保本地 MySQL 已建表（仅提供 SQL，无自动迁移器）：

```bash
mysql -u root -p go_mq_consumer < migrations/0001_init.sql
```

（本地 Docker 可用 `docker exec -i mysql-8.0 mysql -uroot -p go_mq_consumer < migrations/0001_init.sql`。）

```bash
go run ./cmd/consumer -config configs/config.yaml
```

消费者连接配置中的 RabbitMQ 与 MySQL，启动时声明 durable 主队列 `go_mq_order_test_queue` 及同名 DLQ `go_mq_order_test_queue.dlq` 并持续消费（手动 ACK）。消息按 `business_id`（暂取 `order_id`）经 FNV-1a 路由到 `consumer.partition_count` 个分区，每个分区为容量等于 `consumer.prefetch` 的有界 FIFO channel 加一个串行执行器：同一 `business_id` 严格串行，不同分区可并发。

每条消息在 `consumer.message_timeout`（默认 `5s`）内处理，示例 `OrderSyncHandler` 在单个 MySQL 事务中先写 `consumer_inbox` 幂等表，再写入/更新 `orders` 演示表（幂等键优先 AMQP `message_id`，缺失时按 `business_id + "\n" + payload` 的 SHA-256 兜底）。瞬时错误（死锁/锁等待超时/断连类）分区内重试 2 次（退避 100ms 起、上限 500ms、带抖动，退避期不持有 DB 许可）；非瞬时错误或重试耗尽后先写 DLQ（成功后 ACK，写入失败则 `Nack(requeue=true)` 不丢消息）；解析失败同样进 DLQ 并 ACK；停机 drain 期不重试不写 DLQ，失败 `Nack(requeue=true)`。DLQ 消息保留原始 body 与 `message_id`，headers 含 `x-business-id`、`x-error`、`x-error-class`、`x-attempts`、`x-failed-at`。

按 `Ctrl+C` 或发送 `SIGTERM` 优雅退出：停止接收新消息，在 `app.shutdown_timeout`（默认 `8s`）截止时间内处理完已投递消息；生产环境使用 Supervisor 时，`stopwaitsecs` 必须大于该截止时间。连接异常断开时取消在途任务并丢弃旧管道缓冲，进程以非 0 退出，由 Supervisor 重启；不做进程内自动重连。

## 测试

```bash
go test ./...
go test -race ./...
go vet ./...
```

集成测试需要本机 RabbitMQ（`127.0.0.1:5672`，`guest/guest`）与 MySQL（使用 `configs/config.yaml` 中的 DSN 探测，不可达时对应用例自动 skip；需先执行 `migrations/0001_init.sql`）。每个用例使用独立临时队列 `go_mq_order_test_queue_it_<纳秒>` 及其 `.dlq` 并在结束时删除，测试数据带随机前缀并在结束时清理。

## 当前进度

Phase 3：MySQL 事务、幂等与失败恢复。已接入 GORM MySQL 与每消息一事务（`consumer_inbox` 判重 + `orders` 演示同步表）、`message_id` 幂等（缺失时 SHA-256 兜底）、错误分类与瞬时重试（2 次重试/100-500ms 抖动退避）、`<queue>.dlq` 死信发布与 ACK 时序、`consumer.message_timeout` 单消息超时、停机 drain 与断线语义保持。`consumer_inbox` 清理 SQL 见 `migrations/cleanup_consumer_inbox.sql`（按 `created_at` 删除超过 7 天记录）。全局 DB Limiter、Scheduler、Prometheus 等从 Phase 4 开始。
