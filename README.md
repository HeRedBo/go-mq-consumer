# go-mq-consumer

基于 Go + RabbitMQ + MySQL 的高并发消息消费框架：按 `business_id` 分区保证同一业务消息串行、不同业务并发。

## 本机依赖

- Go 1.26.x
- 当前阶段需要本地 RabbitMQ（默认 `127.0.0.1:5672`，VHost `/`，`guest/guest`）；本阶段暂不连接 MySQL

## 目录结构

- `cmd/consumer/`：程序入口，监听 SIGINT/SIGTERM
- `configs/`：配置文件与示例配置（两份内容保持一致）
- `internal/app/`：启动组装与资源关闭
- `internal/config/`：配置加载与校验（含 `app.shutdown_timeout`、`consumer.partition_count`、`consumer.prefetch`）
- `internal/consumer/`：接收循环、消息解析路由、优雅退出与断线处理
- `internal/partition/`：FNV-1a 分区 Router、容量 = prefetch 的有界分区 channel 与串行执行器
- `internal/ack/`：单写协程 ACK/NACK Manager（串行操作 AMQP Channel）
- `internal/message/`：V1 内部消息结构与 JSON 解析
- `internal/handler/`：`Handler` 接口与占位 `LogHandler`
- `internal/rabbitmq/`：连接与队列声明
- `internal/observability/`：结构化日志（基于标准库 `log/slog`）
- `internal/worker/`、`internal/repository/`、`internal/retry/`、`internal/scheduler/`、`internal/monitor/`、`migrations/`、`scripts/`、`test/load/`：后续阶段占位
- `test/integration/`：依赖本机 RabbitMQ 的集成测试
- `docs/DESIGN.md`：整体设计文档；`docs/MESSAGE_CONTRACT.md`：消息契约草案（待确认）

## 运行

```bash
go run ./cmd/consumer -config configs/config.yaml
```

消费者会连接配置中的 RabbitMQ，启动时声明 durable 队列 `go_mq_order_test_queue` 并持续消费（手动 ACK）。消息按 `business_id`（暂取 `order_id`）经 FNV-1a 路由到 `consumer.partition_count` 个分区，每个分区为容量等于 `consumer.prefetch` 的有界 FIFO channel 加一个串行执行器：同一 `business_id` 严格串行，不同分区可并发。

按 `Ctrl+C` 或发送 `SIGTERM` 优雅退出：停止接收新消息，在 `app.shutdown_timeout`（默认 `8s`）截止时间内处理完已投递消息；生产环境使用 Supervisor 时，`stopwaitsecs` 必须大于该截止时间。

## 测试

```bash
go test ./...
go test -race ./...
go vet ./...
```

集成测试需要本机 RabbitMQ 运行在 `127.0.0.1:5672`（`guest/guest`）；不可用时会自动 skip。每个用例使用独立临时队列 `go_mq_order_test_queue_it_<纳秒>`，并在结束时删除。

## 当前进度

Phase 2：business_id 分区与顺序消费。接收循环单 goroutine 完成解析与路由，`partition_count` 个分区各有容量 = `prefetch` 的有界 FIFO channel 与串行执行器；所有 ACK/NACK 由单一写协程串行提交；优雅退出使用统一 `app.shutdown_timeout` 截止时间；异常断线立即取消在途任务并丢弃旧管道缓冲，未 ACK 消息由 RabbitMQ 重投。MySQL 事务、重试与 DLQ 从 Phase 3 开始。
失败口径：正常期解析失败与 Handler 失败均记录 error 日志后 `Nack(requeue=false)` 并继续处理后续消息（不暂停分区），停机 drain 期失败 `Nack(requeue=true)`；该口径与 DESIGN 原验收项「同业务后续不越序」不同，顺序语义将在 Phase 3 用重试 + DLQ 补齐。
