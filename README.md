# go-mq-consumer

基于 Go + RabbitMQ + MySQL 的高并发消息消费框架：按 `business_id` 分区保证同一业务消息串行、不同业务并发。

## 本机依赖

- Go 1.26.x
- Phase 1 需要本地 RabbitMQ（默认 `127.0.0.1:5672`，VHost `/`，`guest/guest`）；本阶段暂不连接 MySQL

## 目录结构

- `cmd/consumer/`：程序入口，监听 SIGINT/SIGTERM
- `configs/`：配置文件与示例配置（两份内容保持一致）
- `internal/app/`：启动组装与资源关闭
- `internal/config/`：配置加载与校验（含 `app.shutdown_timeout`）
- `internal/consumer/`：Phase 1 单 goroutine 同步串行消费、手动 ACK、优雅退出与断线检测
- `internal/message/`：V1 内部消息结构与 JSON 解析
- `internal/handler/`：`Handler` 接口与 Phase 1 占位 `LogHandler`
- `internal/rabbitmq/`：连接与队列声明
- `internal/observability/`：结构化日志（基于标准库 `log/slog`）
- `internal/partition/`、`internal/worker/`、`internal/repository/`、`internal/ack/`、`internal/retry/`、`internal/scheduler/`、`internal/monitor/`、`migrations/`、`scripts/`、`test/load/`：后续阶段占位
- `test/integration/`：依赖本机 RabbitMQ 的集成测试
- `docs/DESIGN.md`：整体设计文档；`docs/MESSAGE_CONTRACT.md`：消息契约草案（待确认）

## 运行

```bash
go run ./cmd/consumer -config configs/config.yaml
```

消费者会连接配置中的 RabbitMQ，启动时声明 durable 队列 `go_mq_order_test_queue` 并持续消费（手动 ACK）。

按 `Ctrl+C` 或发送 `SIGTERM` 优雅退出：停止接收新消息，在 `app.shutdown_timeout`（默认 `8s`）截止时间内处理完已投递消息；生产环境使用 Supervisor 时，`stopwaitsecs` 必须大于该截止时间。

## 测试

```bash
go test ./...
go test -race ./...
go vet ./...
```

集成测试需要本机 RabbitMQ 运行在 `127.0.0.1:5672`（`guest/guest`）；不可用时会自动 skip。每个用例使用独立临时队列 `go_mq_order_test_queue_it_<纳秒>`，并在结束时删除。

## 当前进度

Phase 1：RabbitMQ 基础消费（单 Consumer、单 Queue、手动 ACK、Prefetch、优雅退出、断线检测）。分区并发与 MySQL 事务从 Phase 2/3 开始。
