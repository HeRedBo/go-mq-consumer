# go-mq-consumer

基于 Go + RabbitMQ + MySQL 的高并发消息消费框架：按 `business_id` 分区保证同一业务消息串行、不同业务并发。

## 本机依赖

- Go 1.26.x
- Phase 0 阶段不要求本机安装 RabbitMQ / MySQL（当前只做配置加载与启动日志，不建立外部连接）。

## 目录结构

- `cmd/consumer/`：程序入口
- `configs/`：配置文件与示例配置
- `internal/app/`：启动组装（Phase 0 仅加载配置并输出启动日志）
- `internal/config/`：配置加载与校验
- `internal/message/`：V1 内部消息结构
- `internal/observability/`：结构化日志（基于标准库 `log/slog`）
- `internal/consumer/`、`internal/partition/`、`internal/worker/`、`internal/handler/`、`internal/repository/`、`internal/ack/`、`internal/retry/`、`internal/scheduler/`、`internal/monitor/`、`internal/rabbitmq/`、`migrations/`、`scripts/`、`test/`：后续阶段占位
- `docs/DESIGN.md`：整体设计文档；`docs/MESSAGE_CONTRACT.md`：消息契约草案（待确认）

## 运行

```bash
go run ./cmd/consumer -config configs/config.yaml
```

## 测试

```bash
go test ./...
go test -race ./...
go vet ./...
```

## 当前进度

Phase 0：工程骨架与契约确认。消费循环从 Phase 1 开始。
