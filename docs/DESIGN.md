# Go RabbitMQ 高并发动态消费框架

## 系统设计与分阶段 AI 开发指导文档

-   文档版本：V1.1
-   目标：指导使用 Cursor、Codex、Claude Code 等 AI
    编程工具，分阶段实现一个可运行、可测试、可扩展的 Go RabbitMQ
    消费框架。
-   核心场景：PHP 生产者暂时保持不变，RabbitMQ 单业务 Queue；Go
    消费端承接消息，消息处理涉及 MySQL 多 SQL 事务；相同 `business_id`
    的消息必须按业务顺序执行，不同 `business_id` 可以并发。
-   重要原则：先正确，再并发；先固定并发，再动态调度；先验证单队列，再抽象多队列。

## V1.1 修订要点

-   移除双缓冲设计，改为每个分区一个容量等于 prefetch 的有界 channel 解耦接收与处理，并补充不做双缓冲的理由。
-   新增 2.6「断线与重连」：断线后丢弃旧管道内存中的消息并重连，避免重投消息与在途消息交错破序。
-   重画总体架构图并更新模块职责：分区为 Bounded Channel + FIFO Executor，控制链路改为 Local Metrics + QueueInspect → Scaling Policy (AIMD) → DB Limiter。
-   删除 `internal/buffer/`，执行器归入 `internal/partition/executor.go`，`internal/worker/` 只保留 `db_limiter.go`，调度器不再保留 `calculator.go`。
-   消息契约移除 `Sequence` 字段，明确 V1 顺序保证边界与 MessageID 缺失时的确认要求。
-   取消独立的 Worker Pool 与双缓冲阶段，Phase 重新编号为 Phase 0 ~ Phase 8。
-   新增失败策略收窄、DB Limiter 令牌桶与 MySQL 会话/连接池建议，补充 Phase 1 信号与优雅退出要求。
-   监控指标删除缓冲相关项，新增分区、queue_ready、db_limiter_wait_count 与锁等待/死锁计数。
-   动态调度改用 AIMD，只依赖 4 个核心指标与 QueueInspect，不依赖 Prometheus。
-   补充切流上线方案、断线重连验证、Supervisor 检查项及对应风险约束。

------------------------------------------------------------------------

# 1. 项目目标与边界

## 1.1 项目目标

构建一个 Go RabbitMQ Consumer Framework，逐步具备：

1.  RabbitMQ 消息接收与手动 ACK。
2.  Go Goroutine 并发消费。
3.  按业务 ID 分区，保证同一业务 ID 串行、不同业务 ID 并发。
4.  有界缓冲区（分区有界 channel）与背压机制。
5.  MySQL 事务执行、幂等与失败恢复。
6.  数据库并发限制和背压控制。
7.  消费指标采集。
8.  基于队列积压、消费速率、事务耗时与锁等待、DB Limiter 状态的动态并发调度。
9.  Prometheus 指标集成与可观测性。
10. 为未来多 Queue、多业务 Handler 和多实例部署预留扩展点。

## 1.2 当前业务约束

-   生产端现阶段继续使用 PHP，不要求同步改造。
-   RabbitMQ 消息格式尽量保持兼容。
-   初期只接入一个业务 Queue。
-   高峰期可能出现约百万级消息积压。
-   消费业务主要操作 MySQL。
-   一条消息可能执行多条 SQL，必须处于同一个数据库事务内。
-   相同 `business_id` 的消息需要有序。
-   不同 `business_id` 之间允许并发。
-   不能因为增加 Go 并发而无限放大 MySQL 连接和事务压力。
-   消息处理成功并提交事务后才能 ACK。
-   消费端必须考虑重复投递、进程崩溃、重试和死信处理。

## 1.3 非目标与暂缓事项

V1 不要求：

-   改造 PHP 生产者。
-   引入 Kubernetes。
-   引入复杂的分布式任务调度平台。
-   将所有业务消息合并成一个大 MySQL 事务。
-   为了吞吐量无条件拆分 RabbitMQ Queue。
-   一开始实现多节点全局并发协调。
-   一开始实现复杂的自动扩缩容算法。

------------------------------------------------------------------------

# 2. 核心设计原则

## 2.1 分区是顺序保障的核心

根据 `business_id` 将消息路由到固定逻辑分区：

``` go
partitionID := hash(businessID) % partitionCount
```

相同 `business_id`
必须始终路由到同一个分区。一个分区同一时刻只允许一个执行流程处理消息，因此相同业务
ID 的消息不会并行执行。

注意：

-   分区数是逻辑分区数，不等于 Goroutine 数量。
-   分区数不等于数据库连接数。
-   Scheduler 不应通过改变分区映射来调节并发。
-   第一版使用固定分区数，例如 64，实际值由压测决定。
-   Hash 算法必须稳定，不能使用进程运行期间随机化的映射。
-   如果未来跨实例消费同一个
    Queue，必须重新设计全局顺序归属和分区所有权；单进程内 Hash
    分区不能自动保证多实例间的业务顺序。

## 2.2 有界分区缓冲：接收与处理的解耦（不做双缓冲）

每个分区维护一个容量固定的 FIFO 有界 channel（Go 的带缓冲管道）：

-   接收循环（单 goroutine：读 Delivery → 解析 → 路由 → 写入分区 channel）。
-   分区执行器（另一 goroutine：串行取消息、处理、ACK）。

两者解耦，不需要额外的缓冲区组件。

channel 容量 = prefetch 的值。prefetch 是告诉 RabbitMQ「最多先发多少条未确认消息」。因为未 ACK 总数永远不超过 prefetch，所以分区 channel 永远不会满，分发路径永远不会被卡住。

一个旋钮管所有：

-   内存上限 = prefetch × 单条消息大小。
-   背压 = prefetch。
-   崩溃后 RabbitMQ 重投量 = prefetch。

prefetch 建议为最大并发数的 3-5 倍（保证限流器持续有活干），由压测调整；prefetch 必须大于等于并发上限。

为什么不做双缓冲：

-   瓶颈在 MySQL，不在接收路径。
-   有界 channel 本身就是「排队区 + 处理区」的天然双缓冲。
-   双缓冲批次中途失败时，剩余消息的归还与顺序冻结实现复杂、测试成本高，收益为零。

保留约束：

-   同一分区仍然 FIFO 串行。
-   消息进入 channel 后仍然未 ACK。
-   不把批次合成一个大事务。

反直觉坑：如果分区 channel 容量小于 prefetch，某个热点 business_id 的分区填满时，会把唯一的接收/分发 goroutine 卡住，其他分区全部被堵。所以容量必须等于 prefetch。

## 2.3 每条消息一个事务

默认处理模型：

``` text
Message
  -> Begin Transaction
  -> SQL 1
  -> SQL 2
  -> SQL N
  -> Commit
  -> ACK
```

一条消息中的多条 SQL 使用同一个 `tx`。事务提交成功后才能 ACK。

不要默认把一个分区 channel
中的所有消息放进同一个事务。不同消息可能需要独立失败、重试和 ACK。

## 2.4 数据库背压优先于盲目扩容

Go 可以创建很多 Goroutine，但 MySQL 的事务并发能力有限。必须使用全局 DB
Limiter 控制同时执行的事务数量。

Scheduler 调整的是允许执行的并发预算，不是无限制地增加 Goroutine。

DB Limiter 的并发值需要通过压测确定，不能简单等同于
`sql.DB.MaxOpenConns`。

加并发只在 MySQL 未饱和时有效，饱和后加并发只会让延迟变大、死锁变多。粗算天花板：并发数 × (1 ÷ 单条事务耗时) ≈ 每秒吞吐上限。

## 2.5 ACK 与顺序

-   处理成功且事务提交后 ACK。
-   处理失败不得 ACK。
-   同一业务 ID 的前一条消息失败时，后续消息不能擅自越过它执行。
-   重试策略必须避免无限快速 `Nack(requeue=true)`。
-   对可能影响顺序的消息，延迟重试期间必须明确阻塞该业务 ID
    的后续消息，或采用可靠的业务序号/状态协调方案。
-   第一版优先采用单 Consumer、单 Dispatcher
    的接收路径，减少投递顺序的不确定性。
-   RabbitMQ Delivery Tag 只在所属 Channel 内有效；ACK Manager
    必须使用正确的 Channel。
-   避免使用跨 Delivery 的批量
    ACK，除非已经证明确认顺序与处理顺序严格一致。

## 2.6 断线与重连

连接或 channel 断开时，RabbitMQ 会把所有未 ACK 消息重新投递。

危险场景：旧缓冲/在途里还在执行 M4 时重连，重投的 M3 进入同一分区排在 M4 之后，执行顺序变成 M4、M3。

规则：

-   连接或 channel 一断，立刻取消旧管道里所有在途与缓冲中的消息并丢弃（让 RabbitMQ 重投）。
-   等旧事务回滚结束后，再从干净的管道重新消费。
-   重连必须带退避。

------------------------------------------------------------------------

# 3. 总体架构

``` text
                         RabbitMQ
                            |
                    Consumer / Channel
                            |
                      Delivery Stream
                            |
                        Dispatcher
            (解析 / business_id / 路由 / 写入)
                            |
                 Stable Hash Partition Router
                            |
       +--------------------+--------------------+
       |                    |                    |
   Partition 0          Partition 1          Partition N
       |                    |                    |
 Bounded Channel      Bounded Channel      Bounded Channel
 (cap = prefetch)     (cap = prefetch)     (cap = prefetch)
       |                    |                    |
   FIFO Executor        FIFO Executor        FIFO Executor
       |                    |                    |
       +--------------------+--------------------+
                            |
                      Global DB Limiter
                            |
                    Business Handler
                            |
                   MySQL Transaction
                            |
                    Processing Result
                            |
                       ACK Manager
                     (single ack writer)
                            |
                          RabbitMQ

 Local Metrics + QueueInspect -> Scaling Policy (AIMD) -> DB Limiter
```

## 3.1 模块职责

  模块           职责
  -------------- ------------------------------------------------------------------------------------
  Consumer       建立 RabbitMQ Consumer，接收 Delivery
  Dispatcher     解析消息、提取 business_id、路由并写入分区 channel；与 Consumer 在同一个 goroutine，不单独起协程
  Router         稳定 Hash 分区
  Partition      分区有界 channel（容量 = prefetch）与 FIFO 执行生命周期
  Executor       串行执行分区内消息
  Handler        具体业务处理入口
  Repository     MySQL 数据访问
  DBLimiter      可调大小的全局令牌桶，控制全局事务并发
  ACK Manager    单 goroutine 串行写 ACK（amqp091-go 的 Channel 非并发安全）
  Retry          错误分类、有限原地重试与 DLQ
  Scheduler      根据本地指标与 QueueInspect 计算并调整并发预算（AIMD）
  Monitor        采集运行指标
  App            启动、停止、资源生命周期和优雅退出

------------------------------------------------------------------------

# 4. 推荐技术选型

  领域                   建议
  ---------------------- -----------------------------------------------------
  Go                     使用当前稳定版本，项目统一 Go 版本
  RabbitMQ Client        `github.com/rabbitmq/amqp091-go`
  MySQL Driver           `github.com/go-sql-driver/mysql`
  ORM                    可选 GORM；若使用，必须明确事务边界
  配置                   `github.com/spf13/viper` 或项目已有配置方案
  日志                   `log/slog` 或 Zap，统一结构化日志
  Metrics                Prometheus client_golang
  Dependency Injection   可选 Wire；不要让 DI 复杂度阻碍早期验证
  Test                   标准 testing、race detector、testcontainers（可选）

版本应在项目开始时锁定，并记录在 `go.mod`。不要在不同模块中混用多个
RabbitMQ 客户端。

------------------------------------------------------------------------

# 5. 项目目录结构

推荐目录：

``` text
go-mq-consumer/
├── cmd/
│   └── consumer/
│       └── main.go
│
├── configs/
│   ├── config.yaml
│   └── config.example.yaml
│
├── docs/
│   ├── DESIGN.md
│   ├── DEVELOPMENT_PLAN.md
│   ├── MESSAGE_CONTRACT.md
│   └── OPERATIONS.md
│
├── internal/
│   ├── app/
│   │   ├── app.go
│   │   └── lifecycle.go
│   │
│   ├── config/
│   │   ├── config.go
│   │   └── validate.go
│   │
│   ├── rabbitmq/
│   │   ├── connection.go
│   │   ├── consumer.go
│   │   └── topology.go
│   │
│   ├── consumer/
│   │   ├── delivery.go
│   │   ├── dispatcher.go
│   │   └── consumer.go
│   │
│   ├── message/
│   │   ├── envelope.go
│   │   ├── decoder.go
│   │   └── validator.go
│   │
│   ├── partition/
│   │   ├── router.go
│   │   ├── partition.go
│   │   └── executor.go
│   │
│   ├── worker/
│   │   └── db_limiter.go
│   │
│   ├── handler/
│   │   ├── handler.go
│   │   └── example/
│   │       └── order_handler.go
│   │
│   ├── repository/
│   │   ├── order_repository.go
│   │   └── transaction.go
│   │
│   ├── ack/
│   │   └── manager.go
│   │
│   ├── retry/
│   │   ├── classifier.go
│   │   ├── policy.go
│   │   └── publisher.go
│   │
│   ├── scheduler/
│   │   ├── scheduler.go
│   │   ├── policy.go
│   │   └── controller.go
│   │
│   ├── monitor/
│   │   ├── metrics.go
│   │   ├── collector.go
│   │   └── health.go
│   │
│   └── observability/
│       ├── logger.go
│       └── tracing.go
│
├── migrations/
├── scripts/
├── test/
│   ├── integration/
│   └── load/
│
├── .env.example
├── .gitignore
├── go.mod
├── go.sum
├── Makefile
└── README.md
```

目录规则：

-   `cmd` 只负责组装和启动程序。
-   `internal` 存放项目内部实现。
-   `handler` 不直接处理 RabbitMQ Delivery 和 ACK。
-   `repository` 负责数据访问，不负责消息确认。
-   `partition` 不依赖具体业务表结构。
-   分区缓冲就是每个分区一个 channel，不单独建包。
-   `scheduler` 通过接口控制并发，不直接操作业务 SQL。
-   `monitor` 只负责采集和暴露指标，不在采集逻辑中直接修改并发。
-   只有在模块职责稳定后才引入 Wire；早期可手动组装依赖。

------------------------------------------------------------------------

# 6. 消息契约

建议统一内部消息结构：

``` go
type Message struct {
    MessageID  string
    BusinessID string
    EventType  string
    Payload    []byte
    ReceivedAt time.Time
}
```

说明：

-   `MessageID`：消息唯一标识，用于幂等和日志追踪。
-   `BusinessID`：分区路由键。
-   `EventType`：业务事件类型。
-   `Payload`：原始业务数据。
-   `ReceivedAt`：消费端接收时间。

V1 不含 `Sequence`；若后续 PHP 生产端能提供业务序号再引入。在未提供业务序号的条件下，消费端只能保证 RabbitMQ 实际接收顺序，不能证明多个生产者并发发布时的业务事件顺序；这一约束需在消息契约中写明。

必须在 `MESSAGE_CONTRACT.md` 中定义实际 JSON
字段、字段类型、缺失字段行为、兼容策略和示例。不要由 AI 自行猜测 PHP
生产者的真实消息格式。

若 PHP 生产端不提供 `MessageID`，需在 `MESSAGE_CONTRACT.md`
中确认消费端生成规则，不得由 AI 猜测。

------------------------------------------------------------------------

# 7. 分阶段开发计划

## Phase 0：工程骨架与契约确认

### 目标

建立可运行的 Go 项目骨架，确认消息格式和配置。

### 开发内容

1.  初始化 Go Module。
2.  建立目录结构。
3.  实现配置加载和配置校验。
4.  建立 Logger。
5.  定义 Message 结构。
6.  编写示例配置。
7.  编写 README，说明本地运行依赖。

### 验收标准

-   `go test ./...` 通过。
-   `go vet ./...` 通过。
-   程序能加载配置并输出启动日志。
-   缺少必要配置时能明确报错。
-   不连接 RabbitMQ 也可以运行基础测试。

### 暂不实现

-   多 goroutine 并发消费与分区执行器。
-   MySQL 事务。
-   Scheduler。
-   Prometheus。

------------------------------------------------------------------------

## Phase 1：RabbitMQ 基础消费

### 目标

实现单 Consumer、单 Queue 的最小消息接收和手动 ACK。

### 开发内容

1.  创建 RabbitMQ Connection。
2.  创建 Channel。
3.  声明或校验 Queue（根据现有环境配置决定是否由消费者声明）。
4.  使用 Manual ACK。
5.  设置 Prefetch。
6.  接收 Delivery。
7.  解析消息。
8.  先使用简单同步 Handler 处理消息。
9.  成功后 ACK，失败时记录错误并采用明确的失败策略。
10. 接收 SIGTERM/SIGINT 信号；优雅退出截止时间必须小于 Supervisor 的 stopwaitsecs（默认 10 秒，建议配置为 15-30 秒）。

### 验收标准

-   能连接 RabbitMQ。
-   能接收现有 PHP 生产者发布的测试消息。
-   消息解析错误不会导致进程崩溃。
-   成功消息 ACK。
-   失败消息不会被错误 ACK。
-   RabbitMQ 连接断开时能检测并退出或按策略重连。
-   退出时停止接收新消息并处理已接收消息。
-   收到 SIGTERM 能优雅退出。

### 关键约束

-   不要在这一阶段引入复杂并发。
-   不要自动无限重试。
-   不要在 ACK 前丢弃 Delivery。
-   记录 Delivery Tag、MessageID 和错误上下文。

------------------------------------------------------------------------

## Phase 2：business_id 分区与顺序消费

### 目标

实现同一 `business_id` 串行，不同 `business_id` 并发。

### 开发内容

1.  实现稳定 Hash Router。
2.  设置固定逻辑分区数。
3.  每个分区建立有界 FIFO channel，容量 = prefetch。
4.  每个分区使用一个串行执行循环。
5.  接收循环单 goroutine 完成读 Delivery → 路由 → 写分区 channel。
6.  Dispatcher 按接收顺序将消息写入分区。
7.  不同分区可以并发。
8.  同一分区内消息串行执行。
9.  增加分区队列长度、处理耗时和失败状态指标。

### 验收标准

使用测试消息验证：

``` text
business A: A1 -> A2 -> A3
business B: B1 -> B2
business C: C1 -> C2
```

允许 A、B、C 之间并发，但必须满足：

``` text
A1 完成后 A2 才能开始
A2 完成后 A3 才能开始
B1 完成后 B2 才能开始
```

还必须验证：

-   相同 BusinessID 始终进入同一分区。
-   Hash 结果稳定。
-   某分区拥堵不会无边界占用内存。
-   分区任务失败时不会让同业务 ID 后续消息越序执行。
-   分区 channel 容量等于 prefetch，接收循环不会因分区满而阻塞。
-   某热点分区不会导致整体接收停摆（容量 = prefetch 的保证）。

### 重要风险

如果一个分区中包含多个不同
BusinessID，简单的分区串行会让它们相互等待。这是第一版为降低复杂度做出的取舍。后续若需要提升分区内部并发，可以进一步演进为分区内按
BusinessID 建立串行队列，但必须保留同一 BusinessID 的单执行者约束。

单个热点 business_id 的吞吐上限 = 1 ÷ 单条事务耗时，加并发无效，只能业务层拆 key 或优化 SQL。并发上限也受分区数约束，分区数应大于等于 Max concurrency。

------------------------------------------------------------------------

## Phase 3：MySQL 事务、幂等和失败恢复

### 目标

让消息处理满足事务一致性和重复投递安全。

### 开发内容

1.  定义 Handler 接口。
2.  Repository 使用事务句柄执行 SQL。
3.  一条消息对应一个数据库事务。
4.  事务成功后返回成功结果。
5.  事务失败返回错误分类。
6.  增加 MessageID 幂等机制。
7.  设计重试次数、延迟重试和 DLQ。
8.  同一 BusinessID 的消息失败时阻止后续消息越序执行。
9.  记录消息处理状态和错误原因。
10. 断线重连必须丢弃旧管道在途消息，不得边重连边跑旧内存（见 2.6）。

### Handler 接口参考

``` go
type Handler interface {
    Handle(ctx context.Context, msg Message) error
}
```

### 事务要求

``` text
Begin
  -> SQL 1
  -> SQL 2
  -> SQL N
Commit
  -> ACK
```

所有 SQL 必须使用同一个事务对象。

### 失败策略收窄

-   瞬时错误（死锁、锁等待超时、连接断）在分区内原地重试 2-3 次，退避几十到几百毫秒。
-   退避期间不持有 DB Limiter 许可（若已接入）。
-   其他错误不重试，写入 DLQ 后 ACK 原消息，让队列继续走。
-   每条消息处理带 context 超时（如 5 秒）。

说明：分区串行下「挡住同 business_id 后续消息」实际会挡整个分区（吞吐的 1/64），所以只对瞬时错误短重试，其余快速 DLQ。

死锁是高并发常态，按瞬时错误有限重试并加随机抖动。

### 幂等建议

可采用消费记录表或业务唯一约束，例如：

``` text
consumer_inbox
--------------
message_id
business_id
status
created_at
processed_at
```

消费记录与业务更新应在同一 MySQL 事务中完成。`message_id`
建立唯一约束，避免重复投递造成重复业务操作。

补充要求：

-   同一事务先插 inbox 再改业务行（固定加锁顺序，减少死锁）。
-   必须有清理方案（按天分区或定时删除），否则表无限增长。
-   如果业务能用条件更新判重（`UPDATE ... WHERE status=旧值`，影响行数 = 1 即首次处理），可优先使用，省一张表和一次写入。

### 验收标准

-   SQL 中途失败会回滚整条消息的事务。
-   Commit 成功后才 ACK。
-   同一 MessageID 重复投递不会重复执行业务副作用。
-   失败消息有明确重试上限和最终处理状态。
-   同一 BusinessID 的失败消息不会被后续消息越过。
-   对死锁等暂时性错误有受控重试策略。
-   重试退避期间不占用 DB 许可。
-   失败消息进 DLQ 并 ACK 后不会反复重投。
-   连接断开重连后同一 business_id 不发生乱序。

### 重要提醒

RabbitMQ ACK 与 MySQL Commit 不是跨系统原子事务。若 MySQL Commit 成功但
ACK 前进程崩溃，消息可能再次投递。因此幂等是必需能力，不是可选优化。

------------------------------------------------------------------------

## Phase 4：全局 DB Limiter 与背压

### 目标

保护 MySQL，避免 Go 并发量超过数据库承载能力。

### 开发内容

1.  实现全局 DB Limiter。
2.  事务执行前获取并发许可。
3.  事务结束后释放许可。
4.  支持 Context 取消和超时。
5.  统计当前使用数、等待数、等待时长。
6.  配置数据库连接池参数。
7.  监控 MySQL 事务耗时、连接等待和错误。
8.  限流器实现为可调大小的令牌桶。

### 令牌桶语义

SetLimit 调大就发令牌立即生效；调小就从空闲里收回，等在途事务自己结束，不打断正在跑的事务。

### MySQL 会话与连接池建议

-   会话级 `innodb_lock_wait_timeout` 调短（如 3 秒，默认 50 秒会让一条消息独占许可 50 秒）。
-   每条消息 context 超时会中断查询（驱动断开该连接），不会留下占连接的幽灵查询。
-   `MaxOpenConns` ≈ 限流上限 + 少量余量，`MaxIdleConns` 相同，`ConnMaxLifetime` 小于 MySQL `wait_timeout`。
-   驱动可开启 `interpolateParams=true` 省一次网络往返。
-   可选把消费者会话隔离级别改为 `READ COMMITTED` 减少间隙锁死锁，改后压测验证业务语义。

### 验收标准

-   同时执行的事务数不会超过配置上限。
-   任务取消不会泄漏许可。
-   Handler Panic 或异常返回时许可均能够释放。
-   DB Limiter 满载时任务等待或产生背压，不会无限创建等待 Goroutine。
-   通过压测找到数据库吞吐量和延迟之间的合理平衡。
-   缩容不打断在途事务。
-   调大后新许可立即可用。

### 关键原则

DB Limiter 是全局资源控制器。不能让每个分区都创建独立且互不协调的 DB
Limiter。

------------------------------------------------------------------------

## Phase 5：监控与指标采集

### 目标

让系统能够解释消息积压、消费能力和数据库瓶颈。

### 需要采集的指标

RabbitMQ：

-   messages_ready
-   messages_unacknowledged
-   publish rate
-   ack rate
-   redelivery rate
-   consumer count
-   queue_ready（通过 QueueInspect 采集）

Consumer：

-   received_total
-   processed_total
-   failed_total
-   ack_total
-   retry_total
-   processing_duration
-   in_flight

Partition：

-   partition_channel_length
-   partition_processing_duration
-   partition_queue_length

MySQL：

-   db_transaction_duration
-   db_limiter_in_use
-   db_limiter_waiters
-   db_limiter_wait_count
-   db_limiter_wait_duration
-   DB connection pool statistics
-   lock_wait / deadlock 计数

### 采集说明

`QueueInspect` 是 AMQP 自带的被动查询，返回队列待消费条数，每 5-10 秒在独立的控制 channel 上调用，不要复用消费 channel。

调度器只依赖 4 个核心指标：`queue_ready`、`db_limiter_waiters`、事务 P95 耗时、锁等待/死锁计数。

### 验收标准

-   指标可以被 Prometheus 抓取。
-   指标名称和 Label 稳定。
-   不要将 MessageID、BusinessID 等高基数字段作为 Prometheus Label。
-   日志中可以通过 MessageID 追踪单条消息。
-   指标采集失败不能影响业务消费。

------------------------------------------------------------------------

## Phase 6：动态调度模块

### 目标

在固定并发消费正确运行后，根据队列负载和数据库状态自动调整并发预算。

### 设计原则

Scheduler 不直接处理消息，也不直接执行 SQL。它只采集指标、计算目标并调用
Controller。

建议接口：

``` go
type MetricsCollector interface {
    Collect(ctx context.Context) (*SystemMetrics, error)
}

type ScalingPolicy interface {
    Decide(metrics *SystemMetrics, current int) int
}

type ConcurrencyController interface {
    SetLimit(ctx context.Context, target int) error
}
```

### 输入指标

调度器只依赖 4 个核心指标：

-   queue_ready（来自 QueueInspect）
-   db_limiter_waiters
-   事务 P95 耗时
-   锁等待/死锁计数

PublishRate > AckRate 本质等价于 ready 增长，不单独采集。

### 调度策略（AIMD）

-   没撞墙就慢慢加（加性增长）：队列有积压且 DB 未饱和时，按步长逐步提高并发预算。
-   DB 变慢或等待超阈值就快速收一截（乘性减小）：快速降低并发预算。
-   思路同 TCP 拥塞控制。
-   用事务 P95 或限流器等待时间当饱和信号，比看队列长度可靠。

本阶段不依赖 Prometheus（Phase 7 可选），队列 ready 来自 QueueInspect。

保护规则：

-   DB 延迟升高时禁止扩容。
-   DB 连接等待或锁等待恶化时降低并发预算。
-   使用扩容/缩容不同阈值，避免抖动。
-   设置 Min、Max、Step、Cooldown。
-   监控数据过期或采集失败时不做激进扩容。
-   Scheduler 重启后从安全初始值开始，不能盲目沿用不可信状态。

### 初始参数仅供压测

  参数                              示例
  ------------------------------- ------
  Min concurrency                      2
  Initial concurrency                 10
  Max concurrency                     30
  Scale up step                       +2
  Scale down step                     -1
  Evaluation interval                10s
  Scale up consecutive checks          3
  Scale down consecutive checks        6
  Cooldown                           30s

所有参数都必须由真实压测和 MySQL 容量验证后调整。

### 物理上限

-   并发 ≤ 分区数。
-   并发 ≤ 活跃 business_id 数。
-   单个热点 business_id 吞吐上限 = 1 ÷ 单条事务耗时，加并发无效。

### 验收标准

-   Scheduler 可以根据模拟指标输出目标并发。
-   扩容和缩容均有防抖。
-   DB 过载时不会继续扩容。
-   调度目标不会超过 Min/Max。
-   SetLimit 不会破坏正在执行的事务。
-   缩容只影响后续可获得的执行许可，不强制终止正在运行的事务。

------------------------------------------------------------------------

## Phase 7：Prometheus / Grafana 集成（可选）

本阶段用于看板与长期趋势，不阻塞 Phase 6 调度上线。

### 目标

使用 RabbitMQ Prometheus Plugin 和 Prometheus 作为队列指标的可视化与长期趋势来源。

### 设计

``` text
RabbitMQ Prometheus Plugin
          |
       /metrics
          |
      Prometheus
          |
   Prometheus HTTP API
          |
  Grafana / Go Collector（可选）
```

注意：

-   RabbitMQ Plugin 暴露指标。
-   Prometheus 定期 scrape。
-   Prometheus HTTP API 仅用于看板与长期趋势查询，调度器不依赖它。
-   Grafana 展示监控。
-   RabbitMQ 实际指标名称和 Label 取决于版本及启用的指标分组，必须以实际
    `/metrics` 输出为准。
-   Prometheus 指标查询失败时不能把缺失值当成零。

### 验收标准

-   Prometheus 能抓取 RabbitMQ。
-   Go Collector 能查询需要的指标。
-   指标映射有单元测试。
-   指标缺失、超时、过期时有安全降级策略。
-   Grafana 能展示 Ready、Unacked、Publish Rate、Ack Rate、DB Latency
    和并发数。

------------------------------------------------------------------------

## Phase 8：压测、故障测试、切流上线与生产准备

### 压测场景

1.  稳定低流量。
2.  短时突发流量。
3.  持续高流量。
4.  百万级积压回放。
5.  单个 BusinessID 热点消息（预期单热点 key 吞吐受 1 ÷ 单条事务耗时约束，用于验证调度不为其浪费并发）。
6.  多个 BusinessID 均匀分布。
7.  MySQL 延迟升高。
8.  MySQL 连接池耗尽。
9.  RabbitMQ 断连。
10. Consumer 在 Commit 后、ACK 前崩溃。
11. 消息重复投递。
12. 消息处理死锁或失败。
13. 进程优雅退出。

### 对比数据

-   原 PHP Consumer 吞吐量。
-   Go 固定并发吞吐量。
-   Go 分区并发吞吐量。
-   Go 动态调度吞吐量。

必须同时比较：

-   messages/sec
-   P50 / P95 / P99 processing latency
-   DB transaction latency
-   CPU / Memory
-   RabbitMQ Ready / Unacked
-   retry / redelivery rate
-   MySQL connections / lock waits
-   错误率和数据一致性

不能只以每秒消费条数作为唯一指标。

### 切流上线方案

-   上线 = Supervisor 停 PHP 消费者进程 → 启动 Go 消费进程。
-   回滚反之。
-   禁止 PHP 与 Go 同时消费同一队列，否则同一 `business_id` 消息穿插执行直接破序。
-   Supervisor 配置检查项：
    -   `stopsignal=TERM`
    -   `stopwaitsecs` 大于优雅退出截止时间（默认 10 秒，建议改 15-30 秒）
    -   `autorestart=unexpected`
    -   `numprocs=1`（防止误开多实例破序）

### 断线重连验证

断开 RabbitMQ 连接观察未 ACK 消息重投，确认同一 `business_id` 不乱序。

------------------------------------------------------------------------

# 8. 关键接口设计参考

以下接口用于统一模块边界，具体实现可根据测试结果调整。

``` go
type MessageHandler interface {
    Handle(ctx context.Context, msg Message) error
}

type Router interface {
    Route(msg Message) (partitionID int, err error)
}

type PartitionExecutor interface {
    // 内部为容量 = prefetch 的有界 channel。
    Submit(ctx context.Context, delivery Delivery, msg Message) error
    Stats() PartitionStats
    Shutdown(ctx context.Context) error
}

type DBLimiter interface {
    Acquire(ctx context.Context) error
    Release()
    // 调大立即生效；调小从空闲许可中收回，等在途事务结束后生效，不打断正在运行的事务。
    SetLimit(limit int) error
    Stats() DBLimiterStats
}

type AckManager interface {
    Ack(delivery Delivery) error
    Nack(delivery Delivery, requeue bool) error
}

type Scheduler interface {
    Start(ctx context.Context) error
    Stop(ctx context.Context) error
}
```

注意：真实实现必须考虑 Delivery 所属 Channel、Delivery Tag 生命周期和
ACK 操作的串行化。接口中的 Delivery 是概念封装，不要求直接暴露
amqp091-go 的原始类型。

------------------------------------------------------------------------

# 9. 重要风险与必须遵守的约束

## 9.1 顺序风险

-   Hash 分区只能保证相同 key 进入相同分区。
-   必须保证 Dispatcher 按预期顺序提交消息。
-   多个 RabbitMQ Consumer 或多个实例可能改变实际到达顺序。
-   同一个分区串行会造成分区内不同业务 ID 的队头阻塞。
-   连接/channel 断开时 RabbitMQ 重投未 ACK 消息，若不丢弃旧管道内存中的消息，会与重投消息交错导致同一 `business_id` 乱序（见 2.6）。
-   单个热点 `business_id` 的吞吐上限 = 1 ÷ 单条事务耗时，加并发无效。
-   若要求严格业务顺序，生产端需要提供业务序号；V1 不含 `Sequence`。
-   不允许在前序消息失败时擅自执行后续消息。

## 9.2 ACK 风险

-   不能在消息进入内存缓冲区时 ACK。
-   不能在数据库 Commit 之前 ACK。
-   ACK Manager 必须正确处理 Channel 关闭。
-   amqp091-go 的 Channel 不是并发安全的，ACK 必须由单个 goroutine 串行写。
-   不要让多个 goroutine 随意并发操作同一 AMQP Channel。
-   进程退出时要处理未 ACK Delivery。

## 9.3 内存风险

-   所有 Channel 和分区缓冲必须有容量上限。
-   prefetch 是唯一在途预算：分区 channel 容量 = prefetch，总未 ACK 数 ≤ prefetch。
-   不允许无限创建 Goroutine 等待 DB Limiter。
-   大 Payload 要评估内存占用。

## 9.4 数据库风险

-   每条消息的多条 SQL 必须使用同一个事务。
-   幂等记录应与业务更新处于同一事务。
-   不要把一个分区 channel 中的多条消息合并成一个大事务。
-   关注热点业务 ID 和 MySQL 行锁竞争。
-   连接池大小不等于安全事务并发。
-   会话级 `innodb_lock_wait_timeout` 调短（如 3 秒）。
-   每条消息带 context 超时，超时会中断查询。
-   幂等表需要清理方案（按天分区或定时删除），并固定加锁顺序（先插 inbox 再改业务行）。
-   MySQL 饱和后加并发只会恶化延迟与死锁。
-   可选把消费者会话隔离级别改为 `READ COMMITTED` 减少间隙锁死锁，改后压测验证业务语义。

## 9.5 多实例风险

V1 建议单实例运行，Supervisor 守护进程即可。

未来多实例部署时必须设计：

-   分区所有权。
-   同一 BusinessID 在同一时刻只能由一个实例执行。
-   实例故障后的分区接管。
-   正在处理的消息如何恢复。
-   RabbitMQ 多 Consumer 的顺序语义。
-   全局 DB 并发预算。

不能仅仅把单进程程序启动两份，就宣称具备跨实例顺序保障。

## 9.6 切流风险

-   PHP 与 Go 同时消费同一队列会破序。
-   停 PHP 启 Go，回滚反之。
-   Supervisor `numprocs=1`、`stopsignal=TERM`、`stopwaitsecs` > 优雅退出截止时间。

------------------------------------------------------------------------

# 10. AI 编程工具协作规范

本节是交给 Cursor / Codex / 其他 AI 编程工具执行时必须遵守的开发规则。

## 10.1 全局指令

每次开始任务前，AI 必须先阅读：

1.  本文档。
2.  `docs/MESSAGE_CONTRACT.md`。
3.  当前已实现的代码和测试。
4.  当前阶段的验收标准。

AI 不得跳过阶段直接实现后续模块。

## 10.2 每次只实现一个阶段或一个可验收子任务

每次任务必须输出：

-   本次目标。
-   将修改/新增的文件。
-   设计方案。
-   实现代码。
-   单元测试。
-   必要的集成测试。
-   执行的验证命令。
-   测试结果。
-   已知风险和未完成项。

不允许一次性生成整个项目所有模块。

## 10.3 代码质量规则

-   遵循 Go 官方格式，使用 `gofmt`。
-   公共类型和方法写清晰注释。
-   错误必须显式处理，禁止无理由忽略。
-   Context 从入口向下传递。
-   不要使用全局可变状态管理分区执行器或 Scheduler。
-   不要用 `time.Sleep` 代替可靠同步。
-   不要为了抽象而抽象。
-   优先使用标准库，新增依赖前说明原因。
-   并发代码必须考虑 race、退出和资源释放。
-   每个模块应有独立测试。
-   业务层不能直接 ACK RabbitMQ。
-   Repository 不应承担消息调度职责。
-   不要在事务之外执行本应属于事务的 SQL。

## 10.4 每阶段完成后的验证命令

``` bash
gofmt -w .
go test ./...
go test -race ./...
go vet ./...
```

对于有真实依赖的阶段，还应运行集成测试，并记录 RabbitMQ / MySQL
版本和配置。

## 10.5 AI 不确定时的处理规则

如果 AI 不清楚以下内容，必须先提问，不得猜测：

-   真实 RabbitMQ Queue 名称和 VHost。
-   PHP 生产者消息 JSON 格式。
-   `business_id` 的字段路径和类型。
-   是否有业务序号。
-   每条消息对应的实际 SQL 业务流程。
-   失败消息的业务处置规则。
-   是否允许重复投递。
-   MySQL 版本、表结构和索引。
-   现有项目是否使用 GORM。
-   是否有多实例部署要求。

------------------------------------------------------------------------

# 11. 推荐开发执行顺序清单

建议按以下顺序逐项完成：

-   [ ] Phase 0：项目骨架、配置和消息契约
-   [ ] Phase 1：RabbitMQ 单消费者与 Manual ACK
-   [ ] Phase 2：business_id 分区与顺序消费（有界 channel）
-   [ ] Phase 3：MySQL 事务、幂等和失败恢复
-   [ ] Phase 4：全局 DB Limiter 与背压
-   [ ] Phase 5：监控与指标采集
-   [ ] Phase 6：动态调度模块（AIMD）
-   [ ] Phase 7：Prometheus / Grafana 集成（可选）
-   [ ] Phase 8：压测、故障测试、切流上线与生产准备

每完成一个 Phase，先通过验收，再进入下一个
Phase。若发现基础阶段的设计问题，应先修复基础模块，不要通过后续模块绕过问题。

------------------------------------------------------------------------

# 12. 给 AI 编程工具的首轮任务提示词

可以将下面内容复制给外部 AI 编辑器：

> 请先完整阅读项目根目录中的 `docs/DESIGN.md` 和
> `docs/DEVELOPMENT_PLAN.md`。
>
> 当前只执行 Phase 0，不允许提前实现 RabbitMQ Consumer、分区执行器、数据库事务或 Scheduler。
>
> 请先检查当前工作区是否已有项目代码。如果已有代码，先分析现状，不要覆盖或删除现有实现。
>
> 按 Phase 0 的目标建立 Go 项目骨架、配置加载、配置校验、结构化日志和
> Message 基础模型。
>
> 实现前先给出文件变更计划；完成后补充单元测试，并执行
> `gofmt`、`go test ./...` 和 `go vet ./...`。
>
> 最后输出： 1. 已实现的功能。 2. 新增和修改的文件。 3. 测试命令及结果。
> 4. 尚未完成的内容。 5. 是否满足 Phase 0 验收标准。
>
> 不要自动进入 Phase 1，等待我确认后再继续。

------------------------------------------------------------------------

# 13. 项目最终交付标准

项目达到可用于实际业务试运行的标准，至少应满足：

1.  能稳定连接 RabbitMQ 并消费目标 Queue。
2.  能支持固定并发和按业务 ID 分区。
3.  相同业务 ID 的消息不会并行越序（含断线重连场景）。
4.  不同业务 ID 可以并发。
5.  分区缓冲有界且不存在数据丢失。
6.  MySQL 多 SQL 事务具备原子性。
7.  消息重复投递具备幂等保护。
8.  Commit 成功后才 ACK。
9.  失败消息有明确重试和死信流程。
10. MySQL 并发受全局限制。
11. Scheduler 可以安全调节并发预算。
12. 关键运行指标可观测。
13. 具备优雅退出、连接恢复和故障测试。
14. 压测结果证明相对原 PHP 消费端有可量化收益。
15. 在生产试运行前完成消息顺序和数据一致性验证。
16. 切流方案明确：同一队列同一时刻只有一个消费者进程。

------------------------------------------------------------------------

# 14. 设计结论

本项目不是简单地将 PHP 消费进程替换成 Go
Goroutine，而是逐步构建一个可复用的高并发消息消费框架。

核心设计路径：

``` text
RabbitMQ 基础消费
       |
business_id 分区顺序消费（有界 channel）
       |
MySQL 事务与幂等
       |
全局数据库并发限制
       |
指标采集
       |
动态调度（AIMD）
       |
压测与切流上线
       |
Prometheus 可观测性（可选）
```

最重要的工程原则：

**先保证消息不丢、事务正确、业务顺序正确，再追求吞吐量；先让并发能力可控，再让并发能力自动变化。**
