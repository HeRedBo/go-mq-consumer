// Package app 负责组装消费端启动入口。
package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"gorm.io/gorm"

	"github.com/HeRedBo/go-mq-consumer/internal/config"
	"github.com/HeRedBo/go-mq-consumer/internal/consumer"
	"github.com/HeRedBo/go-mq-consumer/internal/handler"
	"github.com/HeRedBo/go-mq-consumer/internal/observability"
	"github.com/HeRedBo/go-mq-consumer/internal/rabbitmq"
	"github.com/HeRedBo/go-mq-consumer/internal/repository"
)

// Run 加载配置、连接 RabbitMQ 并启动按 business_id 分区的消费循环。
// ctx 取消时消费者优雅退出；stdout 用于日志输出，stderr 保留给调用方输出返回的错误。
func Run(ctx context.Context, configPath string, stdout, stderr io.Writer) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}

	logger, err := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, stdout)
	if err != nil {
		return err
	}

	shutdownTimeout, err := time.ParseDuration(cfg.App.ShutdownTimeout)
	if err != nil {
		logger.Error("invalid app.shutdown_timeout", "error", err)
		return fmt.Errorf("parse app.shutdown_timeout: %w", err)
	}
	messageTimeout, err := time.ParseDuration(cfg.Consumer.MessageTimeout)
	if err != nil {
		logger.Error("invalid consumer.message_timeout", "error", err)
		return fmt.Errorf("parse consumer.message_timeout: %w", err)
	}

	logger.Info("consumer starting",
		"app", cfg.App.Name,
		"env", cfg.App.Env,
		"queue", cfg.RabbitMQ.Queue,
		"prefetch", cfg.Consumer.Prefetch,
		"partition_count", cfg.Consumer.PartitionCount,
		"message_timeout", cfg.Consumer.MessageTimeout,
	)

	conn, err := rabbitmq.Connect(cfg.RabbitMQ)
	if err != nil {
		logger.Error("failed to connect rabbitmq", "error", err)
		return err
	}

	ch, err := conn.Channel()
	if err != nil {
		logger.Error("failed to open rabbitmq channel", "error", err)
		closeConnection(conn, logger)
		return fmt.Errorf("open rabbitmq channel: %w", err)
	}

	if err := rabbitmq.DeclareQueues(ch, cfg.RabbitMQ.Queue); err != nil {
		logger.Error("failed to declare queues", "queue", cfg.RabbitMQ.Queue, "error", err)
		closeChannel(ch, logger)
		closeConnection(conn, logger)
		return err
	}

	db, err := repository.Open(cfg.MySQL.DSN)
	if err != nil {
		logger.Error("failed to connect mysql", "error", err)
		closeChannel(ch, logger)
		closeConnection(conn, logger)
		return err
	}

	repo := repository.NewOrderRepository()
	h := handler.NewOrderSyncHandler(db, repo, logger)
	c, err := consumer.New(consumer.Options{
		Channel:         ch,
		Connection:      conn,
		Queue:           cfg.RabbitMQ.Queue,
		PartitionCount:  cfg.Consumer.PartitionCount,
		Prefetch:        cfg.Consumer.Prefetch,
		MessageTimeout:  messageTimeout,
		ShutdownTimeout: shutdownTimeout,
		Logger:          logger,
		Handler:         h,
	})
	if err != nil {
		logger.Error("failed to create consumer", "error", err)
		closeDB(db, logger)
		closeChannel(ch, logger)
		closeConnection(conn, logger)
		return err
	}

	runErr := c.Run(ctx)
	if runErr != nil {
		logger.Error("consumer stopped with error", "error", runErr)
	} else {
		logger.Info("consumer stopped")
	}

	closeDB(db, logger)
	closeChannel(ch, logger)
	closeConnection(conn, logger)

	return runErr
}

func closeDB(db *gorm.DB, logger *slog.Logger) {
	if err := repository.Close(db); err != nil {
		logger.Warn("failed to close mysql", "error", err)
	}
}

func closeChannel(ch *amqp.Channel, logger *slog.Logger) {
	if err := ch.Close(); err != nil {
		logger.Warn("failed to close rabbitmq channel", "error", err)
	}
}

func closeConnection(conn *amqp.Connection, logger *slog.Logger) {
	if err := conn.Close(); err != nil {
		logger.Warn("failed to close rabbitmq connection", "error", err)
	}
}
