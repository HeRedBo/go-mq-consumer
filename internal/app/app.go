// Package app 负责组装消费端启动入口。
package app

import (
	"context"
	"fmt"
	"io"

	"github.com/HeRedBo/go-mq-consumer/internal/config"
	"github.com/HeRedBo/go-mq-consumer/internal/observability"
)

// Run 加载并校验配置，然后输出启动日志。
// ctx 预留给后续阶段的生命周期控制；stdout 用于日志输出，stderr 用于错误输出。
func Run(ctx context.Context, configPath string, stdout, stderr io.Writer) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return err
	}

	logger, err := observability.NewLogger(cfg.Log.Level, cfg.Log.Format, stdout)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return err
	}

	logger.Info("consumer starting",
		"app", cfg.App.Name,
		"env", cfg.App.Env,
		"queue", cfg.RabbitMQ.Queue,
		"prefetch", cfg.Consumer.Prefetch,
		"partition_count", cfg.Consumer.PartitionCount,
	)

	return nil
}
