package config

import (
	"errors"
	"fmt"
	"strings"
)

// Validate 校验配置中的必填项与取值范围，并一次性汇总所有问题。
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if strings.TrimSpace(c.App.Name) == "" {
		add("app.name is required")
	}

	switch strings.ToLower(c.Log.Level) {
	case "debug", "info", "warn", "error":
	default:
		add("log.level must be one of debug, info, warn, error")
	}

	switch c.Log.Format {
	case "text", "json":
	default:
		add("log.format must be text or json")
	}

	if strings.TrimSpace(c.RabbitMQ.Host) == "" {
		add("rabbitmq.host is required")
	}
	if c.RabbitMQ.Port < 1 || c.RabbitMQ.Port > 65535 {
		add("rabbitmq.port must be between 1 and 65535")
	}
	if strings.TrimSpace(c.RabbitMQ.Username) == "" {
		add("rabbitmq.username is required")
	}
	if strings.TrimSpace(c.RabbitMQ.Queue) == "" {
		add("rabbitmq.queue is required")
	}

	if strings.TrimSpace(c.MySQL.DSN) == "" {
		add("mysql.dsn is required")
	}

	if c.Consumer.PartitionCount < 1 {
		add("consumer.partition_count must be at least 1")
	}
	if c.Consumer.Prefetch < 1 {
		add("consumer.prefetch must be at least 1")
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}
