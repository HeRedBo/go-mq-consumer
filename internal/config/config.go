// Package config 负责加载并校验消费端配置。
package config

import (
	"errors"
	"fmt"
	"io"
	"os"

	"gopkg.in/yaml.v3"
)

// Config 是消费端完整配置。
type Config struct {
	App      AppConfig      `yaml:"app"`
	Log      LogConfig      `yaml:"log"`
	RabbitMQ RabbitMQConfig `yaml:"rabbitmq"`
	MySQL    MySQLConfig    `yaml:"mysql"`
	Consumer ConsumerConfig `yaml:"consumer"`
}

// AppConfig 是应用基础信息配置。
type AppConfig struct {
	Name string `yaml:"name"`
	Env  string `yaml:"env"`
	// ShutdownTimeout 是优雅退出截止时间，格式为 Go duration（如 8s）。
	ShutdownTimeout string `yaml:"shutdown_timeout"`
}

// LogConfig 是日志配置。
type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

// RabbitMQConfig 是 RabbitMQ 连接与队列配置。
type RabbitMQConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	VHost    string `yaml:"vhost"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	Queue    string `yaml:"queue"`
}

// MySQLConfig 是 MySQL 连接配置。
type MySQLConfig struct {
	DSN string `yaml:"dsn"`
}

// ConsumerConfig 是消费端基础配置。
type ConsumerConfig struct {
	PartitionCount int `yaml:"partition_count"`
	Prefetch       int `yaml:"prefetch"`
	// MessageTimeout 是单条消息处理总超时，格式为 Go duration（如 5s）。
	MessageTimeout string `yaml:"message_timeout"`
}

// Load 从 path 读取 YAML 配置并执行校验。
// 未知字段会被视为错误；校验失败时会一次性返回全部问题（不含敏感配置值）。
func Load(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open config %q: %w", path, err)
	}
	defer file.Close()

	decoder := yaml.NewDecoder(file)
	decoder.KnownFields(true)

	var cfg Config
	if err := decoder.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("decode config %q: %w", path, err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config %q is invalid: %w", path, err)
	}

	return &cfg, nil
}
