package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type validOptions struct {
	name            string
	env             string
	shutdownTimeout string
	level           string
	format          string
	host            string
	port            int
	vhost           string
	username        string
	password        string
	queue           string
	dsn             string
	partitionCount  int
	prefetch        int
	messageTimeout  string
}

func defaultOptions() validOptions {
	return validOptions{
		name:            "go-mq-consumer",
		env:             "dev",
		shutdownTimeout: "8s",
		level:           "info",
		format:          "text",
		host:            "127.0.0.1",
		port:            5672,
		vhost:           "/",
		username:        "guest",
		password:        "guest",
		queue:           "example.queue",
		dsn:             "user:password@tcp(127.0.0.1:3306)/go_mq_consumer?charset=utf8mb4&parseTime=true&loc=Local",
		partitionCount:  64,
		prefetch:        200,
		messageTimeout:  "5s",
	}
}

func (o validOptions) yaml() string {
	return fmt.Sprintf(`app:
  name: %q
  env: %q
  shutdown_timeout: %q
log:
  level: %q
  format: %q
rabbitmq:
  host: %q
  port: %d
  vhost: %q
  username: %q
  password: %q
  queue: %q
mysql:
  dsn: %q
consumer:
  partition_count: %d
  prefetch: %d
  message_timeout: %q
`, o.name, o.env, o.shutdownTimeout, o.level, o.format, o.host, o.port, o.vhost, o.username, o.password, o.queue, o.dsn, o.partitionCount, o.prefetch, o.messageTimeout)
}

func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	return path
}

func TestLoadValidConfig(t *testing.T) {
	o := defaultOptions()
	o.name = "test-consumer"
	o.env = "test"
	o.shutdownTimeout = "15s"
	o.queue = "orders.queue"
	o.port = 5673
	o.partitionCount = 32
	o.prefetch = 100
	o.messageTimeout = "3s"

	cfg, err := Load(writeTempConfig(t, o.yaml()))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.App.Name != "test-consumer" || cfg.App.Env != "test" || cfg.App.ShutdownTimeout != "15s" {
		t.Errorf("App = %+v, want name=test-consumer env=test shutdown_timeout=15s", cfg.App)
	}
	if cfg.Log.Level != "info" || cfg.Log.Format != "text" {
		t.Errorf("Log = %+v, want level=info format=text", cfg.Log)
	}
	wantRabbit := RabbitMQConfig{
		Host:     "127.0.0.1",
		Port:     5673,
		VHost:    "/",
		Username: "guest",
		Password: "guest",
		Queue:    "orders.queue",
	}
	if cfg.RabbitMQ != wantRabbit {
		t.Errorf("RabbitMQ = %+v, want %+v", cfg.RabbitMQ, wantRabbit)
	}
	if cfg.MySQL.DSN != o.dsn {
		t.Errorf("MySQL.DSN = %q, want %q", cfg.MySQL.DSN, o.dsn)
	}
	if cfg.Consumer.PartitionCount != 32 || cfg.Consumer.Prefetch != 100 || cfg.Consumer.MessageTimeout != "3s" {
		t.Errorf("Consumer = %+v, want partition_count=32 prefetch=100 message_timeout=3s", cfg.Consumer)
	}
}

func TestLoadAllowsCaseInsensitiveLogLevel(t *testing.T) {
	o := defaultOptions()
	o.level = "WARN"

	if _, err := Load(writeTempConfig(t, o.yaml())); err != nil {
		t.Fatalf("Load() error = %v, want nil", err)
	}
}

func TestLoadMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-exists.yaml")

	_, err := Load(path)
	if err == nil {
		t.Fatal("Load() error = nil, want error")
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("Load() error = %q, want it to contain path %q", err, path)
	}
}

func TestLoadUnknownField(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    string
	}{
		{
			name:    "top level unknown field",
			content: defaultOptions().yaml() + "unexpected: true\n",
			want:    "unexpected",
		},
		{
			name: "nested unknown field",
			content: strings.Replace(
				defaultOptions().yaml(),
				"  env: \"dev\"\n",
				"  env: \"dev\"\n  extra: value\n",
				1,
			),
			want: "extra",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(writeTempConfig(t, tt.content))
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
			if !strings.Contains(err.Error(), tt.want) || !strings.Contains(err.Error(), "not found") {
				t.Errorf("Load() error = %q, want unknown field %q not found", err, tt.want)
			}
		})
	}
}

func TestLoadMissingRequiredFieldsAggregated(t *testing.T) {
	_, err := Load(writeTempConfig(t, "{}\n"))
	if err == nil {
		t.Fatal("Load() error = nil, want error")
	}

	wantErrors := []string{
		"app.name is required",
		"app.shutdown_timeout is required",
		"log.level must be one of debug, info, warn, error",
		"log.format must be text or json",
		"rabbitmq.host is required",
		"rabbitmq.port must be between 1 and 65535",
		"rabbitmq.username is required",
		"rabbitmq.queue is required",
		"mysql.dsn is required",
		"consumer.partition_count must be at least 1",
		"consumer.prefetch must be at least 1",
		"consumer.message_timeout is required",
	}
	for _, want := range wantErrors {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Load() error = %q, want it to contain %q", err, want)
		}
	}
}

func TestLoadInvalidValues(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*validOptions)
		wantErr string
	}{
		{
			name:    "port zero",
			mutate:  func(o *validOptions) { o.port = 0 },
			wantErr: "rabbitmq.port must be between 1 and 65535",
		},
		{
			name:    "port too large",
			mutate:  func(o *validOptions) { o.port = 65536 },
			wantErr: "rabbitmq.port must be between 1 and 65535",
		},
		{
			name:    "prefetch zero",
			mutate:  func(o *validOptions) { o.prefetch = 0 },
			wantErr: "consumer.prefetch must be at least 1",
		},
		{
			name:    "prefetch negative",
			mutate:  func(o *validOptions) { o.prefetch = -1 },
			wantErr: "consumer.prefetch must be at least 1",
		},
		{
			name:    "partition count zero",
			mutate:  func(o *validOptions) { o.partitionCount = 0 },
			wantErr: "consumer.partition_count must be at least 1",
		},
		{
			name:    "partition count negative",
			mutate:  func(o *validOptions) { o.partitionCount = -2 },
			wantErr: "consumer.partition_count must be at least 1",
		},
		{
			name:    "invalid log level",
			mutate:  func(o *validOptions) { o.level = "trace" },
			wantErr: "log.level must be one of debug, info, warn, error",
		},
		{
			name:    "invalid log format",
			mutate:  func(o *validOptions) { o.format = "xml" },
			wantErr: "log.format must be text or json",
		},
		{
			name:    "empty app name",
			mutate:  func(o *validOptions) { o.name = "" },
			wantErr: "app.name is required",
		},
		{
			name:    "invalid shutdown timeout",
			mutate:  func(o *validOptions) { o.shutdownTimeout = "abc" },
			wantErr: "app.shutdown_timeout must be a valid duration",
		},
		{
			name:    "shutdown timeout without unit",
			mutate:  func(o *validOptions) { o.shutdownTimeout = "8" },
			wantErr: "app.shutdown_timeout must be a valid duration",
		},
		{
			name:    "zero shutdown timeout",
			mutate:  func(o *validOptions) { o.shutdownTimeout = "0s" },
			wantErr: "app.shutdown_timeout must be greater than 0",
		},
		{
			name:    "negative shutdown timeout",
			mutate:  func(o *validOptions) { o.shutdownTimeout = "-1s" },
			wantErr: "app.shutdown_timeout must be greater than 0",
		},
		{
			name:    "empty rabbitmq host",
			mutate:  func(o *validOptions) { o.host = "" },
			wantErr: "rabbitmq.host is required",
		},
		{
			name:    "empty rabbitmq username",
			mutate:  func(o *validOptions) { o.username = "" },
			wantErr: "rabbitmq.username is required",
		},
		{
			name:    "empty rabbitmq queue",
			mutate:  func(o *validOptions) { o.queue = "" },
			wantErr: "rabbitmq.queue is required",
		},
		{
			name:    "empty mysql dsn",
			mutate:  func(o *validOptions) { o.dsn = "" },
			wantErr: "mysql.dsn is required",
		},
		{
			name:    "invalid message timeout",
			mutate:  func(o *validOptions) { o.messageTimeout = "abc" },
			wantErr: "consumer.message_timeout must be a valid duration",
		},
		{
			name:    "message timeout without unit",
			mutate:  func(o *validOptions) { o.messageTimeout = "5" },
			wantErr: "consumer.message_timeout must be a valid duration",
		},
		{
			name:    "zero message timeout",
			mutate:  func(o *validOptions) { o.messageTimeout = "0s" },
			wantErr: "consumer.message_timeout must be greater than 0",
		},
		{
			name:    "negative message timeout",
			mutate:  func(o *validOptions) { o.messageTimeout = "-1s" },
			wantErr: "consumer.message_timeout must be greater than 0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := defaultOptions()
			tt.mutate(&o)

			_, err := Load(writeTempConfig(t, o.yaml()))
			if err == nil {
				t.Fatal("Load() error = nil, want error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Load() error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}
