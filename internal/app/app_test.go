package app

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const validConfig = `app:
  name: app-test
  env: qa
  shutdown_timeout: 8s
log:
  level: info
  format: text
rabbitmq:
  host: 127.0.0.1
  port: 5672
  vhost: /
  username: guest
  password: super-secret-password
  queue: test.queue
mysql:
  dsn: testuser:super-secret-dsn@tcp(127.0.0.1:3306)/testdb
consumer:
  partition_count: 16
  prefetch: 50
  message_timeout: 5s
`

func writeConfigFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}
	return path
}

func TestRunConnectFailure(t *testing.T) {
	path := writeConfigFile(t, strings.Replace(validConfig, "port: 5672", "port: 1", 1))

	var stdout, stderr bytes.Buffer
	err := Run(context.Background(), path, &stdout, &stderr)
	if err == nil {
		t.Fatal("Run() error = nil, want connection error")
	}
	if !strings.Contains(err.Error(), "127.0.0.1:1") {
		t.Errorf("Run() error = %q, want it to contain host:port", err)
	}

	out := stdout.String()
	wantParts := []string{
		"consumer starting",
		"app=app-test",
		"env=qa",
		"queue=test.queue",
		"prefetch=50",
		"partition_count=16",
		"message_timeout=5s",
	}
	for _, want := range wantParts {
		if !strings.Contains(out, want) {
			t.Errorf("stdout = %q, want it to contain %q", out, want)
		}
	}

	for _, secret := range []string{"super-secret-password", "super-secret-dsn"} {
		if strings.Contains(out, secret) || strings.Contains(err.Error(), secret) {
			t.Errorf("output/error = %q / %q, must not contain sensitive value %q", out, err, secret)
		}
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
}

func TestRunMissingConfigFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-exists.yaml")

	var stdout, stderr bytes.Buffer
	err := Run(context.Background(), path, &stdout, &stderr)
	if err == nil {
		t.Fatal("Run() error = nil, want error")
	}
	if !strings.Contains(err.Error(), path) {
		t.Errorf("Run() error = %q, want it to contain path %q", err, path)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty (caller prints returned error)", stderr.String())
	}
}

func TestRunInvalidConfig(t *testing.T) {
	invalidConfig := `app:
  name: app-test
  env: qa
  shutdown_timeout: 8s
log:
  level: info
  format: text
rabbitmq:
  host: 127.0.0.1
  port: 5672
  vhost: /
  username: guest
  password: guest
  queue: ""
mysql:
  dsn: ""
consumer:
  partition_count: 16
  prefetch: 50
  message_timeout: ""
`
	path := writeConfigFile(t, invalidConfig)

	var stdout, stderr bytes.Buffer
	err := Run(context.Background(), path, &stdout, &stderr)
	if err == nil {
		t.Fatal("Run() error = nil, want error")
	}
	for _, want := range []string{"rabbitmq.queue is required", "mysql.dsn is required", "consumer.message_timeout is required"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Run() error = %q, want it to contain %q", err, want)
		}
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty on failure", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty (caller prints returned error)", stderr.String())
	}
}
