package repository

import (
	"strings"
	"testing"
)

func TestRedactRemovesDSNAndPassword(t *testing.T) {
	dsn := "root:super-secret-password@tcp(127.0.0.1:3306)/go_mq_consumer?charset=utf8mb4"
	message := "connect failed for " + dsn + " using password super-secret-password"

	got := redact(dsn, message)
	if strings.Contains(got, dsn) || strings.Contains(got, "super-secret-password") {
		t.Errorf("redact() = %q, must not contain DSN or password", got)
	}
	if !strings.Contains(got, "connect failed") {
		t.Errorf("redact() = %q, want error context preserved", got)
	}
}

func TestCloseNilDB(t *testing.T) {
	if err := Close(nil); err != nil {
		t.Errorf("Close(nil) error = %v, want nil", err)
	}
}
