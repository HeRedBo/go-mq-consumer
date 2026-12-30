package retry

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	gomysql "github.com/go-sql-driver/mysql"
)

type stubNetError struct {
	timeout bool
}

func (e stubNetError) Error() string   { return "stub net error" }
func (e stubNetError) Timeout() bool   { return e.timeout }
func (e stubNetError) Temporary() bool { return true }

func TestClassify(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want ErrorClass
	}{
		{name: "nil", err: nil, want: ErrorClassPermanent},
		{name: "mysql deadlock 1213", err: &gomysql.MySQLError{Number: 1213, Message: "Deadlock found"}, want: ErrorClassTransient},
		{name: "mysql lock wait timeout 1205", err: &gomysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}, want: ErrorClassTransient},
		{name: "wrapped mysql deadlock 1213", err: fmt.Errorf("apply order sync: %w", &gomysql.MySQLError{Number: 1213}), want: ErrorClassTransient},
		{name: "wrapped mysql lock wait timeout 1205", err: fmt.Errorf("update: %w", &gomysql.MySQLError{Number: 1205}), want: ErrorClassTransient},
		{name: "mysql duplicate key 1062", err: &gomysql.MySQLError{Number: 1062, Message: "Duplicate entry"}, want: ErrorClassPermanent},
		{name: "wrapped mysql duplicate key 1062", err: fmt.Errorf("insert: %w", &gomysql.MySQLError{Number: 1062}), want: ErrorClassPermanent},
		{name: "other mysql error", err: &gomysql.MySQLError{Number: 1045, Message: "Access denied"}, want: ErrorClassPermanent},
		{name: "driver bad conn", err: driver.ErrBadConn, want: ErrorClassTransient},
		{name: "wrapped driver bad conn", err: fmt.Errorf("query: %w", driver.ErrBadConn), want: ErrorClassTransient},
		{name: "mysql invalid conn", err: gomysql.ErrInvalidConn, want: ErrorClassTransient},
		{name: "wrapped mysql invalid conn", err: fmt.Errorf("exec: %w", gomysql.ErrInvalidConn), want: ErrorClassTransient},
		{name: "io EOF", err: io.EOF, want: ErrorClassTransient},
		{name: "wrapped io EOF", err: fmt.Errorf("read: %w", io.EOF), want: ErrorClassTransient},
		{name: "io unexpected EOF", err: io.ErrUnexpectedEOF, want: ErrorClassTransient},
		{name: "net error", err: stubNetError{timeout: true}, want: ErrorClassTransient},
		{name: "wrapped net error", err: fmt.Errorf("dial: %w", stubNetError{}), want: ErrorClassTransient},
		{name: "net op error", err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, want: ErrorClassTransient},
		{name: "context deadline exceeded", err: context.DeadlineExceeded, want: ErrorClassPermanent},
		{name: "wrapped context deadline exceeded", err: fmt.Errorf("handle: %w", context.DeadlineExceeded), want: ErrorClassPermanent},
		{name: "context canceled", err: context.Canceled, want: ErrorClassPermanent},
		{name: "wrapped context canceled", err: fmt.Errorf("handle: %w", context.Canceled), want: ErrorClassPermanent},
		{name: "generic error", err: errors.New("invalid payload"), want: ErrorClassPermanent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Classify(tt.err); got != tt.want {
				t.Errorf("Classify(%v) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}
