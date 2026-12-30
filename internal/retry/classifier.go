// Package retry 提供失败错误分类、重试退避策略与 DLQ 发布器。
package retry

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"

	gomysql "github.com/go-sql-driver/mysql"
)

// ErrorClass 表示失败错误分类。
type ErrorClass string

const (
	// ErrorClassTransient 表示可原地重试的瞬时错误（死锁、锁等待超时、连接类错误）。
	ErrorClassTransient ErrorClass = "transient"
	// ErrorClassPermanent 表示不可重试的永久错误（如约束冲突、context 结束、业务解析错误）。
	ErrorClassPermanent ErrorClass = "permanent"
)

// String 返回错误分类字符串，用于日志与 DLQ header。
func (c ErrorClass) String() string {
	return string(c)
}

// Classify 将错误分类为 transient 或 permanent。
//
// transient：MySQL 死锁 1213、锁等待超时 1205、驱动断连类错误（driver.ErrBadConn、
// mysql.ErrInvalidConn、io.EOF、net.Error 等，wrapped 后同样可识别）。
// permanent：其余错误，包括 context canceled/deadline exceeded、1062 等。
func Classify(err error) ErrorClass {
	if err == nil {
		return ErrorClassPermanent
	}

	// context.DeadlineExceeded 实现 net.Error，必须先于 net.Error 判断，归为非瞬时。
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ErrorClassPermanent
	}

	var mysqlErr *gomysql.MySQLError
	if errors.As(err, &mysqlErr) {
		switch mysqlErr.Number {
		case 1213, 1205:
			return ErrorClassTransient
		default:
			return ErrorClassPermanent
		}
	}

	if errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, gomysql.ErrInvalidConn) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrorClassTransient
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return ErrorClassTransient
	}

	return ErrorClassPermanent
}
