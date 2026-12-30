// Package repository 封装 Phase 3 的 MySQL 数据访问（幂等收件箱与订单同步演示表）。
package repository

import (
	"fmt"
	"strings"

	gomysql "github.com/go-sql-driver/mysql"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// Open 使用 DSN 打开 GORM MySQL 连接池。
// GORM logger 设为静默避免 SQL 噪声；返回的错误不包含完整 DSN 或密码。
func Open(dsn string) (*gorm.DB, error) {
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
		Logger: gormlogger.Default.LogMode(gormlogger.Silent),
	})
	if err != nil {
		return nil, fmt.Errorf("open mysql: %s", redact(dsn, err.Error()))
	}
	return db, nil
}

// Close 关闭 GORM 底层的 *sql.DB 连接池。
func Close(db *gorm.DB) error {
	if db == nil {
		return nil
	}
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("get mysql sql.DB: %w", err)
	}
	return sqlDB.Close()
}

// redact 从错误信息中移除完整 DSN 与密码明文，避免日志或退出输出泄露凭据。
func redact(dsn, message string) string {
	if dsn == "" {
		return message
	}
	message = strings.ReplaceAll(message, dsn, "[REDACTED_DSN]")
	if cfg, err := gomysql.ParseDSN(dsn); err == nil && cfg.Passwd != "" {
		message = strings.ReplaceAll(message, cfg.Passwd, "[REDACTED]")
	}
	return message
}
