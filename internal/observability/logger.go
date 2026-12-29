// Package observability 提供项目的可观测性基础设施。
package observability

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
)

// NewLogger 根据级别和格式创建结构化日志器。
// level 大小写不敏感，支持 debug、info、warn、error；format 支持 text、json。
func NewLogger(level, format string, w io.Writer) (*slog.Logger, error) {
	if w == nil {
		return nil, fmt.Errorf("log writer is required")
	}

	slogLevel, err := parseLevel(level)
	if err != nil {
		return nil, err
	}

	opts := &slog.HandlerOptions{Level: slogLevel}
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(w, opts)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	default:
		return nil, fmt.Errorf("unsupported log format %q: must be text or json", format)
	}
}

func parseLevel(level string) (slog.Level, error) {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("unsupported log level %q: must be one of debug, info, warn, error", level)
	}
}
