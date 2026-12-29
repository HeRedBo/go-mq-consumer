package observability

import (
	"bytes"
	"strings"
	"testing"
)

func TestNewLoggerValidLevelAndFormat(t *testing.T) {
	tests := []struct {
		name       string
		level      string
		format     string
		wantMarker string
	}{
		{name: "debug text", level: "debug", format: "text", wantMarker: "msg=hello"},
		{name: "info text", level: "info", format: "text", wantMarker: "msg=hello"},
		{name: "warn text", level: "warn", format: "text", wantMarker: "msg=hello"},
		{name: "error text", level: "error", format: "text", wantMarker: "msg=hello"},
		{name: "debug json", level: "debug", format: "json", wantMarker: `"msg":"hello"`},
		{name: "info json", level: "info", format: "json", wantMarker: `"msg":"hello"`},
		{name: "uppercase level", level: "INFO", format: "text", wantMarker: "msg=hello"},
		{name: "mixed case level", level: "WaRn", format: "json", wantMarker: `"msg":"hello"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger, err := NewLogger(tt.level, tt.format, &buf)
			if err != nil {
				t.Fatalf("NewLogger(%q, %q) error = %v", tt.level, tt.format, err)
			}

			logger.Error("hello")

			out := buf.String()
			if !strings.Contains(out, "hello") || !strings.Contains(out, tt.wantMarker) {
				t.Errorf("log output = %q, want it to contain %q", out, tt.wantMarker)
			}
		})
	}
}

func TestNewLoggerInvalidLevel(t *testing.T) {
	for _, level := range []string{"", "trace"} {
		t.Run("level="+level, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := NewLogger(level, "text", &buf)
			if err == nil {
				t.Fatalf("NewLogger(%q, %q) error = nil, want error", level, "text")
			}
			if !strings.Contains(err.Error(), "log level") {
				t.Errorf("NewLogger() error = %q, want it to mention log level", err)
			}
		})
	}
}

func TestNewLoggerInvalidFormat(t *testing.T) {
	for _, format := range []string{"", "xml"} {
		t.Run("format="+format, func(t *testing.T) {
			var buf bytes.Buffer
			_, err := NewLogger("info", format, &buf)
			if err == nil {
				t.Fatalf("NewLogger(%q, %q) error = nil, want error", "info", format)
			}
			if !strings.Contains(err.Error(), "log format") {
				t.Errorf("NewLogger() error = %q, want it to mention log format", err)
			}
		})
	}
}
