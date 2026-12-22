package local

import (
	"os"
	"strings"

	"github.com/zeromicro/go-zero/core/logx"
)

const redactedLogMessage = "redacted_log_message"

type safeLogWriter struct {
	inner logx.Writer
}

func NewSafeLogWriter(inner logx.Writer) logx.Writer {
	if inner == nil {
		inner = logx.NewWriter(os.Stdout)
	}
	if _, ok := inner.(*safeLogWriter); ok {
		return inner
	}
	return &safeLogWriter{inner: inner}
}

func InstallSafeLogger() {
	prev := logx.Reset()
	if prev == nil {
		prev = logx.NewWriter(os.Stdout)
	}
	logx.SetWriter(NewSafeLogWriter(prev))
}

func (w *safeLogWriter) Alert(any) {
	w.inner.Alert(redactedLogMessage)
}

func (w *safeLogWriter) Close() error {
	return w.inner.Close()
}

func (w *safeLogWriter) Debug(v any, fields ...logx.LogField) {
	w.inner.Debug(sanitizeMessage(v), filterFields(fields)...)
}

func (w *safeLogWriter) Error(v any, fields ...logx.LogField) {
	w.inner.Error(sanitizeMessage(v), filterFields(fields)...)
}

func (w *safeLogWriter) Info(v any, fields ...logx.LogField) {
	w.inner.Info(sanitizeMessage(v), filterFields(fields)...)
}

func (w *safeLogWriter) Severe(any) {
	w.inner.Severe(redactedLogMessage)
}

func (w *safeLogWriter) Slow(v any, fields ...logx.LogField) {
	w.inner.Slow(sanitizeMessage(v), filterFields(fields)...)
}

func (w *safeLogWriter) Stack(any) {
	w.inner.Error(redactedLogMessage)
}

func (w *safeLogWriter) Stat(v any, fields ...logx.LogField) {
	w.inner.Stat(sanitizeMessage(v), filterFields(fields)...)
}

func sanitizeMessage(v any) string {
	s, ok := v.(string)
	if !ok || len(s) == 0 || len(s) > 80 {
		return redactedLogMessage
	}
	if isSafeShutdownMessage(s) {
		return s
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != ' ' && c != '_' && c != '-' {
			return redactedLogMessage
		}
	}
	return s
}

func isSafeShutdownMessage(s string) bool {
	if middle, ok := strings.CutPrefix(s, "Got signal "); ok {
		if middle, ok = strings.CutSuffix(middle, ", shutting down..."); ok {
			return len(middle) > 0 && safeTokenValue(middle)
		}
	}
	if middle, ok := strings.CutPrefix(s, "Still alive after "); ok {
		if middle, ok = strings.CutSuffix(middle, ", going to force kill the process..."); ok {
			return len(middle) > 0 && len(middle) <= 24 && safeDurationValue(middle)
		}
	}
	return false
}

func safeDurationValue(s string) bool {
	dots := 0
	for i := range len(s) {
		c := s[i]
		if c == '.' {
			dots++
			if dots > 1 {
				return false
			}
			continue
		}
		if (c < '0' || c > '9') && (c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

func filterFields(fields []logx.LogField) []logx.LogField {
	if len(fields) == 0 {
		return nil
	}
	out := make([]logx.LogField, 0, len(fields))
	for _, f := range fields {
		if sanitized, ok := sanitizeField(f); ok {
			out = append(out, sanitized)
		}
	}
	return out
}

func sanitizeField(f logx.LogField) (logx.LogField, bool) {
	switch f.Key {
	case "caller", "duration":
		if s, ok := f.Value.(string); ok && len(s) <= 128 && !strings.ContainsAny(s, "\r\n@?") {
			return f, true
		}
		return logx.LogField{}, false
	case "trace":
		if s, ok := f.Value.(string); ok && isLowerHex(s, 32) {
			return f, true
		}
		return logx.LogField{}, false
	case "span", "op_ref":
		if s, ok := f.Value.(string); ok && isLowerHex(s, 16) {
			return f, true
		}
		return logx.LogField{}, false
	case "context":
		if s, ok := f.Value.(string); ok && (s == "context canceled" || s == "context deadline exceeded") {
			return f, true
		}
		return logx.LogField{}, false
	case "method", "rpc_method":
		if s, ok := f.Value.(string); ok && safePathValue(s, false) {
			return f, true
		}
		return logx.LogField{}, false
	case "route":
		if s, ok := f.Value.(string); ok && safePathValue(s, true) {
			return f, true
		}
		return logx.LogField{}, false
	case "code", "grpc_code", "caller_kind", "access_reason", "op_outcome", "degraded",
		"peer", "phase", "outcome", "cause", "queue", "kind", "reason", "action":
		if s, ok := f.Value.(string); ok && safeTokenValue(s) {
			return f, true
		}
		return logx.LogField{}, false
	case "status", "job_id", "attempt", "max_attempts", "overdue_ms",
		"acquired", "idle", "constructing", "max", "canceled_acquires", "empty_wait_ms":
		if isNumber(f.Value) {
			return f, true
		}
		return logx.LogField{}, false
	case "panic", "write_failed", "exhausted", "truncated":
		if _, ok := f.Value.(bool); ok {
			return f, true
		}
		return logx.LogField{}, false
	default:
		return logx.LogField{}, false
	}
}

func isLowerHex(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func safeTokenValue(s string) bool {
	if len(s) > 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' && c != '-' && c != ' ' {
			return false
		}
	}
	return true
}

func safePathValue(s string, allowColon bool) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') &&
			c != '/' && c != '_' && c != '-' && c != '.' && (!allowColon || c != ':') {
			return false
		}
	}
	return true
}

func isNumber(v any) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	default:
		return false
	}
}
