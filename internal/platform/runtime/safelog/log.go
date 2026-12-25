package safelog

import (
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
)

const redactedLogMessage = "redacted_log_message"

type overrideEntry struct {
	writer logx.Writer
}

var (
	installMu sync.Mutex
	overrides []*overrideEntry
)

func activeOverrideLocked() logx.Writer {
	if len(overrides) == 0 {
		return nil
	}
	return overrides[len(overrides)-1].writer
}

type safeLogWriter struct {
	inner logx.Writer
}

func NewWriter(inner logx.Writer) logx.Writer {
	if inner == nil {
		inner = logx.NewWriter(os.Stdout)
	}
	if _, ok := inner.(*safeLogWriter); ok {
		return inner
	}
	return &safeLogWriter{inner: inner}
}

func Install() {
	installMu.Lock()
	defer installMu.Unlock()
	if top := activeOverrideLocked(); top != nil {
		logx.SetWriter(top)
		return
	}
	logx.SetWriter(NewWriter(logx.NewWriter(os.Stdout)))
}

func InstallStderr() {
	installMu.Lock()
	defer installMu.Unlock()
	if top := activeOverrideLocked(); top != nil {
		logx.SetWriter(top)
		return
	}
	logx.SetWriter(NewWriter(logx.NewWriter(os.Stderr)))
}

func InstallWriter(out io.Writer) func() {
	if out == nil {
		out = io.Discard
	}
	next := NewWriter(logx.NewWriter(out))
	entry := &overrideEntry{writer: next}
	installMu.Lock()
	overrides = append(overrides, entry)
	logx.SetWriter(next)
	installMu.Unlock()
	return sync.OnceFunc(func() {
		installMu.Lock()
		defer installMu.Unlock()
		idx := slices.Index(overrides, entry)
		if idx < 0 {
			return
		}
		wasTop := idx == len(overrides)-1
		overrides = slices.Delete(overrides, idx, idx+1)
		if !wasTop {
			return
		}
		if top := activeOverrideLocked(); top != nil {
			logx.SetWriter(top)
			return
		}
		logx.SetWriter(NewWriter(logx.NewWriter(os.Stdout)))
	})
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
	if !ok || s == "" || len(s) > 80 {
		return redactedLogMessage
	}
	if isSafeShutdownMessage(s) || safeMessageValue(s) {
		return s
	}
	return redactedLogMessage
}

func isSafeShutdownMessage(s string) bool {
	if middle, ok := strings.CutPrefix(s, "Got signal "); ok {
		if middle, ok = strings.CutSuffix(middle, ", shutting down..."); ok {
			return safeSignalValue(middle)
		}
	}
	if middle, ok := strings.CutPrefix(s, "Still alive after "); ok {
		if middle, ok = strings.CutSuffix(middle, ", going to force kill the process..."); ok {
			return middle != "" && len(middle) <= 24 && safeShutdownDurationValue(middle)
		}
	}
	return false
}

func safeShutdownDurationValue(s string) bool {
	d, err := time.ParseDuration(s)
	return err == nil && d > 0 && d.String() == s
}

func safeDurationFieldValue(s string) bool {
	if s == "" || len(s) > 32 || !isDigit(s[0]) {
		return false
	}
	last := s[len(s)-1]
	if last != 's' && last != 'm' && last != 'h' {
		return false
	}
	for i := range len(s) {
		if s[i] == '.' && (i == 0 || i+1 >= len(s) || !isDigit(s[i-1]) || !isDigit(s[i+1])) {
			return false
		}
	}
	d, err := time.ParseDuration(s)
	return err == nil && d >= 0
}

func safeCallerValue(s string) bool {
	if s == "" || len(s) > 128 || strings.Contains(s, "..") {
		return false
	}
	file, line, ok := strings.Cut(s, ":")
	if !ok || !strings.HasSuffix(file, ".go") || !isPositiveDigits(line, 10) || !strings.ContainsRune(file, '/') {
		return false
	}
	for seg := range strings.SplitSeq(file, "/") {
		if seg == "" || seg[0] == '.' {
			return false
		}
		for i := range len(seg) {
			c := seg[i]
			if !isAlphaNum(c) && c != '_' && c != '-' && c != '.' {
				return false
			}
		}
	}
	return true
}

func safeMessageValue(s string) bool {
	return isDelimitedLower(s, 80, " _")
}

func safeSignalValue(s string) bool {
	if s == "" || len(s) > 32 {
		return false
	}
	if isPositiveDigits(s, 2) {
		return true
	}
	if len(s) >= 2 && s[len(s)-2] == ' ' && (s[len(s)-1] == '1' || s[len(s)-1] == '2') {
		s = s[:len(s)-2]
	}
	return isDelimitedLower(s, 32, " ")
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
		if s, ok := f.Value.(string); ok && sanitizeStringField(f.Key, s) {
			return f, true
		}
		return logx.LogField{}, false
	}
}

func sanitizeStringField(key, s string) bool {
	switch key {
	case "caller":
		return safeCallerValue(s)
	case "duration":
		return safeDurationFieldValue(s)
	case "trace":
		return isLowerHex(s, 32)
	case "span", "op_ref":
		return isLowerHex(s, 16)
	case "context":
		return s == "context canceled" || s == "context deadline exceeded"
	case "method", "rpc_method":
		return safePathValue(s, false)
	case "route":
		return safePathValue(s, true)
	case "grpc_code":
		return isGRPCCode(s)
	case "code":
		return isLowerSnake(s) || isGRPCCode(s)
	case "cause":
		return isLowerSnake(s) || isSQLState(s)
	case "kind":
		return safeVersionedSnake(s)
	case "reason":
		return isLowerSnake(s) || s == "context canceled" || s == "context deadline exceeded"
	case "caller_kind", "access_reason", "op_outcome", "degraded",
		"peer", "phase", "outcome", "queue", "action":
		return isLowerSnake(s)
	default:
		return false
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

func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

func isAlphaNum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || isDigit(c)
}

func isPositiveDigits(s string, maxLen int) bool {
	if s == "" || len(s) > maxLen || s[0] < '1' || s[0] > '9' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !isDigit(s[i]) {
			return false
		}
	}
	return true
}

func isDelimitedLower(s string, maxLen int, seps string) bool {
	if s == "" || len(s) > maxLen {
		return false
	}
	prevSep := true
	for i := range len(s) {
		c := s[i]
		if strings.IndexByte(seps, c) >= 0 {
			if prevSep {
				return false
			}
			prevSep = true
			continue
		}
		if c < 'a' || c > 'z' {
			return false
		}
		prevSep = false
	}
	return !prevSep
}

func isLowerSnake(s string) bool {
	return isDelimitedLower(s, 64, "_")
}

func safeVersionedSnake(s string) bool {
	if isLowerSnake(s) {
		return true
	}
	if len(s) > 64 {
		return false
	}
	idx := strings.LastIndex(s, "_v")
	if idx <= 0 || idx+2 >= len(s) {
		return false
	}
	return isLowerSnake(s[:idx]) && isPositiveDigits(s[idx+2:], 3)
}

func isGRPCCode(s string) bool {
	switch s {
	case "OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded",
		"NotFound", "AlreadyExists", "PermissionDenied", "ResourceExhausted",
		"FailedPrecondition", "Aborted", "OutOfRange", "Unimplemented",
		"Internal", "Unavailable", "DataLoss", "Unauthenticated":
		return true
	default:
		return false
	}
}

func isSQLState(s string) bool {
	if len(s) != 5 {
		return false
	}
	digits := 0
	for i := range len(s) {
		c := s[i]
		if isDigit(c) {
			digits++
			continue
		}
		if c < 'A' || c > 'Z' {
			return false
		}
	}
	return digits >= 2
}

func safePathValue(s string, allowColon bool) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !isAlphaNum(c) && c != '/' && c != '_' && c != '-' && c != '.' && (!allowColon || c != ':') {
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
