package local_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"log/slog"
	"math"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync"
	"testing"
	"testing/slogtest"

	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/correlation"
)

type redactedSecret struct {
	Raw string
}

func (redactedSecret) LogValue() slog.Value {
	return slog.StringValue("[redacted]")
}

type redactedPointerSecret struct {
	Raw string
}

func (*redactedPointerSecret) LogValue() slog.Value {
	return slog.StringValue("[redacted]")
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func parseJSONLines(t *testing.T, raw []byte) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for line := range bytes.Lines(raw) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal(trimmed, &entry); err != nil {
			t.Fatalf("unmarshal log line %q: %v", trimmed, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func TestHandlerPassesSlogtest(t *testing.T) {
	var buf bytes.Buffer
	err := slogtest.TestHandler(correlation.NewHandler(&buf), func() []map[string]any {
		return parseJSONLines(t, buf.Bytes())
	})
	if err != nil {
		t.Fatalf("slogtest.TestHandler failed: %v", err)
	}
}

func TestLoggerRedactsSecretsAndCorrelatesContext(t *testing.T) {
	t.Run("nil_writer_discards_without_panic", func(t *testing.T) {
		logger := local.NewLogger(nil)
		logger.InfoContext(t.Context(), "discarded", slog.String("invoice_id", "inv-0"))
	})

	t.Run("domain_fields_preserved_and_debug_filtered", func(t *testing.T) {
		var buf bytes.Buffer
		logger := local.NewLogger(&buf)
		logger.DebugContext(t.Context(), "ignored_debug", slog.String("invoice_id", "inv-debug"))
		logger.InfoContext(t.Context(), "invoice_created",
			slog.String("invoice_id", "inv-123"),
			slog.String("tenant_plan", "enterprise"),
			slog.Int("line_items", 4),
			slog.Bool("autopay", true),
		)

		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 1 {
			t.Fatalf("got %d log lines, want 1: %s", len(entries), buf.String())
		}
		entry := entries[0]
		if entry["level"] != "INFO" || entry["msg"] != "invoice_created" ||
			entry["invoice_id"] != "inv-123" || entry["tenant_plan"] != "enterprise" ||
			entry["line_items"] != float64(4) || entry["autopay"] != true {
			t.Fatalf("unexpected log entry: %v", entry)
		}
	})

	t.Run("sensitive_keys_redacted_across_top_level_with_attrs_and_groups", func(t *testing.T) {
		const canary = "canary-secret-998877"
		sensitiveKeys := []string{
			"authorization",
			"Authorization",
			"cookie",
			"set-cookie",
			"Set_Cookie",
			"token",
			"access_token",
			"refresh-token",
			"idToken",
			"secret",
			"client_secret",
			"Client-Secret",
			"password",
			"passwd",
			"api_key",
			"X-API-Key",
			"api.key",
			"private_key",
			"session",
			"session_id",
			"csrf",
			"csrf_token",
			"payment€.C_s-R.fValue",
			"signature",
			"webhook_signature",
		}
		var buf bytes.Buffer
		logger := local.NewLogger(&buf).With(
			slog.String("service", "billing"),
			slog.String("with_client_secret", canary+"-with"),
		)
		attrs := make([]any, 0, len(sensitiveKeys)+3)
		for _, k := range sensitiveKeys {
			attrs = append(attrs, slog.String(k, canary+"-"+k))
		}
		attrs = append(attrs,
			slog.String("invoice_id", "inv-safe"),
			slog.Group("nested",
				slog.String("password", canary+"-nested-pw"),
				slog.String("tenant_plan", "pro"),
				slog.Group("deep",
					slog.String("access-token", canary+"-deep-tok"),
					slog.String("currency", "EUR"),
				),
			),
			slog.Group("secret_bundle",
				slog.String("raw", canary+"-sensitive-group"),
			),
		)
		logger.InfoContext(t.Context(), "payment_checked", attrs...)

		out := buf.String()
		if strings.Contains(out, canary) {
			t.Fatalf("sensitive canary leaked into logs: %s", out)
		}
		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 1 {
			t.Fatalf("got %d log lines, want 1", len(entries))
		}
		entry := entries[0]
		if entry["service"] != "billing" || entry["invoice_id"] != "inv-safe" {
			t.Fatalf("non-sensitive fields lost: %v", entry)
		}
		if entry["with_client_secret"] != "[redacted]" {
			t.Fatalf("WithAttrs with_client_secret not redacted: %v", entry["with_client_secret"])
		}
		for _, k := range sensitiveKeys {
			if entry[k] != "[redacted]" {
				t.Fatalf("key %q = %v, want [redacted]", k, entry[k])
			}
		}
		nested, ok := entry["nested"].(map[string]any)
		if !ok || nested["password"] != "[redacted]" || nested["tenant_plan"] != "pro" {
			t.Fatalf("unexpected nested group: %v", entry["nested"])
		}
		deep, ok := nested["deep"].(map[string]any)
		if !ok || deep["access-token"] != "[redacted]" || deep["currency"] != "EUR" {
			t.Fatalf("unexpected deep group: %v", nested["deep"])
		}
		secretBundle, ok := entry["secret_bundle"].(map[string]any)
		if !ok || secretBundle["raw"] != "[redacted]" {
			t.Fatalf("unexpected secret_bundle group: %v", entry["secret_bundle"])
		}
	})

	t.Run("log_valuer_structs_and_typed_nil_redacted", func(t *testing.T) {
		const canary = "struct-secret-canary"
		var nilPtr *redactedPointerSecret
		var buf bytes.Buffer
		logger := local.NewLogger(&buf)
		logger.InfoContext(t.Context(), "provider_loaded",
			slog.Any("val", redactedSecret{Raw: canary + "-val"}),
			slog.Any("ptr", &redactedPointerSecret{Raw: canary + "-ptr"}),
			slog.Any("nil_ptr", nilPtr),
		)

		out := buf.String()
		if strings.Contains(out, canary) || strings.Contains(out, "PANIC") {
			t.Fatalf("LogValuer leaked canary or panicked: %s", out)
		}
		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 1 {
			t.Fatalf("got %d entries, want 1", len(entries))
		}
		entry := entries[0]
		for _, k := range []string{"val", "ptr", "nil_ptr"} {
			if entry[k] != "[redacted]" {
				t.Fatalf("%s = %v, want [redacted]", k, entry[k])
			}
		}
	})

	t.Run("context_correlation_preserved_across_with_attrs_and_with_group", func(t *testing.T) {
		const (
			wantTrace = "0123456789abcdef0123456789abcdef"
			wantSpan  = "0123456789abcdef"
			wantRef   = "fedcba9876543210"
			canary    = "grouped-secret-canary"
		)
		sc := correlation.ParseTraceparent("00-" + wantTrace + "-" + wantSpan + "-01")
		if !sc.IsValid() {
			t.Fatal("failed to construct valid span context")
		}
		ctx := trace.ContextWithSpanContext(t.Context(), sc)
		ctx = correlation.WithOperationRef(ctx, wantRef)

		var buf syncLogBuffer
		base := local.NewLogger(&buf)
		withAttrs := base.With(slog.String("service", "orders"))
		grouped := withAttrs.WithGroup("http").With(
			slog.String("route", "/v1/orders"),
			slog.String("authorization", canary),
		)
		nestedGroup := grouped.WithGroup("auth")

		var wg sync.WaitGroup
		wg.Go(func() {
			base.InfoContext(ctx, "root_event", slog.String("invoice_id", "inv-1"))
		})
		wg.Go(func() {
			withAttrs.InfoContext(ctx, "attrs_event", slog.String("tenant_plan", "scale"))
		})
		wg.Go(func() {
			grouped.InfoContext(ctx, "grouped_event", slog.String("token", canary))
		})
		wg.Go(func() {
			nestedGroup.InfoContext(ctx, "nested_event", slog.String("scope", "orders:write"))
		})
		wg.Go(func() {
			grouped.InfoContext(context.Background(), "no_ctx_event", slog.String("tenant_plan", "free"))
		})
		wg.Wait()

		out := string(buf.Bytes())
		if strings.Contains(out, canary) {
			t.Fatalf("canary leaked in grouped logger output: %s", out)
		}
		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 5 {
			t.Fatalf("got %d entries, want 5: %s", len(entries), out)
		}
		byMsg := make(map[string]map[string]any, len(entries))
		for _, entry := range entries {
			msg, _ := entry["msg"].(string)
			byMsg[msg] = entry
		}

		for _, msg := range []string{"root_event", "attrs_event", "grouped_event", "nested_event"} {
			entry := byMsg[msg]
			if entry == nil {
				t.Fatalf("missing log entry %q", msg)
			}
			if entry["trace_id"] != wantTrace || entry["span_id"] != wantSpan || entry["op_ref"] != wantRef {
				t.Fatalf("%s correlation = (trace_id=%v, span_id=%v, op_ref=%v), want (%s, %s, %s)",
					msg, entry["trace_id"], entry["span_id"], entry["op_ref"], wantTrace, wantSpan, wantRef)
			}
		}

		groupedEntry := byMsg["grouped_event"]
		httpObj, ok := groupedEntry["http"].(map[string]any)
		if !ok || httpObj["route"] != "/v1/orders" || httpObj["authorization"] != "[redacted]" || httpObj["token"] != "[redacted]" {
			t.Fatalf("unexpected grouped_event http group: %v", groupedEntry)
		}
		if groupedEntry["service"] != "orders" {
			t.Fatalf("grouped_event lost pre-group attr service: %v", groupedEntry)
		}

		nestedEntry := byMsg["nested_event"]
		nestedHTTP, ok := nestedEntry["http"].(map[string]any)
		if !ok {
			t.Fatalf("nested_event missing http group: %v", nestedEntry)
		}
		authObj, ok := nestedHTTP["auth"].(map[string]any)
		if !ok || authObj["scope"] != "orders:write" {
			t.Fatalf("nested_event unexpected auth group: %v", nestedEntry)
		}

		noCtx := byMsg["no_ctx_event"]
		if _, hasTrace := noCtx["trace_id"]; hasTrace {
			t.Fatalf("no_ctx_event unexpectedly included trace_id: %v", noCtx)
		}
		if _, hasRef := noCtx["op_ref"]; hasRef {
			t.Fatalf("no_ctx_event unexpectedly included op_ref: %v", noCtx)
		}
	})
}

func TestGOGCPercentDecoding(t *testing.T) {
	if got, ok := local.GOGCPercent(metrics.Value{}); ok || got != 0 {
		t.Fatalf("unavailable GOGC = (%d, %t), want (0, false)", got, ok)
	}
	prev := debug.SetGCPercent(0)
	t.Cleanup(func() { debug.SetGCPercent(prev) })
	samples := []metrics.Sample{{Name: local.MetricGOGC}}
	metrics.Read(samples)
	if got, ok := local.GOGCPercent(samples[0].Value); !ok || got != 0 {
		t.Fatalf("zero GOGC = (%d, %t), want (0, true)", got, ok)
	}
}

func TestLogRuntimeEnvelope(t *testing.T) {
	prevLimit := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prevLimit) })
	prevGOGC := debug.SetGCPercent(150)
	t.Cleanup(func() { debug.SetGCPercent(prevGOGC) })

	var buf bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(local.NewLogger(&buf))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	t.Run("unlimited_omits_gomemlimit_bytes_without_mutating", func(t *testing.T) {
		buf.Reset()
		debug.SetMemoryLimit(math.MaxInt64)
		debug.SetGCPercent(150)

		local.LogRuntime(t.Context(), "http")

		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 1 {
			t.Fatalf("got %d entries, want 1: %s", len(entries), buf.String())
		}
		e := entries[0]
		if e["msg"] != "process_runtime" || e["role"] != "http" ||
			e["go_version"] != runtime.Version() ||
			e["gomaxprocs"] != float64(runtime.GOMAXPROCS(0)) ||
			e["gogc"] != float64(150) ||
			e["gomemlimit_configured"] != false {
			t.Fatalf("unexpected unlimited runtime log: %v", e)
		}
		if _, exists := e["gomemlimit_bytes"]; exists {
			t.Fatalf("gomemlimit_bytes must be omitted when unlimited: %v", e)
		}
		if got := debug.SetMemoryLimit(-1); got != math.MaxInt64 {
			t.Fatalf("LogRuntime mutated GOMEMLIMIT to %d", got)
		}
	})

	t.Run("configured_limit_and_gogc_off_reported_accurately", func(t *testing.T) {
		buf.Reset()
		const wantLimit int64 = 384 << 20
		debug.SetMemoryLimit(wantLimit)
		debug.SetGCPercent(-1)

		local.LogRuntime(t.Context(), "worker")

		entries := parseJSONLines(t, buf.Bytes())
		if len(entries) != 1 {
			t.Fatalf("got %d entries, want 1: %s", len(entries), buf.String())
		}
		e := entries[0]
		if e["role"] != "worker" || e["gogc"] != float64(-1) ||
			e["gomemlimit_configured"] != true || e["gomemlimit_bytes"] != float64(wantLimit) {
			t.Fatalf("unexpected configured runtime log: %v", e)
		}
	})
}
