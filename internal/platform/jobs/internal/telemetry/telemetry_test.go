package telemetry_test

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	jobtelemetry "example.com/backend/internal/platform/jobs/internal/telemetry"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/oteltest"
)

func TestRecordAttemptMetricsAndLogs(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

	scheduled := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	jobtelemetry.RecordAttempt(t.Context(), &rivertype.JobRow{
		ID:          42,
		Queue:       "mail",
		Kind:        "send_v1",
		Attempt:     2,
		MaxAttempts: 5,
		ScheduledAt: scheduled,
	}, scheduled.Add(250*time.Millisecond), 50*time.Millisecond, "retryable", "timeout", false)

	jobtelemetry.RecordAttempt(t.Context(), &rivertype.JobRow{
		ID:          43,
		Queue:       "mail",
		Kind:        "send_v1",
		Attempt:     5,
		MaxAttempts: 5,
		ScheduledAt: scheduled.Add(time.Second),
	}, scheduled, 10*time.Millisecond, "discarded", "bad_input", true)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	var attempts metricdata.Sum[int64]
	var duration metricdata.Histogram[float64]
	var sawScope bool
	for _, sm := range rm.ScopeMetrics {
		if sm.Scope.Name != jobtelemetry.ScopeName {
			continue
		}
		sawScope = true
		for _, m := range sm.Metrics {
			switch m.Name {
			case "jobs_attempts_total":
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("jobs_attempts_total type = %T, want metricdata.Sum[int64]", m.Data)
				}
				attempts = sum
			case "jobs_attempt_duration_seconds":
				hist, ok := m.Data.(metricdata.Histogram[float64])
				if !ok {
					t.Fatalf("jobs_attempt_duration_seconds type = %T, want metricdata.Histogram[float64]", m.Data)
				}
				duration = hist
			}
		}
	}
	if !sawScope {
		t.Fatalf("missing scope %q", jobtelemetry.ScopeName)
	}
	if len(attempts.DataPoints) != 2 {
		t.Fatalf("attempts data points = %d, want 2", len(attempts.DataPoints))
	}
	for _, dp := range attempts.DataPoints {
		if dp.Value != 1 {
			t.Fatalf("attempts value = %d, want 1", dp.Value)
		}
		if v, ok := dp.Attributes.Value("job.queue"); !ok || v.AsString() != "mail" {
			t.Fatalf("job.queue = %v (%v), want mail", v, ok)
		}
		if v, ok := dp.Attributes.Value("job.kind"); !ok || v.AsString() != "send_v1" {
			t.Fatalf("job.kind = %v (%v), want send_v1", v, ok)
		}
		outcome, ok := dp.Attributes.Value("job.outcome")
		if !ok {
			t.Fatal("missing job.outcome")
		}
		exhausted, ok := dp.Attributes.Value("job.exhausted")
		if !ok {
			t.Fatal("missing job.exhausted")
		}
		wantExhausted := outcome.AsString() == "discarded"
		if exhausted.Type() != attribute.BOOL || exhausted.AsBool() != wantExhausted {
			t.Fatalf("outcome=%q exhausted=%v, want %t", outcome.AsString(), exhausted, wantExhausted)
		}
	}
	if len(duration.DataPoints) != 2 {
		t.Fatalf("duration data points = %d, want 2", len(duration.DataPoints))
	}
	for _, dp := range duration.DataPoints {
		if _, hasExhausted := dp.Attributes.Value("job.exhausted"); hasExhausted {
			t.Fatal("duration histogram must not carry job.exhausted")
		}
		if v, ok := dp.Attributes.Value("job.queue"); !ok || v.AsString() != "mail" {
			t.Fatalf("duration job.queue = %v (%v), want mail", v, ok)
		}
		if v, ok := dp.Attributes.Value("job.kind"); !ok || v.AsString() != "send_v1" {
			t.Fatalf("duration job.kind = %v (%v), want send_v1", v, ok)
		}
		outcome, ok := dp.Attributes.Value("job.outcome")
		if !ok {
			t.Fatal("duration missing job.outcome")
		}
		wantSum := 0.05
		if outcome.AsString() == "discarded" {
			wantSum = 0.01
		}
		if dp.Count != 1 || dp.Sum != wantSum {
			t.Fatalf("outcome=%q duration count=%d sum=%v, want count=1 sum=%v", outcome.AsString(), dp.Count, dp.Sum, wantSum)
		}
	}

	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("log lines = %d, want 2:\n%s", len(lines), logs.String())
	}
	var first, second map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatal(err)
	}
	if first["msg"] != "river attempt" || first["overdue_ms"] != float64(250) || first["reason"] != "timeout" {
		t.Fatalf("unexpected first log entry: %v", first)
	}
	if second["overdue_ms"] != float64(0) || second["exhausted"] != true || second["outcome"] != "discarded" {
		t.Fatalf("unexpected second log entry: %v", second)
	}
}

func TestRecordAttemptIsolatesConsecutiveMeterProviders(t *testing.T) {
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(nil))
	t.Cleanup(func() { slog.SetDefault(prev) })

	scheduled := time.Date(2026, 4, 10, 12, 0, 0, 0, time.UTC)
	for _, outcome := range []string{"success", "retryable"} {
		t.Run(outcome, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			jobtelemetry.RecordAttempt(t.Context(), &rivertype.JobRow{
				ID:          1,
				Queue:       "mail",
				Kind:        "send_v1",
				Attempt:     1,
				MaxAttempts: 3,
				ScheduledAt: scheduled,
			}, scheduled, 15*time.Millisecond, outcome, "none", false)
			points := oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "jobs_attempts_total")
			if len(points) != 1 || points[0].Value != 1 {
				t.Fatalf("jobs_attempts_total = %+v, want single point", points)
			}
			got, _ := points[0].Attributes.Value("job.outcome")
			if got.AsString() != outcome {
				t.Fatalf("job.outcome = %q, want %q", got.AsString(), outcome)
			}
		})
	}
}
