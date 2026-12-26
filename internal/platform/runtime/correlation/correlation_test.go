package correlation_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/oteltest"
)

func TestOperationContextRespectsCallerReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctx, stop := correlation.OperationContext(parent, 200*time.Millisecond)
		defer stop()
		if got, ok := ctx.Deadline(); !ok || time.Until(got) != 200*time.Millisecond {
			t.Fatalf("unbounded OperationContext deadline = (%v, %v), want 200ms", got, ok)
		}
		cancel()
		if !errors.Is(ctx.Err(), context.Canceled) {
			t.Fatalf("canceled parent err = %v, want Canceled", ctx.Err())
		}

		parentLimit := time.Now().Add(300 * time.Millisecond)
		shortParent, stopShort := context.WithDeadline(t.Context(), parentLimit)
		defer stopShort()
		bounded, stopBounded := correlation.OperationContext(shortParent, time.Second)
		defer stopBounded()
		if got, ok := bounded.Deadline(); !ok || !got.Equal(parentLimit.Add(-correlation.CallerReserve)) || time.Until(got) != 250*time.Millisecond {
			t.Fatalf("bounded deadline = (%v, %v), want 250ms", got, ok)
		}

		looseParent, stopLoose := context.WithDeadline(t.Context(), time.Now().Add(5*time.Second))
		defer stopLoose()
		capped, stopCapped := correlation.OperationContext(looseParent, 150*time.Millisecond)
		defer stopCapped()
		if got, ok := capped.Deadline(); !ok || time.Until(got) != 150*time.Millisecond {
			t.Fatalf("loose parent capped deadline = (%v, %v), want 150ms", got, ok)
		}

		tightParent, stopTight := context.WithDeadline(t.Context(), time.Now().Add(correlation.CallerReserve/2))
		defer stopTight()
		expired, stopExpired := correlation.OperationContext(tightParent, time.Second)
		defer stopExpired()
		if !errors.Is(expired.Err(), context.DeadlineExceeded) {
			t.Fatalf("sub-reserve parent err = %v, want DeadlineExceeded", expired.Err())
		}
	})
}

func TestTraceparentPropagatesOnlyTheParent(t *testing.T) {
	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-03"
	ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{
		"traceparent": parent,
		"tracestate":  "vendor=private",
	})
	if got := correlation.Traceparent(ctx); got != parent {
		t.Fatalf("traceparent = %q, want %q", got, parent)
	}
	if got := correlation.Traceparent(t.Context()); got != "" {
		t.Fatalf("traceparent without a span = %q", got)
	}
}

func TestParseTraceparentMatchesOTelExtractor(t *testing.T) {
	cases := []struct {
		raw   string
		valid bool
	}{
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01", true},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-00", true},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-02", true},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-03", true},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-04", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-ff", false},
		{"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa01234567-01", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA01234567-01", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-0A", false},
		{"00-00000000000000000000000000000000-00f067aa01234567-01", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01", false},
		{"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01", false},
		{"00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736_00f067aa01234567-01", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567_01", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01-extra", false},
		{"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01-", false},
		{"", false},
		{"invalid", false},
	}
	for _, tc := range cases {
		got := correlation.ParseTraceparent(tc.raw)
		if got.IsValid() != tc.valid {
			t.Errorf("ParseTraceparent(%q).IsValid() = %t, want %t", tc.raw, got.IsValid(), tc.valid)
		}
		var want trace.SpanContext
		if len(tc.raw) == 55 && tc.raw[:3] == "00-" {
			want = trace.SpanContextFromContext(
				propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": tc.raw}),
			)
		}
		if !got.Equal(want) {
			t.Errorf("ParseTraceparent(%q) = %+v, want %+v", tc.raw, got, want)
		}
	}
	parsed := correlation.ParseTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01")
	if !parsed.IsRemote() || !parsed.IsSampled() ||
		parsed.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" ||
		parsed.SpanID().String() != "00f067aa01234567" {
		t.Fatalf("parsed traceparent = %+v", parsed)
	}
}

func TestStartAttemptChildLinkAndNewRoot(t *testing.T) {
	rec := oteltest.RecordSpans(t)

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01"
	remote := correlation.ParseTraceparent(parent)

	activeCtx, active := otel.Tracer("local").Start(t.Context(), "caller")
	defer active.End()

	_, s1 := correlation.StartAttempt(activeCtx, correlation.Attempt{Scope: "test", Name: "first", Parent: parent}, trace.WithSpanKind(trace.SpanKindConsumer))
	s1.End()
	_, s2 := correlation.StartAttempt(activeCtx, correlation.Attempt{Scope: "test", Name: "retry", Parent: parent, Retry: true}, trace.WithSpanKind(trace.SpanKindConsumer))
	s2.End()
	_, s3 := correlation.StartAttempt(activeCtx, correlation.Attempt{Scope: "test", Name: "invalid", Parent: "bad"}, trace.WithSpanKind(trace.SpanKindConsumer))
	s3.End()

	ended := rec.Ended()
	if len(ended) != 3 {
		t.Fatalf("ended spans = %d, want 3", len(ended))
	}
	for i, sp := range ended {
		if sp.SpanKind() != trace.SpanKindConsumer {
			t.Fatalf("span[%d] kind = %v, want Consumer", i, sp.SpanKind())
		}
	}
	if ended[0].Parent().TraceID() != remote.TraceID() || ended[0].Parent().SpanID() != remote.SpanID() || len(ended[0].Links()) != 0 {
		t.Fatalf("first attempt parent=%+v links=%+v", ended[0].Parent(), ended[0].Links())
	}
	if ended[1].Parent().IsValid() || len(ended[1].Links()) != 1 || ended[1].Links()[0].SpanContext.TraceID() != remote.TraceID() || ended[1].Links()[0].SpanContext.SpanID() != remote.SpanID() {
		t.Fatalf("retry attempt parent=%+v links=%+v", ended[1].Parent(), ended[1].Links())
	}
	if ended[2].Parent().IsValid() || len(ended[2].Links()) != 0 {
		t.Fatalf("invalid parent span parent=%+v links=%+v", ended[2].Parent(), ended[2].Links())
	}
}

func TestWithOperationRefValidationAndLogging(t *testing.T) {
	const valid = "0123456789abcdef"
	const marker = "private-marker-1"
	var logs bytes.Buffer
	logger := correlation.NewLogger(&logs)
	ctx := correlation.WithOperationRef(t.Context(), valid)
	if got := correlation.OperationRef(ctx); got != valid {
		t.Fatalf("OperationRef = %q, want %q", got, valid)
	}
	logger.InfoContext(ctx, "operation step")
	if !strings.Contains(logs.String(), `"op_ref":"`+valid+`"`) {
		t.Fatalf("missing op_ref in log: %s", logs.String())
	}
	logs.Reset()
	for _, invalid := range []string{"", "0123456789abcde", "0123456789abcdef0", "0123456789ABCDEF", marker} {
		ctx := correlation.WithOperationRef(t.Context(), invalid)
		if got := correlation.OperationRef(ctx); got != "" {
			t.Fatalf("accepted invalid ref %q -> %q", invalid, got)
		}
		logger.InfoContext(ctx, "ignored step")
	}
	if strings.Contains(logs.String(), "op_ref") || strings.Contains(logs.String(), marker) {
		t.Fatalf("invalid op_ref leaked into logs: %s", logs.String())
	}
}
