package correlation_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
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

func TestParseTraceparentMatchesOTelExtractor(t *testing.T) {
	cases := []string{
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-00",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-02",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-03",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-04",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-ff",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-0A",
		"00-00000000000000000000000000000000-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01",
		"00_4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736_00f067aa01234567-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567_01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01-extra",
		"",
		"invalid",
	}
	for _, raw := range cases {
		got := correlation.ParseTraceparent(raw)
		var want trace.SpanContext
		if len(raw) == 55 && raw[:3] == "00-" {
			want = trace.SpanContextFromContext(
				propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": raw}),
			)
		}
		if !got.Equal(want) {
			t.Errorf("ParseTraceparent(%q) = %+v, want %+v", raw, got, want)
		}
	}
}

func TestStartAttemptChildLinkAndNewRoot(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		if err := tp.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})

	const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa01234567-01"
	remote := correlation.ParseTraceparent(parent)

	activeCtx, active := tp.Tracer("local").Start(t.Context(), "caller")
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
