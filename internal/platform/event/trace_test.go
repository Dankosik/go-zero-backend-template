package event

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestAttemptCorrelation(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	defer otel.SetTracerProvider(otel.GetTracerProvider())
	otel.SetTracerProvider(provider)
	http, request := provider.Tracer("api").Start(t.Context(), "create")
	request.End()
	parent := Traceparent(http)
	deadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	send, first := StartAttempt(ctx, "publish", parent, false)
	first.End()
	_, delivery := StartAttempt(t.Context(), "receive", Traceparent(send), false)
	delivery.End()
	_, retry := StartAttempt(send, "retry", parent, true)
	retry.End()
	_, invalid := StartAttempt(send, "invalid", "00-00000000000000000000000000000000-ab426f9f223a4044-01", false)
	invalid.End()
	cancel()
	if got, ok := send.Deadline(); !ok || !got.Equal(deadline) || send.Err() != context.Canceled {
		t.Fatal("remote parent lost the caller's deadline or cancellation")
	}

	spans := recorder.Ended()
	if len(spans) != 5 {
		t.Fatalf("got %d spans", len(spans))
	}
	for i := 1; i <= 2; i++ {
		parent := spans[i].Parent()
		if !parent.IsRemote() || parent.SpanID() != spans[i-1].SpanContext().SpanID() || spans[i].SpanContext().TraceID() != request.SpanContext().TraceID() {
			t.Fatalf("lost parent for %s", spans[i].Name())
		}
	}
	links := spans[3].Links()
	if spans[3].Parent().IsValid() || spans[3].SpanContext().TraceID() == request.SpanContext().TraceID() ||
		len(links) != 1 || links[0].SpanContext.SpanID() != request.SpanContext().SpanID() {
		t.Fatal("retry must start a new trace linked to the original decision")
	}
	if spans[4].Parent().IsValid() || len(spans[4].Links()) != 0 {
		t.Fatal("malformed remote context inherited local work")
	}
}
