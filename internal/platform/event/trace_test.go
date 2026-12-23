package event

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/internal/platform/runtime/correlation"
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
	parent := correlation.Traceparent(http)
	deadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	send, first := StartAttempt(ctx, Attempt{Name: "publish", Parent: parent})
	first.End()
	message := Message{Header: map[string][]string{"TraceParent": {correlation.Traceparent(send)}}}
	_, delivery := message.StartAttempt(t.Context(), "receive")
	delivery.End()
	message.Header["TraceParent"] = []string{parent}
	_, retry := message.StartRetryAttempt(send, "retry")
	retry.End()
	for _, message := range []Message{
		{},
		{Header: map[string][]string{"traceparent": {"00-00000000000000000000000000000000-ab426f9f223a4044-01"}}},
		{Header: map[string][]string{"traceparent": {parent, parent}}},
		{Header: map[string][]string{"traceparent": {parent}, "TraceParent": {parent}}},
	} {
		_, invalid := message.StartAttempt(send, "invalid")
		invalid.End()
	}
	cancel()
	if got, ok := send.Deadline(); !ok || !got.Equal(deadline) || send.Err() != context.Canceled {
		t.Fatal("remote parent lost the caller's deadline or cancellation")
	}

	spans := recorder.Ended()
	if len(spans) != 8 {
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
	for _, span := range spans[4:] {
		if span.Parent().IsValid() || len(span.Links()) != 0 {
			t.Fatal("missing or malformed remote context inherited local work")
		}
	}
}
