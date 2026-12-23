package event

import (
	"context"

	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/correlation"
)

type Attempt struct {
	Name   string
	Parent string
	Retry  bool
}

func (m Message) StartAttempt(ctx context.Context, name string) (context.Context, trace.Span) {
	return StartAttempt(ctx, Attempt{Name: name, Parent: single(m.Header, "traceparent")})
}

func (m Message) StartRetryAttempt(ctx context.Context, name string) (context.Context, trace.Span) {
	return StartAttempt(ctx, Attempt{Name: name, Parent: single(m.Header, "traceparent"), Retry: true})
}

func StartAttempt(ctx context.Context, a Attempt) (context.Context, trace.Span) {
	return correlation.StartAttempt(ctx, correlation.Attempt{
		Scope:  "messaging",
		Name:   a.Name,
		Parent: a.Parent,
		Retry:  a.Retry,
	})
}
