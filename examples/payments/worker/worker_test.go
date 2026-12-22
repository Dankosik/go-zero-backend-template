package payworker_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type stubProvider struct {
	caps provider.Capabilities
}

func (s stubProvider) Capabilities() provider.Capabilities { return s.caps }

func (s stubProvider) PrepareCharge(provider.ChargeRequest) (provider.OutboundCharge, error) {
	return provider.OutboundCharge{
		RequestSHA256: sha256.Sum256([]byte("charge")),
		Send: func(context.Context) (provider.ChargeResult, error) {
			return provider.ChargeResult{}, nil
		},
	}, nil
}

func (s stubProvider) Inquire(context.Context, string, string) (provider.InquiryResult, error) {
	return provider.InquiryResult{}, nil
}

func TestWorkerValidation(t *testing.T) {
	if err := (&payworker.Worker{}).ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("empty worker returned %v, want ErrRegistry", err)
	}
	dummyPool := &pgxpool.Pool{}
	cases := []struct {
		name string
		w    *payworker.Worker
		ok   bool
	}{
		{
			name: "zero_window_no_lookup_allowed",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: provider.Capabilities{ProviderName: "dumb"}},
			},
			ok: true,
		},
		{
			name: "positive_window_requires_scope",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: provider.Capabilities{IdempotencyWindow: time.Hour}},
			},
			ok: false,
		},
		{
			name: "lookup_requires_scope",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: provider.Capabilities{LookupByReference: true}},
			},
			ok: false,
		},
		{
			name: "negative_window_rejected",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: provider.Capabilities{DedupeScope: "sim|https://a.test|m1", IdempotencyWindow: -time.Second}},
			},
			ok: false,
		},
		{
			name: "control_char_scope_rejected",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: provider.Capabilities{DedupeScope: "bad\nscope", LookupByReference: true}},
			},
			ok: false,
		},
		{
			name: "excessive_budget_rejected",
			w: &payworker.Worker{
				Pool:           dummyPool,
				Provider:       stubProvider{caps: provider.Capabilities{DedupeScope: "sim|https://a.test|m1", LookupByReference: true}},
				PrepareTimeout: 2 * time.Second,
				CallTimeout:    7 * time.Second,
			},
			ok: false,
		},
		{
			name: "valid_full_capabilities",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: provider.Capabilities{ProviderName: "simpay", DedupeScope: "simpay|https://a.test|m1", IdempotencyWindow: 22 * time.Hour, LookupByReference: true, LookupLagGrace: 10 * time.Second}},
			},
			ok: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.w.ValidateWorker()
			if tc.ok && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.ok && !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("got %v, want ErrRegistry", err)
			}
		})
	}
}

func TestWorkContinuesActiveSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})

	parentCtx, parentSpan := tp.Tracer("jobs").Start(t.Context(), "river.attempt")
	job := &river.Job[payenqueue.Args]{
		JobRow: &rivertype.JobRow{
			Attempt:  2,
			Queue:    payenqueue.Queue,
			Metadata: []byte(`{"traceparent":"00-11111111111111111111111111111111-2222222222222222-01"}`),
		},
	}
	_ = (&payworker.Worker{}).Work(parentCtx, job)
	parentSpan.End()

	ended := rec.Ended()
	if len(ended) < 2 || ended[0].Name() != "payment.settle" ||
		ended[0].SpanContext().TraceID() != parentSpan.SpanContext().TraceID() {
		t.Fatalf("payment.settle did not continue parent trace: %+v", ended)
	}
}
