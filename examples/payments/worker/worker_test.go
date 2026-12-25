package payworker_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	payworker "example.com/backend/examples/payments/worker"
	"example.com/backend/internal/platform/jobs"
)

type stubProvider struct {
	caps provider.Capabilities
}

func (s stubProvider) Capabilities() provider.Capabilities { return s.caps }

func (stubProvider) PrepareCharge(provider.ChargeRequest) (provider.OutboundCharge, error) {
	return provider.OutboundCharge{
		RequestSHA256: sha256.Sum256([]byte("charge")),
		Send: func(context.Context) (provider.ChargeResult, error) {
			return provider.ChargeResult{}, nil
		},
	}, nil
}

func (stubProvider) Inquire(context.Context, string, string) (provider.InquiryResult, error) {
	return provider.InquiryResult{}, nil
}

func TestWorkerValidation(t *testing.T) {
	if err := (*payworker.Worker)(nil).ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("nil worker returned %v, want ErrRegistry", err)
	}
	if err := (&payworker.Worker{}).ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("empty worker returned %v, want ErrRegistry", err)
	}
	dummyPool := &pgxpool.Pool{}
	fullCaps := provider.Capabilities{
		ProviderName:      "simpay",
		DedupeScope:       "simpay|https://a.test|m1",
		IdempotencyWindow: 22 * time.Hour,
		LookupByReference: true,
		LookupLagGrace:    10 * time.Second,
	}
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
			name: "missing_provider_rejected",
			w: &payworker.Worker{
				Pool: dummyPool,
			},
			ok: false,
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
			name: "negative_lookup_lag_grace_rejected",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: provider.Capabilities{DedupeScope: "sim|https://a.test|m1", LookupByReference: true, LookupLagGrace: -time.Millisecond}},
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
			name: "negative_prepare_timeout_rejected",
			w: &payworker.Worker{
				Pool:           dummyPool,
				Provider:       stubProvider{caps: fullCaps},
				PrepareTimeout: -time.Millisecond,
			},
			ok: false,
		},
		{
			name: "excessive_prepare_timeout_rejected",
			w: &payworker.Worker{
				Pool:           dummyPool,
				Provider:       stubProvider{caps: fullCaps},
				PrepareTimeout: 3*time.Second + time.Millisecond,
				CallTimeout:    time.Second,
			},
			ok: false,
		},
		{
			name: "negative_call_timeout_rejected",
			w: &payworker.Worker{
				Pool:        dummyPool,
				Provider:    stubProvider{caps: fullCaps},
				CallTimeout: -time.Millisecond,
			},
			ok: false,
		},
		{
			name: "excessive_call_timeout_rejected",
			w: &payworker.Worker{
				Pool:           dummyPool,
				Provider:       stubProvider{caps: fullCaps},
				PrepareTimeout: time.Second,
				CallTimeout:    7*time.Second + time.Millisecond,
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
			name: "budget_exceeded_by_1ms_rejected",
			w: &payworker.Worker{
				Pool:           dummyPool,
				Provider:       stubProvider{caps: fullCaps},
				PrepareTimeout: 3 * time.Second,
				CallTimeout:    5501 * time.Millisecond,
			},
			ok: false,
		},
		{
			name: "negative_dispatch_settle_wait_rejected",
			w: &payworker.Worker{
				Pool:               dummyPool,
				Provider:           stubProvider{caps: fullCaps},
				DispatchSettleWait: -time.Millisecond,
			},
			ok: false,
		},
		{
			name: "negative_max_dispatch_attempts_rejected",
			w: &payworker.Worker{
				Pool:                dummyPool,
				Provider:            stubProvider{caps: fullCaps},
				MaxDispatchAttempts: -1,
			},
			ok: false,
		},
		{
			name: "exact_max_budget_and_positive_dispatch_guards_allowed",
			w: &payworker.Worker{
				Pool:                dummyPool,
				Provider:            stubProvider{caps: fullCaps},
				PrepareTimeout:      3 * time.Second,
				CallTimeout:         5500 * time.Millisecond,
				DispatchSettleWait:  5 * time.Second,
				MaxDispatchAttempts: 3,
			},
			ok: true,
		},
		{
			name: "valid_full_capabilities",
			w: &payworker.Worker{
				Pool:     dummyPool,
				Provider: stubProvider{caps: fullCaps},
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

func TestWorkerPreDBGuardsAndPrepareConstructors(t *testing.T) {
	if err := payworker.CheckAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrAccess", err)
	}
	if err := payworker.CheckFactAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckFactAccess(nil) = %v, want ErrAccess", err)
	}

	w := &payworker.Worker{
		Pool:     &pgxpool.Pool{},
		Provider: stubProvider{caps: provider.Capabilities{ProviderName: "simpay"}},
	}
	for _, tc := range []struct {
		name      string
		queue     string
		paymentID string
	}{
		{name: "empty_payment_id", queue: payenqueue.Queue, paymentID: ""},
		{name: "invalid_payment_id", queue: payenqueue.Queue, paymentID: "not-a-uuid"},
		{name: "uppercase_payment_id", queue: payenqueue.Queue, paymentID: "10000000-0000-7000-8000-0000000000AA"},
		{name: "wrong_queue", queue: "default", paymentID: "10000000-0000-7000-8000-0000000000aa"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &river.Job[payenqueue.Args]{
				JobRow: &rivertype.JobRow{Queue: tc.queue},
				Args:   payenqueue.Args{PaymentID: tc.paymentID},
			}
			err := w.Work(t.Context(), job)
			if _, ok := errors.AsType[*rivertype.JobCancelError](err); !ok || !errors.Is(err, payenqueue.ErrRejected) {
				t.Fatalf("Work(%s) = %v, want JobCancel(ErrRejected)", tc.name, err)
			}
		})
	}

	t.Run("prepare_constructors_and_effective_scope", func(t *testing.T) {
		nilRetry := payworker.RetryPrepare(nil)
		if nilRetry.Eligible || !errors.Is(nilRetry.RetryErr, payenqueue.ErrSourceUnavailable) {
			t.Fatalf("RetryPrepare(nil) = %+v, want ErrSourceUnavailable and Eligible=false", nilRetry)
		}
		customErr := errors.New("upstream_timeout")
		customRetry := payworker.RetryPrepare(customErr)
		if customRetry.Eligible || !errors.Is(customRetry.RetryErr, customErr) {
			t.Fatalf("RetryPrepare(custom) = %+v, want customErr", customRetry)
		}
		declined := payworker.DeclineBeforeSend("reservation_cancelled")
		if declined.Eligible || declined.DeclineCode != "reservation_cancelled" || declined.RetryErr != nil {
			t.Fatalf("DeclineBeforeSend = %+v", declined)
		}
		ready := payworker.Ready("tok_synth_ready")
		if !ready.Eligible || ready.PaymentToken != "tok_synth_ready" || ready.RetryErr != nil {
			t.Fatalf("Ready = %+v", ready)
		}

		if got := payworker.EffectiveScope(provider.Capabilities{ProviderName: "simpay", DedupeScope: "simpay|https://a.test|m1"}); got != "simpay|https://a.test|m1" {
			t.Fatalf("EffectiveScope with scope = %q", got)
		}
		if got := payworker.EffectiveScope(provider.Capabilities{ProviderName: "simpay"}); got != "simpay" {
			t.Fatalf("EffectiveScope with provider name = %q", got)
		}
		if got := payworker.EffectiveScope(provider.Capabilities{}); got != "provider" {
			t.Fatalf("EffectiveScope fallback = %q", got)
		}
	})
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
