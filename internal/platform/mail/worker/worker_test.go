package mailworker_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"go.opentelemetry.io/otel"

	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime/oteltest"
)

type stubTransport struct {
	scope  string
	window time.Duration
}

func (s stubTransport) DedupeScope() string              { return s.scope }
func (s stubTransport) IdempotencyWindow() time.Duration { return s.window }
func (stubTransport) Prepare(mailworker.ProviderRequest) (mailworker.Outbound, error) {
	return mailworker.Outbound{
		RequestSHA256: sha256.Sum256([]byte("payload")),
		Send: func(context.Context) (mailworker.SendResult, error) {
			return mailworker.SendResult{}, nil
		},
	}, nil
}

func TestWorkerValidation(t *testing.T) {
	if err := (&mailworker.Worker{}).ValidateWorker(); !errors.Is(err, jobs.ErrRegistry) {
		t.Fatalf("empty worker returned %v, want ErrRegistry", err)
	}
	dummyPool := &pgxpool.Pool{}
	dummyPrepare := func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Cancel("noop"), nil
	}
	dummyPrepareTx := func(context.Context, pgx.Tx, mailworker.Delivery) (mailworker.Prepared, error) {
		return mailworker.Cancel("revoked"), nil
	}
	cases := []struct {
		name string
		w    *mailworker.Worker
		ok   bool
	}{
		{
			name: "no_source_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Transport: stubTransport{}},
			ok:   false,
		},
		{
			name: "prepare_tx_only_valid",
			w:    &mailworker.Worker{Pool: dummyPool, Transport: stubTransport{}, PrepareTx: dummyPrepareTx},
			ok:   true,
		},
		{
			name: "both_sources_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Transport: stubTransport{}, Prepare: dummyPrepare, PrepareTx: dummyPrepareTx},
			ok:   false,
		},
		{
			name: "negative_window_rejected",
			w: &mailworker.Worker{
				Pool:      dummyPool,
				Transport: stubTransport{scope: "resend|https://api.resend.com|acct-1", window: -time.Second},
				Prepare:   dummyPrepare,
			},
			ok: false,
		},
		{
			name: "positive_window_requires_scope",
			w: &mailworker.Worker{
				Pool:      dummyPool,
				Transport: stubTransport{scope: "", window: time.Hour},
				Prepare:   dummyPrepare,
			},
			ok: false,
		},
		{
			name: "zero_window_allows_empty_scope",
			w: &mailworker.Worker{
				Pool:      dummyPool,
				Transport: stubTransport{scope: "", window: 0},
				Prepare:   dummyPrepare,
			},
			ok: true,
		},
		{
			name: "positive_window_with_scope_valid",
			w: &mailworker.Worker{
				Pool:      dummyPool,
				Transport: stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
				Prepare:   dummyPrepare,
			},
			ok: true,
		},
		{
			name: "scope_with_control_char_rejected",
			w: &mailworker.Worker{
				Pool:      dummyPool,
				Transport: stubTransport{scope: "bad\nscope", window: time.Hour},
				Prepare:   dummyPrepare,
			},
			ok: false,
		},
		{
			name: "excessive_send_timeout_rejected",
			w: &mailworker.Worker{
				Pool:        dummyPool,
				Transport:   stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
				Prepare:     dummyPrepare,
				SendTimeout: 10 * time.Second,
			},
			ok: false,
		},
		{
			name: "negative_prepare_timeout_rejected",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Transport:      stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
				Prepare:        dummyPrepare,
				PrepareTimeout: -time.Millisecond,
			},
			ok: false,
		},
		{
			name: "excessive_prepare_timeout_rejected",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Transport:      stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
				Prepare:        dummyPrepare,
				PrepareTimeout: 4 * time.Second,
			},
			ok: false,
		},
		{
			name: "combined_prepare_and_send_budget_exceeded",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Transport:      stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
				Prepare:        dummyPrepare,
				PrepareTimeout: 2 * time.Second,
				SendTimeout:    7 * time.Second,
			},
			ok: false,
		},
		{
			name: "max_send_with_default_prepare_allowed",
			w: &mailworker.Worker{
				Pool:        dummyPool,
				Transport:   stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
				Prepare:     dummyPrepare,
				SendTimeout: 7 * time.Second,
			},
			ok: true,
		},
		{
			name: "explicit_prepare_and_send_within_budget_allowed",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Transport:      stubTransport{scope: "resend|https://api.resend.com|acct-1", window: time.Hour},
				Prepare:        dummyPrepare,
				PrepareTimeout: 1500 * time.Millisecond,
				SendTimeout:    5 * time.Second,
			},
			ok: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.w.ValidateWorker()
			if tc.ok && err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
			if !tc.ok && !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("got %v, want ErrRegistry", err)
			}
		})
	}
}

func TestWorkContinuesActiveAttemptSpan(t *testing.T) {
	rec := oteltest.RecordSpans(t)

	parentCtx, parentSpan := otel.Tracer("jobs").Start(t.Context(), "river.attempt")
	job := &river.Job[mailenqueue.Args]{
		JobRow: &rivertype.JobRow{
			Attempt:  2,
			Queue:    mailenqueue.Queue,
			Metadata: []byte(`{"traceparent":"00-11111111111111111111111111111111-2222222222222222-01"}`),
		},
	}
	_ = (&mailworker.Worker{}).Work(parentCtx, job)
	parentSpan.End()

	ended := rec.Ended()
	if len(ended) < 2 {
		t.Fatalf("expected 2 spans, got %d", len(ended))
	}
	mailSpan := ended[0]
	if mailSpan.Name() != "mail.send" {
		t.Fatalf("unexpected first ended span %q", mailSpan.Name())
	}
	if mailSpan.SpanContext().TraceID() != parentSpan.SpanContext().TraceID() {
		t.Fatalf("mail.send started independent trace %s, want parent %s",
			mailSpan.SpanContext().TraceID(), parentSpan.SpanContext().TraceID())
	}
	if mailSpan.Parent().SpanID() != parentSpan.SpanContext().SpanID() {
		t.Fatalf("mail.send parent %s, want %s", mailSpan.Parent().SpanID(), parentSpan.SpanContext().SpanID())
	}
	if len(mailSpan.Links()) != 0 {
		t.Fatalf("mail.send unexpectedly re-extracted traceparent links: %+v", mailSpan.Links())
	}

	rec.Reset()
	_ = (&mailworker.Worker{}).Work(t.Context(), &river.Job[mailenqueue.Args]{
		JobRow: &rivertype.JobRow{
			Attempt:  1,
			Queue:    mailenqueue.Queue,
			Metadata: []byte(`{"traceparent":"00-11111111111111111111111111111111-2222222222222222-01"}`),
		},
	})
	fallback := rec.Ended()
	if len(fallback) != 1 || fallback[0].SpanContext().TraceID().String() != "11111111111111111111111111111111" {
		t.Fatalf("fallback without active span did not continue metadata traceparent: %+v", fallback)
	}
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{mailworker.ErrRejected, "mail_rejected"},
		{mailworker.ErrAuthOrDomain, "mail_auth_or_domain"},
		{mailworker.ErrRateLimited, "mail_rate_limited"},
		{mailworker.ErrUnavailable, "mail_unavailable"},
		{mailworker.ErrUnconfirmed, "mail_unconfirmed"},
		{mailworker.ErrInvalidReply, "mail_invalid_reply"},
		{mailworker.ErrConcurrent, "mail_concurrent"},
		{mailworker.ErrConflict, "mail_conflict"},
		{mailworker.ErrRenderFailed, "mail_render_failed"},
		{mailworker.ErrReconciliationRequired, "mail_reconciliation_required"},
		{mailworker.ErrRevokedAfterUncertain, "mail_revoked_after_uncertain"},
		{mailworker.ErrRecipientMissing, "mail_recipient_missing"},
		{mailworker.ErrSourceUnavailable, "mail_source_unavailable"},
	} {
		re, ok := tc.err.(jobs.ReasonError) //nolint:errorlint // direct assertion matches jobs.directSafeReason contract
		if !ok || re.JobReason() != tc.want || tc.err.Error() != tc.want {
			t.Fatalf("sentinel %v does not satisfy jobs.ReasonError(%q)", tc.err, tc.want)
		}
		if got := mailworker.ReportErrorCode(tc.want); got != tc.want {
			t.Fatalf("stored reason %q reported as %q", tc.want, got)
		}
		if _, wraps := tc.err.(interface{ Unwrap() error }); wraps {
			t.Fatalf("sentinel %v must not implement Unwrap() error", tc.err)
		}
		if _, wraps := tc.err.(interface{ Unwrap() []error }); wraps {
			t.Fatalf("sentinel %v must not implement Unwrap() []error", tc.err)
		}
	}
	var nilSend *mailworker.SendError
	if nilSend.Error() != "mail_unconfirmed" {
		t.Fatalf("nil SendError.Error() = %q, want mail_unconfirmed", nilSend.Error())
	}
	for _, tc := range []struct {
		kind mailworker.OutcomeKind
		want error
	}{
		{mailworker.OutcomeRejectedPermanent, mailworker.ErrRejected},
		{mailworker.OutcomeRetryableConfig, mailworker.ErrAuthOrDomain},
		{mailworker.OutcomeRateLimited, mailworker.ErrRateLimited},
		{mailworker.OutcomeUnavailable, mailworker.ErrUnavailable},
		{mailworker.OutcomeConcurrent, mailworker.ErrConcurrent},
		{mailworker.OutcomeConflict, mailworker.ErrConflict},
		{mailworker.OutcomeUnconfirmed, mailworker.ErrUnconfirmed},
		{mailworker.OutcomeInvalidReply, mailworker.ErrInvalidReply},
		{mailworker.OutcomeKind(0), mailworker.ErrUnconfirmed},
		{mailworker.OutcomeKind(99), mailworker.ErrUnconfirmed},
	} {
		se := &mailworker.SendError{Kind: tc.kind}
		if !errors.Is(se, tc.want) || se.Error() != tc.want.Error() {
			t.Fatalf("SendError{Kind:%d} = (%v, %q), want %v", tc.kind, se, se.Error(), tc.want)
		}
	}
	if got := mailworker.ReportErrorCode(""); got != "mail_unknown" {
		t.Fatalf("ReportErrorCode empty = %q, want mail_unknown", got)
	}
	if got := mailworker.ReportErrorCode("custom_error"); got != "mail_unknown" {
		t.Fatalf("ReportErrorCode unknown = %q, want mail_unknown", got)
	}
	if p := mailworker.Retry(nil); !errors.Is(p.RetryErr, mailworker.ErrUnavailable) {
		t.Fatalf("Retry(nil) = %+v, want ErrUnavailable", p)
	}
}

func TestCheckAccessNilPool(t *testing.T) {
	if err := mailworker.CheckAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrAccess", err)
	}
}
