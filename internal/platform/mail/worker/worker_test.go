package mailworker_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/mail"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres/postgrestest"
)

type stubSender struct{}

func (stubSender) Send(context.Context, mail.Message) (mail.Receipt, error) {
	return mail.Receipt{Provider: "stub", MessageID: "msg-1"}, nil
}

func TestMailAccessDistinguishesClosedPoolAndDeadline(t *testing.T) {
	pool := postgrestest.ClosedPool(t)
	if err := mailworker.CheckAccess(t.Context(), pool); err == nil || errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("closed pool returned %v", err)
	}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := mailworker.CheckAccess(ctx, pool); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired startup returned %v", err)
	}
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
			name: "missing_sender_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, PrepareTx: dummyPrepareTx},
			ok:   false,
		},
		{
			name: "no_source_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}},
			ok:   false,
		},
		{
			name: "prepare_tx_only_valid",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, PrepareTx: dummyPrepareTx},
			ok:   true,
		},
		{
			name: "prepare_only_valid",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Prepare: dummyPrepare},
			ok:   true,
		},
		{
			name: "both_sources_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Prepare: dummyPrepare, PrepareTx: dummyPrepareTx},
			ok:   false,
		},
		{
			name: "negative_prepare_timeout_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Prepare: dummyPrepare, PrepareTimeout: -time.Millisecond},
			ok:   false,
		},
		{
			name: "excessive_prepare_timeout_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Prepare: dummyPrepare, PrepareTimeout: 4 * time.Second},
			ok:   false,
		},
		{
			name: "excessive_send_timeout_rejected",
			w:    &mailworker.Worker{Pool: dummyPool, Sender: stubSender{}, Prepare: dummyPrepare, SendTimeout: 8 * time.Second},
			ok:   false,
		},
		{
			name: "combined_timeout_over_budget_rejected",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Sender:         stubSender{},
				Prepare:        dummyPrepare,
				PrepareTimeout: 3 * time.Second,
				SendTimeout:    6 * time.Second,
			},
			ok: false,
		},
		{
			name: "combined_timeout_within_budget_valid",
			w: &mailworker.Worker{
				Pool:           dummyPool,
				Sender:         stubSender{},
				Prepare:        dummyPrepare,
				PrepareTimeout: 2 * time.Second,
				SendTimeout:    6 * time.Second,
			},
			ok: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.w.ValidateWorker()
			if tc.ok && err != nil {
				t.Fatalf("ValidateWorker() = %v, want nil", err)
			}
			if !tc.ok && !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("ValidateWorker() = %v, want jobs.ErrRegistry", err)
			}
		})
	}
}

func TestOnlyExplicitCancellationStopsDelivery(t *testing.T) {
	if _, ok := (mailworker.Prepared{}).CancelReason(); ok {
		t.Fatal("empty preparation cancelled delivery")
	}
	if reason, ok := mailworker.Cancel("").CancelReason(); !ok || reason != "" {
		t.Fatal("explicit cancellation lost")
	}
}

func TestInvalidDeliveryIDCancelsJob(t *testing.T) {
	w := &mailworker.Worker{
		Pool:   &pgxpool.Pool{},
		Sender: stubSender{},
		Prepare: func(context.Context, mailworker.Delivery) (mailworker.Prepared, error) {
			return mailworker.Cancel("noop"), nil
		},
	}
	err := w.Work(t.Context(), &river.Job[mailenqueue.Args]{Args: mailenqueue.Args{DeliveryID: "not-a-uuid"}})
	cancelErr, ok := errors.AsType[*river.JobCancelError](err)
	if !ok || !errors.Is(cancelErr, mail.ErrPermanent) {
		t.Fatalf("Work() = %v, want JobCancel(ErrPermanent)", err)
	}
}

func TestResolveWorkerCount(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured int
		want       int
		wantErr    error
	}{
		{name: "default", configured: 0, want: 2},
		{name: "minimum", configured: 1, want: 1},
		{name: "maximum", configured: 10, want: 10},
		{name: "below minimum", configured: -1, wantErr: jobs.ErrConfig},
		{name: "above maximum", configured: 11, wantErr: jobs.ErrConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := mailworker.ResolveWorkerCount(tc.configured)
			if got != tc.want || !errors.Is(err, tc.wantErr) {
				t.Fatalf("ResolveWorkerCount(%d) = (%d, %v), want (%d, %v)", tc.configured, got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestReasonErrorsImplementJobReason(t *testing.T) {
	rl := &mail.RateLimitError{RetryAfter: 3 * time.Second}
	if !errors.Is(rl, mail.ErrRateLimited) {
		t.Fatalf("RateLimitError does not match ErrRateLimited")
	}
	for _, err := range []jobs.ReasonError{
		mail.ErrRetryable,
		mail.ErrPermanent,
		mail.ErrRateLimited,
		mailworker.ErrRenderFailed,
		mailworker.ErrRecipientMissing,
		mailworker.ErrSourceUnavailable,
		rl,
	} {
		if err.JobReason() == "" || err.Error() != err.JobReason() {
			t.Fatalf("invalid reason error: Error=%q JobReason=%q", err.Error(), err.JobReason())
		}
	}
	if err := mailworker.CheckAccess(t.Context(), nil); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want jobs.ErrAccess", err)
	}
}
