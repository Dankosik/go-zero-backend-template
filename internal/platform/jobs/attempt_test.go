package jobs

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/oteltest"
)

type testReasonError string

func (e testReasonError) Error() string     { return string(e) }
func (e testReasonError) JobReason() string { return string(e) }

func TestAttemptMiddlewareOutcomesAndRedaction(t *testing.T) {
	const secret = "SECRET_JOB_CANARY_9911"
	mw, ok := attemptMiddleware().(rivertype.WorkerMiddleware)
	if !ok {
		t.Fatal("attemptMiddleware did not return rivertype.WorkerMiddleware")
	}
	job := &rivertype.JobRow{
		ID:          42,
		Queue:       "mail",
		Kind:        "mail_send_v1",
		Attempt:     1,
		MaxAttempts: 3,
		ScheduledAt: time.Now(),
	}

	t.Run("success", func(t *testing.T) {
		logs := captureLogs(t)
		reader := oteltest.RecordMetrics(t)
		spans := oteltest.RecordSpans(t)

		if err := mw.Work(t.Context(), job, func(context.Context) error { return nil }); err != nil {
			t.Fatalf("Work returned %v", err)
		}
		if !strings.Contains(logs.String(), `"outcome":"success"`) {
			t.Fatalf("missing success attempt log: %s", logs.String())
		}
		if !strings.Contains(logs.String(), `"reason":""`) {
			t.Fatalf("success reason is not empty: %s", logs.String())
		}
		if len(spans.Ended()) != 1 {
			t.Fatalf("ended spans = %d, want 1", len(spans.Ended()))
		}
		metrics := oteltest.CollectMetrics(t, reader)
		_, hasAttempts := metrics["jobs_attempts_total"]
		_, hasDuration := metrics["jobs_attempt_duration_seconds"]
		if !hasAttempts || !hasDuration {
			t.Fatalf("missing job metrics: attempts=%t duration=%t", hasAttempts, hasDuration)
		}
	})

	t.Run("panic_recovered_and_redacted", func(t *testing.T) {
		logs := captureLogs(t)
		oteltest.RecordMetrics(t)
		spans := oteltest.RecordSpans(t)

		err := mw.Work(t.Context(), job, func(context.Context) error {
			panic("boom " + secret)
		})
		if err == nil || err.Error() != "job_panic" {
			t.Fatalf("panic returned %v, want job_panic", err)
		}
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("panic secret leaked in logs: %s", logs.String())
		}
		if !strings.Contains(logs.String(), `"outcome":"panic"`) || !strings.Contains(logs.String(), `"river job panic"`) {
			t.Fatalf("missing panic logs: %s", logs.String())
		}
		if len(spans.Ended()) != 1 || spans.Ended()[0].Status().Description != "job_panic" {
			t.Fatalf("unexpected panic span: %+v", spans.Ended())
		}
	})

	t.Run("snooze_and_cancel_passthrough_with_redaction", func(t *testing.T) {
		captureLogs(t)
		oteltest.RecordMetrics(t)
		spans := oteltest.RecordSpans(t)

		for _, duration := range []time.Duration{30 * time.Second, 0} {
			snoozeErr := mw.Work(t.Context(), job, func(context.Context) error {
				return river.JobSnooze(duration)
			})
			snoozed, ok := errors.AsType[*river.JobSnoozeError](snoozeErr)
			if !ok || snoozed.Duration != duration {
				t.Fatalf("snooze returned %v, want %s JobSnoozeError", snoozeErr, duration)
			}
		}

		cancelReasonErr := mw.Work(t.Context(), job, func(context.Context) error {
			return river.JobCancel(testReasonError("mail_permanent"))
		})
		cancelled, ok := errors.AsType[*river.JobCancelError](cancelReasonErr)
		if !ok || cancelled.Unwrap().Error() != "mail_permanent" {
			t.Fatalf("cancel with ReasonError returned %v", cancelReasonErr)
		}

		cancelSecretErr := mw.Work(t.Context(), job, func(context.Context) error {
			return river.JobCancel(errors.New("bad " + secret))
		})
		cancelledSecret, ok := errors.AsType[*river.JobCancelError](cancelSecretErr)
		if !ok || cancelledSecret.Unwrap().Error() != "job_failed" || strings.Contains(cancelSecretErr.Error(), secret) {
			t.Fatalf("cancel secret leaked: %v", cancelSecretErr)
		}
		wantReasons := []string{"job_snoozed", "job_snoozed", "mail_permanent", "job_failed"}
		ended := spans.Ended()
		if len(ended) != len(wantReasons) {
			t.Fatalf("ended spans = %d, want %d", len(ended), len(wantReasons))
		}
		for i, want := range wantReasons {
			if got := ended[i].Status().Description; got != want {
				t.Errorf("span %d status description = %q, want %q", i, got, want)
			}
		}
	})

	t.Run("error_classification", func(t *testing.T) {
		captureLogs(t)
		oteltest.RecordMetrics(t)

		canceled, stop := context.WithCancel(t.Context())
		stop()
		remoteCtx, remoteStop := context.WithCancelCause(t.Context())
		remoteStop(rivertype.ErrJobCancelledRemotely)

		for _, tc := range []struct {
			name     string
			ctx      context.Context
			in       error
			wantText string
			wantCanc bool
		}{
			{"reason_error_wrapped", t.Context(), fmt.Errorf("wrap %s: %w", secret, testReasonError("mail_rate_limited")), "mail_rate_limited", false},
			{"invalid_reason_token", t.Context(), testReasonError("BAD TOKEN " + secret), "job_failed", false},
			{"commit_unknown", t.Context(), fmt.Errorf("%s: %w", secret, postgres.ErrCommitUnknown), "job_commit_unknown", false},
			{"pg_target", t.Context(), postgres.ErrTarget, "job_target_rejected", false},
			{"pg_timeout", t.Context(), &pgconn.PgError{Code: pgerrcode.QueryCanceled}, "job_db_timeout", false},
			{"pg_unavailable", t.Context(), &pgconn.PgError{Code: pgerrcode.TooManyConnections}, "job_db_unavailable", false},
			{"raw_secret", t.Context(), errors.New("raw " + secret), "job_failed", false},
			{"context_canceled", canceled, fmt.Errorf("wait: %w", context.Canceled), context.Canceled.Error(), false},
			{"remote_cancel_reason", remoteCtx, testReasonError("mail_retryable"), "mail_retryable", true},
			{"remote_cancel_commit_unknown", remoteCtx, fmt.Errorf("%s: %w", secret, postgres.ErrCommitUnknown), "job_failed", true},
			{"remote_cancel_snooze", remoteCtx, river.JobSnooze(time.Second), "job_failed", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spans := oteltest.RecordSpans(t)
				got := mw.Work(tc.ctx, job, func(context.Context) error { return tc.in })
				if len(spans.Ended()) != 1 || spans.Ended()[0].Status().Description != tc.wantText {
					t.Fatalf("unexpected span, want status description %q: %+v", tc.wantText, spans.Ended())
				}
				if strings.Contains(got.Error(), secret) {
					t.Fatalf("secret leaked in error %q", got.Error())
				}
				if tc.wantCanc {
					c, ok := errors.AsType[*river.JobCancelError](got)
					if !ok || c.Unwrap().Error() != tc.wantText {
						t.Fatalf("got %v, want JobCancel(%q)", got, tc.wantText)
					}
					return
				}
				if got.Error() != tc.wantText {
					t.Fatalf("got %q, want %q", got.Error(), tc.wantText)
				}
			})
		}
	})
}
