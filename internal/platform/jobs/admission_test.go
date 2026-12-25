package jobs

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
)

func TestLateAdmissionWaitsForRiverStopWithinDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, stop := context.WithCancel(t.Context())
		stop()
		a := admission{done: parent.Done()}
		next := func(context.Context) error {
			t.Fatal("late claim entered the worker")
			return nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(config().SoftStopTimeout, cancel)
		if err := a.work(ctx, nil, nil, next); !errors.Is(err, context.Canceled) || ctx.Err() == nil {
			t.Errorf("returned %v before River cancelled the attempt", err)
		}
		start := time.Now()
		if err := a.work(t.Context(), nil, nil, next); err == nil || time.Since(start) >= 3*time.Second {
			t.Errorf("late admission without River cancellation returned %v after %v", err, time.Since(start))
		}
		mailSoftStop, mailDrain := 6*time.Second, 8*time.Second
		mailAdmission := admission{done: parent.Done(), stopWait: mailSoftStop + (mailDrain-mailSoftStop)/2}
		mailCtx, mailCancel := context.WithCancel(t.Context())
		time.AfterFunc(mailSoftStop, mailCancel)
		if err := mailAdmission.work(mailCtx, nil, nil, next); !errors.Is(err, context.Canceled) || mailCtx.Err() == nil {
			t.Errorf("mail late admission returned %v before 6s SoftStopTimeout", err)
		}
		mailStart := time.Now()
		if err := mailAdmission.work(t.Context(), nil, nil, next); err == nil || time.Since(mailStart) <= mailSoftStop || time.Since(mailStart) >= mailDrain {
			t.Errorf("mail late admission without cancel returned %v after %v", err, time.Since(mailStart))
		}
	})
}

type testReasonError string

func (r testReasonError) Error() string     { return string(r) }
func (r testReasonError) JobReason() string { return string(r) }

type mismatchedReasonError struct {
	msg, code string
}

func (r mismatchedReasonError) Error() string     { return r.msg }
func (r mismatchedReasonError) JobReason() string { return r.code }

type sliceReasonError struct {
	code string
	tags []string
}

func (r sliceReasonError) Error() string     { return r.code }
func (r sliceReasonError) JobReason() string { return r.code }

type wrappingReasonError struct {
	code string
	err  error
}

func (r wrappingReasonError) Error() string     { return r.code }
func (r wrappingReasonError) JobReason() string { return r.code }
func (r wrappingReasonError) Unwrap() error     { return r.err }

type multiWrappingReasonError struct {
	code string
	errs []error
}

func (r multiWrappingReasonError) Error() string     { return r.code }
func (r multiWrappingReasonError) JobReason() string { return r.code }
func (r multiWrappingReasonError) Unwrap() []error   { return r.errs }

type ptrReasonError struct {
	code string
}

func (r *ptrReasonError) Error() string     { return r.code }
func (r *ptrReasonError) JobReason() string { return r.code }

type funcReasonError func() string

func (f funcReasonError) Error() string {
	if f == nil {
		return "nil_func_reason"
	}
	return f()
}

func (f funcReasonError) JobReason() string { return f.Error() }

type panickingReasonError struct{}

func (panickingReasonError) Error() string     { panic("private reason panic") }
func (panickingReasonError) JobReason() string { panic("private reason panic") }

type snoozeSmugglingReasonError string

func (e snoozeSmugglingReasonError) Error() string     { return string(e) }
func (e snoozeSmugglingReasonError) JobReason() string { return string(e) }
func (snoozeSmugglingReasonError) As(target any) bool {
	if dst, ok := target.(**river.JobSnoozeError); ok {
		*dst = &river.JobSnoozeError{Duration: time.Hour}
		return true
	}
	return false
}

type nonComparableWrapError struct {
	err  error
	tags []string
}

func (nonComparableWrapError) Error() string   { return "non-comparable private" }
func (e nonComparableWrapError) Unwrap() error { return e.err }

func TestAdmissionDistinguishesInterruptionFromWorkerFailure(t *testing.T) {
	log := logtest.NewCollector(t)
	local.InstallSafeLogger()
	cause := errors.New("stop")
	private := errors.New("private")
	customReason := testReasonError("payment_unconfirmed")
	nonComparableReason := sliceReasonError{code: "payment_processing", tags: []string{"private"}}
	for _, tc := range []struct {
		returned, want error
		outcome        string
	}{
		{fmt.Errorf("private: %w", context.Canceled), context.Canceled, "interrupted"},
		{fmt.Errorf("private: %w", cause), context.Canceled, "interrupted"},
		{errors.Join(context.Canceled, private), errFailed, "failed"},
		{private, errFailed, "failed"},
		{river.JobCancel(private), river.JobCancel(errFailed), "cancelled"},
		{fmt.Errorf("private: %w", river.JobCancel(private)), river.JobCancel(errFailed), "cancelled"},
		{errors.Join(river.JobCancel(private), private), errFailed, "failed"},
		{customReason, safeTokenError("payment_unconfirmed"), "failed"},
		{fmt.Errorf("private: %w", customReason), safeTokenError("payment_unconfirmed"), "failed"},
		{river.JobCancel(customReason), river.JobCancel(safeTokenError("payment_unconfirmed")), "cancelled"},
		{fmt.Errorf("private: %w", river.JobCancel(customReason)), river.JobCancel(safeTokenError("payment_unconfirmed")), "cancelled"},
		{river.JobCancel(fmt.Errorf("private: %w", customReason)), river.JobCancel(safeTokenError("payment_unconfirmed")), "cancelled"},
		{river.JobCancel(errors.Join(customReason, private)), river.JobCancel(errFailed), "cancelled"},
		{errors.Join(river.JobCancel(customReason), private), errFailed, "failed"},
		{errors.Join(customReason, private), errFailed, "failed"},
		{fmt.Errorf("private: %w", errors.Join(customReason, private)), errFailed, "failed"},
		{nonComparableReason, safeTokenError("payment_processing"), "failed"},
		{snoozeSmugglingReasonError("payment_unconfirmed"), safeTokenError("payment_unconfirmed"), "failed"},
		{wrappingReasonError{code: "payment_unconfirmed", err: river.JobCancel(private)}, river.JobCancel(errFailed), "cancelled"},
		{wrappingReasonError{code: "payment_unconfirmed", err: river.JobSnooze(time.Hour)}, errFailed, "failed"},
		{wrappingReasonError{code: "payment_unconfirmed", err: private}, errFailed, "failed"},
		{multiWrappingReasonError{code: "payment_unconfirmed", errs: []error{private}}, errFailed, "failed"},
		{testReasonError("a"), safeTokenError("a"), "failed"},
		{testReasonError(strings.Repeat("a", 64)), safeTokenError(strings.Repeat("a", 64)), "failed"},
		{testReasonError(""), errFailed, "failed"},
		{testReasonError("_leading"), errFailed, "failed"},
		{testReasonError("UPPER_private"), errFailed, "failed"},
		{testReasonError("valid_code\n"), errFailed, "failed"},
		{testReasonError(strings.Repeat("a", 65)), errFailed, "failed"},
		{testReasonError("aб"), errFailed, "failed"},
		{mismatchedReasonError{msg: "private leak", code: "payment_conflict"}, errFailed, "failed"},
		{(*ptrReasonError)(nil), errFailed, "failed"},
		{funcReasonError(nil), errFailed, "failed"},
		{panickingReasonError{}, errFailed, "failed"},
		{river.JobCancel(panickingReasonError{}), river.JobCancel(errFailed), "cancelled"},
		{fmt.Errorf("private: %w", (*river.JobCancelError)(nil)), errFailed, "failed"},
		{errors.Join((*river.JobCancelError)(nil), postgres.ErrCommitUnknown), errCommitUnknown, "failed"},
		{errors.Join(private, (*pgconn.PgError)(nil), postgres.ErrCommitUnknown), errCommitUnknown, "failed"},
		{errors.Join((*pgconn.PgError)(nil), &pgconn.PgError{Code: "57P01", Detail: "private"}), errDBUnavailable, "failed"},
		{&pgconn.ConnectError{}, errDBUnavailable, "failed"},
		{river.JobCancel(nil), river.JobCancel(errFailed), "cancelled"},
		{fmt.Errorf("private: %w", postgres.ErrCommitUnknown), errCommitUnknown, "failed"},
		{fmt.Errorf("private: %w", postgres.ErrTarget), errTargetRejected, "failed"},
		{&pgconn.PgError{Code: "57P01", Detail: "private"}, errDBUnavailable, "failed"},
		{context.DeadlineExceeded, errDBTimeout, "failed"},
		{nil, errPanic, "panic"},
	} {
		log.Reset()
		parent, stop := context.WithCancel(t.Context())
		ctx, cancel := context.WithCancelCause(t.Context())
		a := admission{done: parent.Done()}
		err := a.work(ctx, &rivertype.JobRow{}, nil, func(context.Context) error {
			stop()
			cancel(cause)
			if tc.returned == nil {
				panic(private)
			}
			return tc.returned
		})
		if err == nil || err.Error() != tc.want.Error() {
			t.Errorf("worker returned %v, got %v, want %v", tc.returned, err, tc.want)
		}
		if !errors.Is(err, tc.want) {
			t.Errorf("worker returned %v, errors.Is(%v, %v) = false", tc.returned, err, tc.want)
		}
		if strings.Contains(fmt.Sprintf("%#v", err), "private") {
			t.Errorf("worker returned %v, sanitized error %#v retained private detail", tc.returned, err)
		}
		if _, ok := errors.AsType[*river.JobSnoozeError](err); ok {
			t.Errorf("worker returned %v, sanitized error smuggled JobSnoozeError", tc.returned)
		}
		wantReason := tc.want.Error()
		if tc.outcome == "cancelled" {
			wantReason = errors.Unwrap(tc.want).Error()
		}
		var entry struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		}
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != tc.outcome || entry.Reason != wantReason || strings.Contains(log.String(), "private") {
			t.Errorf("worker returned %v, unexpected attempt log %s", tc.returned, log.String())
		}
	}
}

func TestAdmissionCorrelatesTraceAndOpRef(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	log := logtest.NewCollector(t)
	const parentTrace = "0123456789abcdef0123456789abcdef"
	const parentSpan = "0123456789abcdef"
	const opRef = "fedcba9876543210"
	meta := []byte(`{"traceparent":"00-` + parentTrace + `-` + parentSpan + `-01","op_ref":"` + opRef + `"}`)
	now := time.Now()
	a := admission{done: t.Context().Done()}

	var gotRef string
	job1 := &rivertype.JobRow{ID: 42, Queue: "default", Kind: "invitation_dispatch_v1", Attempt: 1, MaxAttempts: 3, CreatedAt: now, ScheduledAt: now, Metadata: meta}
	if err := a.work(t.Context(), job1, nil, func(ctx context.Context) error {
		gotRef = local.OperationRef(ctx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if gotRef != opRef {
		t.Fatalf("op_ref = %q, want %q", gotRef, opRef)
	}
	var entry1 struct {
		JobID       int64  `json:"job_id"`
		MaxAttempts int    `json:"max_attempts"`
		Exhausted   bool   `json:"exhausted"`
		OpRef       string `json:"op_ref"`
		Trace       string `json:"trace"`
		Span        string `json:"span"`
	}
	if err := json.Unmarshal(log.Bytes(), &entry1); err != nil {
		t.Fatal(err)
	}
	if entry1.JobID != 42 || entry1.MaxAttempts != 3 || entry1.Exhausted || entry1.OpRef != opRef || entry1.Trace != parentTrace || len(entry1.Span) != 16 {
		t.Fatalf("unexpected attempt 1 log: %+v", entry1)
	}

	log.Reset()
	recorder.Reset()
	job2 := &rivertype.JobRow{ID: 42, Queue: "default", Kind: "invitation_dispatch_v1", Attempt: 3, MaxAttempts: 3, CreatedAt: now, ScheduledAt: now, Metadata: meta}
	_ = a.work(t.Context(), job2, nil, func(context.Context) error { return errors.New("private error") })
	var entry2 struct {
		Exhausted bool   `json:"exhausted"`
		OpRef     string `json:"op_ref"`
		Trace     string `json:"trace"`
	}
	if err := json.Unmarshal(log.Bytes(), &entry2); err != nil {
		t.Fatal(err)
	}
	if !entry2.Exhausted || entry2.OpRef != opRef || entry2.Trace == parentTrace {
		t.Fatalf("expected exhausted retry with fresh linked trace, got %+v", entry2)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || len(spans[0].Links()) != 1 || spans[0].Links()[0].SpanContext.TraceID().String() != parentTrace {
		t.Fatalf("expected retry span linked to %s, got %+v", parentTrace, spans)
	}

	log.Reset()
	recorder.Reset()
	boundaryJob := &rivertype.JobRow{ID: 43, Queue: "default", Kind: "invitation_dispatch_v1", Attempt: 1, MaxAttempts: 3, CreatedAt: now, ScheduledAt: now.Add(time.Second), Metadata: meta}
	if err := a.work(t.Context(), boundaryJob, nil, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	boundarySpans := recorder.Ended()
	if len(boundarySpans) != 1 || boundarySpans[0].SpanContext().TraceID().String() != parentTrace || len(boundarySpans[0].Links()) != 0 {
		t.Fatalf("expected 1s boundary attempt-1 job to remain child span of %s, got %+v", parentTrace, boundarySpans)
	}

	log.Reset()
	recorder.Reset()
	delayedJob := &rivertype.JobRow{ID: 44, Queue: "default", Kind: "invitation_dispatch_v1", Attempt: 1, MaxAttempts: 3, CreatedAt: now, ScheduledAt: now.Add(time.Second + time.Millisecond), Metadata: meta}
	if err := a.work(t.Context(), delayedJob, nil, func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	delayedSpans := recorder.Ended()
	if len(delayedSpans) != 1 ||
		delayedSpans[0].SpanContext().TraceID().String() == parentTrace ||
		delayedSpans[0].Parent().IsValid() ||
		len(delayedSpans[0].Links()) != 1 ||
		delayedSpans[0].Links()[0].SpanContext.TraceID().String() != parentTrace ||
		delayedSpans[0].Links()[0].SpanContext.SpanID().String() != parentSpan {
		t.Fatalf("expected delayed attempt-1 span linked to %s/%s without parent, got %+v", parentTrace, parentSpan, delayedSpans)
	}
}

type testBoundedArgs struct{}

func (testBoundedArgs) Kind() string { return "bounded_unit_v1" }

type testBoundedWorker struct {
	river.WorkerDefaults[testBoundedArgs]
	mw   func(*rivertype.JobRow) []rivertype.WorkerMiddleware
	work func(context.Context, *river.Job[testBoundedArgs]) error
}

func (w *testBoundedWorker) Middleware(job *rivertype.JobRow) []rivertype.WorkerMiddleware {
	if w.mw != nil {
		return w.mw(job)
	}
	return nil
}

func (*testBoundedWorker) Timeout(*river.Job[testBoundedArgs]) time.Duration {
	return -1
}

func (*testBoundedWorker) NextRetry(*river.Job[testBoundedArgs]) time.Time {
	return time.Now().Add(time.Hour)
}

func (w *testBoundedWorker) Work(ctx context.Context, job *river.Job[testBoundedArgs]) error {
	return w.work(ctx, job)
}

func TestBoundedWorkerAdmissionCoversLateStopRemoteCancelAndNilMiddleware(t *testing.T) {
	t.Run("late_admission_skips_worker_middleware", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			parent, stop := context.WithCancel(t.Context())
			stop()
			bw := boundedWorker[testBoundedArgs]{
				Worker: &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						t.Fatal("worker.Middleware invoked during late admission")
						return nil
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error {
						t.Fatal("worker.Work invoked during late admission")
						return nil
					},
				},
				admission: &admission{done: parent.Done()},
			}
			if got := bw.Timeout(&river.Job[testBoundedArgs]{}); got != inheritClientTimeout {
				t.Fatalf("boundedWorker.Timeout() = %v, want %v", got, inheritClientTimeout)
			}
			if !bw.NextRetry(&river.Job[testBoundedArgs]{}).IsZero() {
				t.Fatal("boundedWorker did not override custom NextRetry")
			}
			mws := bw.Middleware(&rivertype.JobRow{})
			if len(mws) != 1 {
				t.Fatalf("expected 1 outer middleware, got %d", len(mws))
			}
			ctx, cancel := context.WithCancel(t.Context())
			time.AfterFunc(config().SoftStopTimeout, cancel)
			err := mws[0].Work(ctx, &rivertype.JobRow{}, func(context.Context) error {
				t.Fatal("next invoked during late admission")
				return nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("late admission returned %v, want context.Canceled", err)
			}
		})
	})

	t.Run("remote_cancel_reports_cancelled", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			cause      error
			returned   error
			wantReason string
		}{
			{"context_canceled", rivertype.ErrJobCancelledRemotely, context.Canceled, "job_failed"},
			{"commit_unknown", rivertype.ErrJobCancelledRemotely, postgres.ErrCommitUnknown, "job_failed"},
			{"panicking_reason", rivertype.ErrJobCancelledRemotely, panickingReasonError{}, "job_failed"},
			{"joined_typed_nil_cause", errors.Join((*river.JobCancelError)(nil), rivertype.ErrJobCancelledRemotely), errors.New("private"), "job_failed"},
			{"wrapped_safe_reason", rivertype.ErrJobCancelledRemotely, fmt.Errorf("private: %w", testReasonError("publication_unconfirmed")), "publication_unconfirmed"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				log := logtest.NewCollector(t)
				local.InstallSafeLogger()
				ctx, cancel := context.WithCancelCause(t.Context())
				a := admission{done: t.Context().Done()}
				err := a.work(ctx, &rivertype.JobRow{Attempt: 3, MaxAttempts: 3}, nil, func(context.Context) error {
					cancel(tc.cause)
					return tc.returned
				})
				if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || cancelErr.Unwrap().Error() != tc.wantReason {
					t.Fatalf("remote cancel (%s) returned %v, want JobCancel(%s)", tc.name, err, tc.wantReason)
				}
				var entry struct {
					Outcome   string `json:"outcome"`
					Reason    string `json:"reason"`
					Exhausted bool   `json:"exhausted"`
				}
				if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "cancelled" || entry.Reason != tc.wantReason || entry.Exhausted || strings.Contains(log.String(), "private") {
					t.Fatalf("unexpected remote cancel (%s) log %s", tc.name, log.String())
				}
			})
		}
	})

	t.Run("guard_next_rejects_duplicate_call_and_cancels_after_work", func(t *testing.T) {
		log := logtest.NewCollector(t)
		local.InstallSafeLogger()
		workCalls := 0
		bw := boundedWorker[testBoundedArgs]{
			Worker: &testBoundedWorker{
				mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
					return []rivertype.WorkerMiddleware{
						river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
							if err := next(ctx); err != nil {
								return err
							}
							_ = next(ctx)
							return nil
						}),
					}
				},
				work: func(context.Context, *river.Job[testBoundedArgs]) error {
					workCalls++
					return nil
				},
			},
			admission: &admission{done: t.Context().Done()},
		}
		err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(ctx context.Context) error {
			return bw.Work(ctx, &river.Job[testBoundedArgs]{})
		})
		if workCalls != 1 {
			t.Fatalf("workCalls = %d, want 1", workCalls)
		}
		if _, ok := errors.AsType[*river.JobCancelError](err); !ok || errors.Unwrap(err).Error() != "job_failed" {
			t.Fatalf("duplicate next returned %v, want JobCancel(job_failed)", err)
		}
		var entry struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		}
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "cancelled" || entry.Reason != "job_failed" {
			t.Fatalf("unexpected log %s", log.String())
		}
	})

	t.Run("middleware_cannot_downgrade_work_job_cancel_to_retry", func(t *testing.T) {
		log := logtest.NewCollector(t)
		local.InstallSafeLogger()
		bw := boundedWorker[testBoundedArgs]{
			Worker: &testBoundedWorker{
				mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
					return []rivertype.WorkerMiddleware{
						river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
							_ = next(ctx)
							return errors.New("cleanup error private")
						}),
					}
				},
				work: func(context.Context, *river.Job[testBoundedArgs]) error {
					return river.JobCancel(testReasonError("mail_conflict"))
				},
			},
			admission: &admission{done: t.Context().Done()},
		}
		err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(ctx context.Context) error {
			return bw.Work(ctx, &river.Job[testBoundedArgs]{})
		})
		if _, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(err, safeTokenError("mail_conflict")) {
			t.Fatalf("downgraded work cancel returned %v, want JobCancel(mail_conflict)", err)
		}
		var entry struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		}
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "cancelled" || entry.Reason != "mail_conflict" {
			t.Fatalf("unexpected log %s", log.String())
		}
	})

	t.Run("live_context_canceled_error_consumes_attempt", func(t *testing.T) {
		log := logtest.NewCollector(t)
		local.InstallSafeLogger()
		a := admission{done: t.Context().Done()}
		err := a.work(t.Context(), &rivertype.JobRow{}, nil, func(context.Context) error {
			return fmt.Errorf("private: %w", context.Canceled)
		})
		if !errors.Is(err, errFailed) {
			t.Fatalf("live context canceled error returned %v, want errFailed", err)
		}
		var entry struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		}
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "failed" || entry.Reason != "job_failed" || strings.Contains(log.String(), "private") {
			t.Fatalf("unexpected live context canceled log %s", log.String())
		}
	})

	t.Run("non_comparable_context_cause_preserves_inner_reason", func(t *testing.T) {
		log := logtest.NewCollector(t)
		local.InstallSafeLogger()
		ctx, cancel := context.WithCancelCause(t.Context())
		nonComparableCause := nonComparableWrapError{err: errors.New("stop"), tags: []string{"private"}}
		a := admission{done: t.Context().Done()}
		err := a.work(ctx, &rivertype.JobRow{}, nil, func(context.Context) error {
			cancel(nonComparableCause)
			return nonComparableWrapError{err: testReasonError("payment_unconfirmed"), tags: []string{"private"}}
		})
		if !errors.Is(err, safeTokenError("payment_unconfirmed")) {
			t.Fatalf("non-comparable cause returned %v, want payment_unconfirmed", err)
		}
		var entry struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		}
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "failed" || entry.Reason != "payment_unconfirmed" || strings.Contains(log.String(), "private") {
			t.Fatalf("unexpected non-comparable cause log %s", log.String())
		}
	})

	t.Run("nil_middleware_element_fails_closed", func(t *testing.T) {
		log := logtest.NewCollector(t)
		local.InstallSafeLogger()
		bw := boundedWorker[testBoundedArgs]{
			Worker: &testBoundedWorker{
				mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
					return []rivertype.WorkerMiddleware{nil}
				},
				work: func(context.Context, *river.Job[testBoundedArgs]) error {
					t.Fatal("worker entered despite nil middleware")
					return nil
				},
			},
			admission: &admission{done: t.Context().Done()},
		}
		err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(context.Context) error {
			t.Fatal("next entered despite nil middleware")
			return nil
		})
		if !errors.Is(err, errFailed) {
			t.Fatalf("nil middleware returned %v, want errFailed", err)
		}
		var entry struct {
			Outcome string `json:"outcome"`
			Reason  string `json:"reason"`
		}
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "failed" || entry.Reason != "job_failed" {
			t.Fatalf("unexpected nil middleware log %s", log.String())
		}
	})
}

func runBoundedAttempt(t *testing.T, worker *testBoundedWorker) (*logtest.Buffer, error) {
	t.Helper()
	log := logtest.NewCollector(t)
	local.InstallSafeLogger()
	bw := boundedWorker[testBoundedArgs]{
		Worker:    worker,
		admission: &admission{done: t.Context().Done()},
	}
	err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(nextCtx context.Context) error {
		return bw.Work(nextCtx, &river.Job[testBoundedArgs]{})
	})
	return log, err
}

func assertAttemptLog(t *testing.T, log *logtest.Buffer, wantOutcome, wantReason, forbidden string) {
	t.Helper()
	var entry struct {
		Outcome string `json:"outcome"`
		Reason  string `json:"reason"`
	}
	if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != wantOutcome || entry.Reason != wantReason ||
		(forbidden != "" && strings.Contains(log.String(), forbidden)) {
		t.Fatalf("unexpected attempt log %s, want outcome=%q reason=%q", log.String(), wantOutcome, wantReason)
	}
}

func TestBoundedWorkerMiddlewareReconciliation(t *testing.T) {
	const privateMarker = "PRIVATE_UNIT_MARKER_9173"

	t.Run("failure_before_next_redacted_and_accounted", func(t *testing.T) {
		workCalls := 0
		log, err := runBoundedAttempt(t, &testBoundedWorker{
			mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
						return fmt.Errorf("pre-next denied: %s", privateMarker)
					}),
				}
			},
			work: func(context.Context, *river.Job[testBoundedArgs]) error {
				workCalls++
				return nil
			},
		})
		if workCalls != 0 || !errors.Is(err, errFailed) || strings.Contains(fmt.Sprintf("%#v", err), privateMarker) {
			t.Fatalf("pre-next failure got err=%v workCalls=%d, want errFailed/0", err, workCalls)
		}
		assertAttemptLog(t, log, "failed", "job_failed", privateMarker)
	})

	t.Run("outer_retry_cannot_reenter_inner_after_refusal", func(t *testing.T) {
		innerCalls, workCalls := 0, 0
		log, err := runBoundedAttempt(t, &testBoundedWorker{
			mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						if err := next(ctx); err != nil {
							return next(ctx)
						}
						return nil
					}),
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						innerCalls++
						if innerCalls == 1 {
							return errors.New(privateMarker)
						}
						return next(ctx)
					}),
				}
			},
			work: func(context.Context, *river.Job[testBoundedArgs]) error {
				workCalls++
				return nil
			},
		})
		if innerCalls != 1 || workCalls != 0 || !errors.Is(err, errFailed) {
			t.Fatalf("outer retry after refusal got innerCalls=%d workCalls=%d err=%v, want 1/0/errFailed", innerCalls, workCalls, err)
		}
		assertAttemptLog(t, log, "failed", "job_failed", privateMarker)
	})

	t.Run("middleware_skipping_next_with_nil_fails_closed", func(t *testing.T) {
		workCalls := 0
		log, err := runBoundedAttempt(t, &testBoundedWorker{
			mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
						return nil
					}),
				}
			},
			work: func(context.Context, *river.Job[testBoundedArgs]) error {
				workCalls++
				return nil
			},
		})
		if workCalls != 0 || !errors.Is(err, errFailed) {
			t.Fatalf("skip-next got workCalls=%d err=%v, want 0/errFailed", workCalls, err)
		}
		assertAttemptLog(t, log, "failed", "job_failed", "")
	})

	t.Run("panic_before_next_and_in_middleware_getter", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			mw   func(*rivertype.JobRow) []rivertype.WorkerMiddleware
		}{
			{
				name: "panic_in_middleware_work",
				mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
					return []rivertype.WorkerMiddleware{
						river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
							panic("pre-next panic " + privateMarker)
						}),
					}
				},
			},
			{
				name: "panic_in_middleware_getter",
				mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
					panic("getter panic " + privateMarker)
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				workCalls := 0
				log, err := runBoundedAttempt(t, &testBoundedWorker{
					mw: tc.mw,
					work: func(context.Context, *river.Job[testBoundedArgs]) error {
						workCalls++
						return nil
					},
				})
				if workCalls != 0 || !errors.Is(err, errPanic) || strings.Contains(fmt.Sprintf("%#v", err), privateMarker) {
					t.Fatalf("%s got workCalls=%d err=%v, want 0/errPanic", tc.name, workCalls, err)
				}
				assertAttemptLog(t, log, "panic", "job_panic", privateMarker)
			})
		}
	})

	t.Run("middleware_swallows_handler_failure", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			panicInWork bool
			wantErr     error
			wantOutcome string
			wantReason  string
		}{
			{"error", false, errFailed, "failed", "job_failed"},
			{"panic", true, errPanic, "panic", "job_panic"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				workCalls := 0
				log, err := runBoundedAttempt(t, &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) (err error) {
								defer func() {
									if recover() != nil {
										err = nil
									}
								}()
								_ = next(ctx)
								return nil
							}),
						}
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error {
						workCalls++
						if tc.panicInWork {
							panic("handler panic " + privateMarker)
						}
						return fmt.Errorf("handler boom: %s", privateMarker)
					},
				})
				if workCalls != 1 || !errors.Is(err, tc.wantErr) || strings.Contains(fmt.Sprintf("%#v", err), privateMarker) {
					t.Fatalf("swallowed %s got workCalls=%d err=%v, want 1/%v", tc.name, workCalls, err, tc.wantErr)
				}
				assertAttemptLog(t, log, tc.wantOutcome, tc.wantReason, privateMarker)
			})
		}
	})

	t.Run("post_next_panic_cancels_without_replay", func(t *testing.T) {
		workCalls := 0
		log, err := runBoundedAttempt(t, &testBoundedWorker{
			mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						if err := next(ctx); err != nil {
							return err
						}
						panic("post-next panic " + privateMarker)
					}),
				}
			},
			work: func(context.Context, *river.Job[testBoundedArgs]) error {
				workCalls++
				return nil
			},
		})
		if workCalls != 1 {
			t.Fatalf("workCalls = %d, want 1", workCalls)
		}
		if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(cancelErr, errPanic) || strings.Contains(fmt.Sprintf("%#v", err), privateMarker) {
			t.Fatalf("post-next panic got %v, want JobCancel(errPanic)", err)
		}
		assertAttemptLog(t, log, "cancelled", "job_panic", privateMarker)
	})

	t.Run("outer_middleware_swallowing_inner_post_work_failure_cancels", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			innerPanic bool
			wantInner  error
			wantReason string
		}{
			{"inner_error", false, errFailed, "job_failed"},
			{"inner_panic", true, errPanic, "job_panic"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				workCalls := 0
				log, err := runBoundedAttempt(t, &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) (err error) {
								defer func() {
									if recover() != nil {
										err = nil
									}
								}()
								_ = next(ctx)
								return nil
							}),
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
								if err := next(ctx); err != nil {
									return err
								}
								if tc.innerPanic {
									panic("inner post-work panic " + privateMarker)
								}
								return fmt.Errorf("inner post-work error: %s", privateMarker)
							}),
						}
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error {
						workCalls++
						return nil
					},
				})
				if workCalls != 1 {
					t.Fatalf("workCalls = %d, want 1", workCalls)
				}
				if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(cancelErr, tc.wantInner) {
					t.Fatalf("%s got %v, want JobCancel(%v)", tc.name, err, tc.wantInner)
				}
				assertAttemptLog(t, log, "cancelled", tc.wantReason, privateMarker)
			})
		}
	})

	t.Run("middleware_panic_preserves_worker_cancellation", func(t *testing.T) {
		workCalls := 0
		log, err := runBoundedAttempt(t, &testBoundedWorker{
			mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						defer func() { panic(privateMarker) }()
						return next(ctx)
					}),
				}
			},
			work: func(context.Context, *river.Job[testBoundedArgs]) error {
				workCalls++
				return river.JobCancel(testReasonError("payment_unconfirmed"))
			},
		})
		if workCalls != 1 {
			t.Fatalf("workCalls = %d, want 1", workCalls)
		}
		if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(cancelErr, safeTokenError("payment_unconfirmed")) {
			t.Fatalf("middleware panic after work cancel got %v, want JobCancel(payment_unconfirmed)", err)
		}
		assertAttemptLog(t, log, "cancelled", "payment_unconfirmed", privateMarker)
	})

	t.Run("post_work_error_classification_cancels_without_replay", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			postErr    error
			wantInner  error
			wantReason string
		}{
			{"wrapped_safe_reason", fmt.Errorf("post-work %s: %w", privateMarker, testReasonError("billing_post_commit_failed")), safeTokenError("billing_post_commit_failed"), "billing_post_commit_failed"},
			{"joined_safe_reason", errors.Join(testReasonError("billing_post_commit_failed"), errors.New(privateMarker)), errFailed, "job_failed"},
			{"wrapped_typed_nil_cancel", fmt.Errorf("post-work %s: %w", privateMarker, (*river.JobCancelError)(nil)), errFailed, "job_failed"},
			{"direct_job_cancel", river.JobCancel(testReasonError("billing_post_commit_failed")), safeTokenError("billing_post_commit_failed"), "billing_post_commit_failed"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				workCalls := 0
				log, err := runBoundedAttempt(t, &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
								if err := next(ctx); err != nil {
									return err
								}
								return tc.postErr
							}),
						}
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error {
						workCalls++
						return nil
					},
				})
				if workCalls != 1 {
					t.Fatalf("workCalls = %d, want 1", workCalls)
				}
				if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(cancelErr, tc.wantInner) || strings.Contains(fmt.Sprintf("%#v", err), privateMarker) {
					t.Fatalf("%s got %v, want JobCancel(%v)", tc.name, err, tc.wantInner)
				}
				assertAttemptLog(t, log, "cancelled", tc.wantReason, privateMarker)
			})
		}
	})

	t.Run("wrap_attempt_next_reinjects_state_on_nil_or_replaced_ctx", func(t *testing.T) {
		var nilCtx context.Context
		for _, tc := range []struct {
			name    string
			nextCtx context.Context
		}{
			{"nil_ctx", nilCtx},
			{"background_ctx", context.Background()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				log, err := runBoundedAttempt(t, &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(_ context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
								_ = next(tc.nextCtx)
								return errors.New(privateMarker)
							}),
						}
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error {
						return river.JobCancel(testReasonError("mail_conflict"))
					},
				})
				if cancelErr, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(cancelErr, safeTokenError("mail_conflict")) {
					t.Fatalf("%s got %v, want JobCancel(mail_conflict)", tc.name, err)
				}
				assertAttemptLog(t, log, "cancelled", "mail_conflict", privateMarker)
			})
		}
	})

	t.Run("middleware_cannot_downgrade_work_failure_to_interrupted", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			workErr     error
			wantErr     error
			wantOutcome string
			wantReason  string
		}{
			{
				name:        "safe_reason",
				workErr:     fmt.Errorf("boom %s: %w", privateMarker, testReasonError("payment_unconfirmed")),
				wantErr:     safeTokenError("payment_unconfirmed"),
				wantOutcome: "failed",
				wantReason:  "payment_unconfirmed",
			},
			{
				name:        "private_error",
				workErr:     fmt.Errorf("boom %s", privateMarker),
				wantErr:     errFailed,
				wantOutcome: "failed",
				wantReason:  "job_failed",
			},
			{
				name:        "genuine_work_interruption_preserved",
				workErr:     context.Canceled,
				wantErr:     context.Canceled,
				wantOutcome: "interrupted",
				wantReason:  "context canceled",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				log := logtest.NewCollector(t)
				local.InstallSafeLogger()
				ctx, cancel := context.WithCancel(t.Context())
				bw := boundedWorker[testBoundedArgs]{
					Worker: &testBoundedWorker{
						mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
							return []rivertype.WorkerMiddleware{
								river.WorkerMiddlewareFunc(func(mwCtx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
									_ = next(mwCtx)
									cancel()
									return mwCtx.Err()
								}),
							}
						},
						work: func(context.Context, *river.Job[testBoundedArgs]) error {
							if errors.Is(tc.workErr, context.Canceled) {
								cancel()
							}
							return tc.workErr
						},
					},
					admission: &admission{done: t.Context().Done()},
				}
				err := bw.Middleware(&rivertype.JobRow{})[0].Work(ctx, &rivertype.JobRow{}, func(nextCtx context.Context) error {
					return bw.Work(nextCtx, &river.Job[testBoundedArgs]{})
				})
				if !errors.Is(err, tc.wantErr) || strings.Contains(fmt.Sprintf("%#v", err), privateMarker) {
					t.Fatalf("%s got %v, want %v", tc.name, err, tc.wantErr)
				}
				assertAttemptLog(t, log, tc.wantOutcome, tc.wantReason, privateMarker)
			})
		}
	})
}
