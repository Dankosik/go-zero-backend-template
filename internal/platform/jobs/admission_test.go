package jobs

import (
	"context"
	"encoding/json"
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
		a := admission{parent: parent}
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
		mailAdmission := admission{parent: parent, stopWait: mailSoftStop + (mailDrain-mailSoftStop)/2}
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
		{fmt.Errorf("private: %w", ErrRejected), ErrRejected, "failed"},
		{ErrNotAuthorized, ErrNotAuthorized, "failed"},
		{ErrBrokerUnavailable, ErrBrokerUnavailable, "failed"},
		{ErrUnconfirmed, ErrUnconfirmed, "failed"},
		{fmt.Errorf("private: %w", ErrMailUnconfirmed), ErrMailUnconfirmed, "failed"},
		{ErrMailRateLimited, ErrMailRateLimited, "failed"},
		{ErrMailAuthOrDomain, ErrMailAuthOrDomain, "failed"},
		{river.JobCancel(ErrMailRejected), river.JobCancel(ErrMailRejected), "cancelled"},
		{fmt.Errorf("private: %w", river.JobCancel(ErrMailConflict)), river.JobCancel(ErrMailConflict), "cancelled"},
		{river.JobCancel(fmt.Errorf("private: %w", ErrMailReconciliationRequired)), river.JobCancel(ErrMailReconciliationRequired), "cancelled"},
		{river.JobCancel(errors.Join(ErrMailRejected, private)), river.JobCancel(errFailed), "cancelled"},
		{errors.Join(river.JobCancel(ErrMailRejected), private), errFailed, "failed"},
		{errors.Join(ErrNotAuthorized, private), errFailed, "failed"},
		{customReason, safeTokenError("payment_unconfirmed"), "failed"},
		{fmt.Errorf("private: %w", customReason), safeTokenError("payment_unconfirmed"), "failed"},
		{river.JobCancel(customReason), river.JobCancel(safeTokenError("payment_unconfirmed")), "cancelled"},
		{fmt.Errorf("private: %w", river.JobCancel(customReason)), river.JobCancel(safeTokenError("payment_unconfirmed")), "cancelled"},
		{river.JobCancel(fmt.Errorf("private: %w", customReason)), river.JobCancel(safeTokenError("payment_unconfirmed")), "cancelled"},
		{errors.Join(customReason, private), errFailed, "failed"},
		{nonComparableReason, safeTokenError("payment_processing"), "failed"},
		{wrappingReasonError{code: "payment_unconfirmed", err: river.JobCancel(private)}, river.JobCancel(errFailed), "cancelled"},
		{wrappingReasonError{code: "payment_unconfirmed", err: river.JobSnooze(time.Hour)}, errFailed, "failed"},
		{wrappingReasonError{code: "payment_unconfirmed", err: private}, errFailed, "failed"},
		{multiWrappingReasonError{code: "payment_unconfirmed", errs: []error{private}}, errFailed, "failed"},
		{testReasonError("a"), safeTokenError("a"), "failed"},
		{testReasonError("0"), safeTokenError("0"), "failed"},
		{testReasonError("9_a-b"), safeTokenError("9_a-b"), "failed"},
		{testReasonError(strings.Repeat("a", 64)), safeTokenError(strings.Repeat("a", 64)), "failed"},
		{testReasonError(""), errFailed, "failed"},
		{testReasonError("_leading"), errFailed, "failed"},
		{testReasonError("-leading"), errFailed, "failed"},
		{testReasonError("has space private"), errFailed, "failed"},
		{testReasonError("UPPER_private"), errFailed, "failed"},
		{testReasonError("secret@example.test"), errFailed, "failed"},
		{testReasonError(strings.Repeat("a", 65)), errFailed, "failed"},
		{testReasonError("aб"), errFailed, "failed"},
		{testReasonError("é_code"), errFailed, "failed"},
		{testReasonError("０123"), errFailed, "failed"},
		{testReasonError("valid_code\n"), errFailed, "failed"},
		{mismatchedReasonError{msg: "private leak", code: "payment_conflict"}, errFailed, "failed"},
		{fmt.Errorf("private: %w", postgres.ErrCommitUnknown), errCommitUnknown, "failed"},
		{fmt.Errorf("private: %w", postgres.ErrTarget), errTargetRejected, "failed"},
		{&pgconn.PgError{Code: "57P01", Detail: "private"}, errDBUnavailable, "failed"},
		{context.DeadlineExceeded, errDBTimeout, "failed"},
		{nil, errPanic, "panic"},
	} {
		log.Reset()
		parent, stop := context.WithCancel(t.Context())
		ctx, cancel := context.WithCancelCause(t.Context())
		a := admission{parent: parent}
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
		var entry struct{ Outcome, Reason string }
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
	a := admission{parent: t.Context()}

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
				admission: &admission{parent: parent},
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
			name     string
			returned error
		}{
			{"context_canceled", context.Canceled},
			{"pg_query_canceled", &pgconn.PgError{Code: "57014", Detail: "private"}},
			{"private_error", errors.New("private")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				log := logtest.NewCollector(t)
				local.InstallSafeLogger()
				ctx, cancel := context.WithCancelCause(t.Context())
				a := admission{parent: t.Context()}
				err := a.work(ctx, &rivertype.JobRow{Attempt: 3, MaxAttempts: 3}, nil, func(context.Context) error {
					cancel(rivertype.ErrJobCancelledRemotely)
					return tc.returned
				})
				if _, ok := errors.AsType[*river.JobCancelError](err); !ok {
					t.Fatalf("remote cancel (%s) returned %v, want JobCancelError", tc.name, err)
				}
				var entry struct {
					Outcome   string
					Reason    string
					Exhausted bool
				}
				if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "cancelled" || entry.Reason != "job_failed" || entry.Exhausted {
					t.Fatalf("unexpected remote cancel (%s) log %s", tc.name, log.String())
				}
			})
		}
	})

	t.Run("swallowed_next_panic_and_post_work_errors_fail_closed", func(t *testing.T) {
		t.Run("recovered_panic_inside_next_before_work", func(t *testing.T) {
			log := logtest.NewCollector(t)
			local.InstallSafeLogger()
			bw := boundedWorker[testBoundedArgs]{
				Worker: &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) (err error) {
								defer func() {
									if recover() != nil {
										err = nil
									}
								}()
								return next(ctx)
							}),
						}
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error { return nil },
				},
				admission: &admission{parent: t.Context()},
			}
			err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(context.Context) error {
				panic("unmarshal panic private")
			})
			if !errors.Is(err, errPanic) {
				t.Fatalf("recovered next panic returned %v, want errPanic", err)
			}
			var entry struct{ Outcome, Reason string }
			if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "panic" || entry.Reason != "job_panic" {
				t.Fatalf("unexpected log %s", log.String())
			}
		})

		t.Run("swallowed_post_work_error_from_next", func(t *testing.T) {
			log := logtest.NewCollector(t)
			local.InstallSafeLogger()
			bw := boundedWorker[testBoundedArgs]{
				Worker: &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
								_ = next(ctx)
								return nil
							}),
						}
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error { return nil },
				},
				admission: &admission{parent: t.Context()},
			}
			err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(ctx context.Context) error {
				if err := bw.Work(ctx, &river.Job[testBoundedArgs]{}); err != nil {
					return err
				}
				return errors.New("resumable step private")
			})
			if _, ok := errors.AsType[*river.JobCancelError](err); !ok {
				t.Fatalf("swallowed post-work next error returned %v, want JobCancelError", err)
			}
			var entry struct{ Outcome, Reason string }
			if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "cancelled" || entry.Reason != "job_failed" {
				t.Fatalf("unexpected log %s", log.String())
			}
		})

		t.Run("outer_middleware_swallows_inner_post_work_error_and_panic", func(t *testing.T) {
			for _, panicInner := range []bool{false, true} {
				name := "error"
				wantReason := "job_failed"
				if panicInner {
					name = "panic"
					wantReason = "job_panic"
				}
				t.Run(name, func(t *testing.T) {
					log := logtest.NewCollector(t)
					local.InstallSafeLogger()
					bw := boundedWorker[testBoundedArgs]{
						Worker: &testBoundedWorker{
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
										if panicInner {
											panic("inner post-work panic private")
										}
										return errors.New("inner post-work error private")
									}),
								}
							},
							work: func(context.Context, *river.Job[testBoundedArgs]) error { return nil },
						},
						admission: &admission{parent: t.Context()},
					}
					err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(ctx context.Context) error {
						return bw.Work(ctx, &river.Job[testBoundedArgs]{})
					})
					if _, ok := errors.AsType[*river.JobCancelError](err); !ok || errors.Unwrap(err).Error() != wantReason {
						t.Fatalf("swallowed inner post-work %s returned %v, want JobCancel(%s)", name, err, wantReason)
					}
					var entry struct{ Outcome, Reason string }
					if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "cancelled" || entry.Reason != wantReason {
						t.Fatalf("unexpected log %s", log.String())
					}
				})
			}
		})

		t.Run("recovered_work_panic_converted_to_shutdown_cancel", func(t *testing.T) {
			log := logtest.NewCollector(t)
			local.InstallSafeLogger()
			ctx, cancel := context.WithCancelCause(t.Context())
			bw := boundedWorker[testBoundedArgs]{
				Worker: &testBoundedWorker{
					mw: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) (err error) {
								defer func() {
									if recover() != nil {
										err = ctx.Err()
									}
								}()
								return next(ctx)
							}),
						}
					},
					work: func(context.Context, *river.Job[testBoundedArgs]) error {
						cancel(errors.New("stop"))
						panic("work panic during shutdown private")
					},
				},
				admission: &admission{parent: t.Context()},
			}
			err := bw.Middleware(&rivertype.JobRow{})[0].Work(ctx, &rivertype.JobRow{}, func(ctx context.Context) error {
				return bw.Work(ctx, &river.Job[testBoundedArgs]{})
			})
			if !errors.Is(err, errPanic) {
				t.Fatalf("shutdown-converted work panic returned %v, want errPanic", err)
			}
			var entry struct{ Outcome, Reason string }
			if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "panic" || entry.Reason != "job_panic" {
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
						return river.JobCancel(ErrMailConflict)
					},
				},
				admission: &admission{parent: t.Context()},
			}
			err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(ctx context.Context) error {
				return bw.Work(ctx, &river.Job[testBoundedArgs]{})
			})
			if _, ok := errors.AsType[*river.JobCancelError](err); !ok || !errors.Is(err, ErrMailConflict) {
				t.Fatalf("downgraded work cancel returned %v, want JobCancel(ErrMailConflict)", err)
			}
			var entry struct{ Outcome, Reason string }
			if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "cancelled" || entry.Reason != ErrMailConflict.Error() {
				t.Fatalf("unexpected log %s", log.String())
			}
		})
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
			admission: &admission{parent: t.Context()},
		}
		err := bw.Middleware(&rivertype.JobRow{})[0].Work(t.Context(), &rivertype.JobRow{}, func(context.Context) error {
			t.Fatal("next entered despite nil middleware")
			return nil
		})
		if !errors.Is(err, errFailed) {
			t.Fatalf("nil middleware returned %v, want errFailed", err)
		}
		var entry struct{ Outcome, Reason string }
		if json.Unmarshal(log.Bytes(), &entry) != nil || entry.Outcome != "failed" || entry.Reason != "job_failed" {
			t.Fatalf("unexpected nil middleware log %s", log.String())
		}
	})
}
