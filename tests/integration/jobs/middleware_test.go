//go:build integration

package jobs_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/zeromicro/go-zero/core/logx/logtest"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	mwQueue       = "middleware_test"
	privateMarker = "PRIVATE_MW_SECRET_MARKER_9173"
)

type mwArgs struct {
	Case string `json:"case"`
}

func (mwArgs) Kind() string { return "jobs_middleware_test_v1" }

type panicUnmarshalArgs struct {
	Case string `json:"case"`
}

func (panicUnmarshalArgs) Kind() string { return "jobs_middleware_unmarshal_panic_v1" }

func (*panicUnmarshalArgs) UnmarshalJSON([]byte) error {
	panic("unmarshal panic " + privateMarker)
}

type panicUnmarshalWorker struct {
	river.WorkerDefaults[panicUnmarshalArgs]
	middleware func(*rivertype.JobRow) []rivertype.WorkerMiddleware
	work       func(context.Context, *river.Job[panicUnmarshalArgs]) error
}

func (w *panicUnmarshalWorker) Middleware(job *rivertype.JobRow) []rivertype.WorkerMiddleware {
	if w.middleware != nil {
		return w.middleware(job)
	}
	return nil
}

func (w *panicUnmarshalWorker) Work(ctx context.Context, job *river.Job[panicUnmarshalArgs]) error {
	return w.work(ctx, job)
}

type mwHookArgs struct{}

func (mwHookArgs) Kind() string            { return "jobs_middleware_hooks_v1" }
func (mwHookArgs) Hooks() []rivertype.Hook { return nil }

type mwPluginArgs struct{}

func (mwPluginArgs) Kind() string                { return "jobs_middleware_plugins_v1" }
func (mwPluginArgs) Plugins() []rivertype.Plugin { return nil }

type mwReasonError string

func (e mwReasonError) Error() string     { return string(e) }
func (e mwReasonError) JobReason() string { return string(e) }

type testMiddlewareWorker struct {
	river.WorkerDefaults[mwArgs]
	middleware func(*rivertype.JobRow) []rivertype.WorkerMiddleware
	work       func(context.Context, *river.Job[mwArgs]) error
	nextRetry  func(*river.Job[mwArgs]) time.Time
}

func (w *testMiddlewareWorker) Middleware(job *rivertype.JobRow) []rivertype.WorkerMiddleware {
	if w.middleware != nil {
		return w.middleware(job)
	}
	return nil
}

func (w *testMiddlewareWorker) NextRetry(job *river.Job[mwArgs]) time.Time {
	if w.nextRetry != nil {
		return w.nextRetry(job)
	}
	return time.Time{}
}

func (w *testMiddlewareWorker) Work(ctx context.Context, job *river.Job[mwArgs]) error {
	return w.work(ctx, job)
}

type attemptRecord struct {
	Content string `json:"content"`
	Level   string `json:"level"`
	Outcome string `json:"outcome"`
	Reason  string `json:"reason"`
	OpRef   string `json:"op_ref"`
}

type attemptTelemetry struct {
	log          *logtest.Buffer
	spanRecorder *tracetest.SpanRecorder
	metricReader *sdkmetric.ManualReader
}

func captureAttemptTelemetry(t *testing.T) *attemptTelemetry {
	t.Helper()
	log := logtest.NewCollector(t)
	local.InstallSafeLogger()

	spanRecorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder))
	prevTP := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)

	metricReader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metricReader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)

	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetMeterProvider(prevMP)
		if err := tp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		if err := mp.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return &attemptTelemetry{log: log, spanRecorder: spanRecorder, metricReader: metricReader}
}

func (at *attemptTelemetry) attempts(t *testing.T) []attemptRecord {
	t.Helper()
	raw := at.log.String()
	if strings.Contains(raw, privateMarker) {
		t.Fatalf("private marker leaked into attempt logs: %s", raw)
	}
	var out []attemptRecord
	for line := range strings.Lines(raw) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var entry attemptRecord
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry.Level == "stat" || entry.Content != "river attempt" {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func (at *attemptTelemetry) metricCounts(t *testing.T) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	check(t, at.metricReader.Collect(t.Context(), &rm))
	counts := make(map[string]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "jobs_attempts_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("unexpected jobs_attempts_total metric data type %T", m.Data)
			}
			for _, dp := range sum.DataPoints {
				val, ok := dp.Attributes.Value(attribute.Key("job.outcome"))
				if !ok {
					t.Fatalf("jobs_attempts_total point missing job.outcome")
				}
				counts[val.AsString()] += dp.Value
			}
		}
	}
	return counts
}

func (at *attemptTelemetry) assertSingleAttempt(t *testing.T, wantOutcome, wantReason string) {
	t.Helper()
	logs := at.attempts(t)
	if len(logs) != 1 {
		t.Fatalf("expected 1 river attempt log, got %d (%+v)", len(logs), logs)
	}
	if logs[0].Outcome != wantOutcome || logs[0].Reason != wantReason {
		t.Fatalf("attempt log = %+v, want outcome=%q reason=%q", logs[0], wantOutcome, wantReason)
	}
	counts := at.metricCounts(t)
	var total int64
	for _, v := range counts {
		total += v
	}
	if total != 1 || counts[wantOutcome] != 1 {
		t.Fatalf("jobs_attempts_total = %v, want single %q count", counts, wantOutcome)
	}
	var attemptSpans []sdktrace.ReadOnlySpan
	for _, s := range at.spanRecorder.Ended() {
		if s.Name() == "river.attempt" {
			attemptSpans = append(attemptSpans, s)
		}
	}
	if len(attemptSpans) != 1 {
		t.Fatalf("expected 1 river.attempt span, got %d", len(attemptSpans))
	}
	if strings.Contains(attemptSpans[0].Status().Description, privateMarker) {
		t.Fatalf("private marker leaked into span status description: %q", attemptSpans[0].Status().Description)
	}
	attrs := make(map[string]string)
	for _, a := range attemptSpans[0].Attributes() {
		val := a.Value.String()
		if strings.Contains(val, privateMarker) {
			t.Fatalf("private marker leaked into span attribute %s=%q", a.Key, val)
		}
		attrs[string(a.Key)] = val
	}
	if attrs["job.outcome"] != wantOutcome || attrs["job.reason"] != wantReason {
		t.Fatalf("span attributes = %v, want outcome=%q reason=%q", attrs, wantOutcome, wantReason)
	}
}

type storedJob struct {
	state      string
	attempt    int
	finalized  bool
	errorCount int
	firstError string
	firstTrace string
	rawErrors  string
}

func inspectJob(t *testing.T, db *pgx.Conn, id int64) storedJob {
	t.Helper()
	var sj storedJob
	check(t, db.QueryRow(t.Context(), `SELECT state::text, attempt, finalized_at IS NOT NULL,
		coalesce(cardinality(errors), 0),
		coalesce(errors[1]->>'error', ''),
		coalesce(errors[1]->>'trace', ''),
		coalesce(errors::text, '')
		FROM app.river_job WHERE id=$1`, id).Scan(
		&sj.state, &sj.attempt, &sj.finalized, &sj.errorCount, &sj.firstError, &sj.firstTrace, &sj.rawErrors))
	if strings.Contains(sj.rawErrors, privateMarker) {
		t.Fatalf("private marker leaked into app.river_job.errors: %s", sj.rawErrors)
	}
	if sj.firstTrace != "" {
		t.Fatalf("raw stack trace leaked into app.river_job.errors: %q", sj.firstTrace)
	}
	return sj
}

func startMiddlewareWorker(t *testing.T, pool *pgxpool.Pool, worker river.Worker[mwArgs], maxWorkers int) func() {
	t.Helper()
	r := jobs.NewRegistry()
	jobs.Register(r, mwQueue, maxWorkers, worker)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- jobs.Run(ctx, pool, r) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("worker stopped with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("worker did not stop in time")
		}
	})
	t.Cleanup(stop)
	return stop
}

func enqueueMWJob(t *testing.T, appPool *pgxpool.Pool, inserter *river.Client[pgx.Tx], caseName string, maxAttempts int, metadata []byte) int64 {
	t.Helper()
	var id int64
	check(t, pgx.BeginFunc(t.Context(), appPool, func(tx pgx.Tx) error {
		opts := &river.InsertOpts{
			Queue:       mwQueue,
			MaxAttempts: maxAttempts,
			Metadata:    metadata,
		}
		res, err := inserter.InsertTx(t.Context(), tx, mwArgs{Case: caseName}, opts)
		if err != nil {
			return err
		}
		id = res.Job.ID
		return nil
	}))
	return id
}

func TestRiverWorkerMiddlewareExecutionPaths(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, ordersRoot, "orders", "app,worker")
	db := adminConn(t, c)
	appStartup, appCancel := context.WithTimeout(t.Context(), 5*time.Second)
	appPool, err := postgres.NewPool(appStartup, "orders", c.Config("orders_app"))
	appCancel()
	check(t, err)
	defer appPool.Close()
	workerPool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
	inserter, err := enqueue.NewInserter()
	check(t, err)

	reset := func(t *testing.T) {
		t.Helper()
		_, err := db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
		check(t, err)
	}

	t.Run("normal_success_and_wrapping_order", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		const opRef = "0123456789abcdef"
		id := enqueueMWJob(t, appPool, inserter, "success", 3, []byte(`{"op_ref":"`+opRef+`"}`))

		var mu sync.Mutex
		var order []string
		var mwSawOpRef string
		var mwSawSpan bool
		var effects atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						mu.Lock()
						order = append(order, "outer_before")
						mwSawOpRef = local.OperationRef(ctx)
						mwSawSpan = trace.SpanContextFromContext(ctx).IsValid()
						mu.Unlock()
						err := next(ctx)
						mu.Lock()
						order = append(order, "outer_after")
						mu.Unlock()
						return err
					}),
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						mu.Lock()
						order = append(order, "inner_before")
						mu.Unlock()
						err := next(ctx)
						mu.Lock()
						order = append(order, "inner_after")
						mu.Unlock()
						return err
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				mu.Lock()
				order = append(order, "work")
				mu.Unlock()
				effects.Add(1)
				return nil
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, id)
		stop()

		wantOrder := []string{"outer_before", "inner_before", "work", "inner_after", "outer_after"}
		if !slices.Equal(order, wantOrder) {
			t.Fatalf("middleware execution order = %v, want %v", order, wantOrder)
		}
		if mwSawOpRef != opRef || !mwSawSpan {
			t.Fatalf("worker middleware did not execute inside admission context: opRef=%q validSpan=%v", mwSawOpRef, mwSawSpan)
		}
		if effects.Load() != 1 {
			t.Fatalf("effects = %d, want 1", effects.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "completed" || sj.attempt != 1 || !sj.finalized || sj.errorCount != 0 {
			t.Fatalf("unexpected completed job: %+v", sj)
		}
		tel.assertSingleAttempt(t, "success", "")
	})

	t.Run("failure_before_next_redacted_and_accounted", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "pre_next_err", 1, nil)
		var workCalls atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
						return fmt.Errorf("pre-next denied: %s", privateMarker)
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				workCalls.Add(1)
				return nil
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
		stop()

		if workCalls.Load() != 0 {
			t.Fatalf("work called %d times after pre-next refusal", workCalls.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_failed" {
			t.Fatalf("unexpected pre-next error job: %+v", sj)
		}
		tel.assertSingleAttempt(t, "failed", "job_failed")
	})

	t.Run("outer_retry_cannot_reenter_inner_after_refusal", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "duplicate_next_after_refusal", 1, nil)
		var innerCalls, workCalls atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						if err := next(ctx); err != nil {
							return next(ctx)
						}
						return nil
					}),
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						if innerCalls.Add(1) == 1 {
							return errors.New(privateMarker)
						}
						return next(ctx)
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				workCalls.Add(1)
				return nil
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, id)
		stop()

		if innerCalls.Load() != 1 || workCalls.Load() != 0 {
			t.Fatalf("inner calls=%d work calls=%d, want 1/0", innerCalls.Load(), workCalls.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_failed" {
			t.Fatalf("unexpected job after refusal: %+v", sj)
		}
		tel.assertSingleAttempt(t, "failed", "job_failed")
	})

	t.Run("middleware_skipping_next_with_nil_fails_closed", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "skip_next_nil", 1, nil)
		var workCalls atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
						return nil
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				workCalls.Add(1)
				return nil
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
		stop()

		if workCalls.Load() != 0 {
			t.Fatalf("workCalls = %d, want 0", workCalls.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_failed" {
			t.Fatalf("unexpected skip-next job: %+v", sj)
		}
		tel.assertSingleAttempt(t, "failed", "job_failed")
	})

	t.Run("panic_before_next_and_in_middleware_getter", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			worker func(*atomic.Int32) river.Worker[mwArgs]
		}{
			{
				name: "panic_in_middleware_work",
				worker: func(calls *atomic.Int32) river.Worker[mwArgs] {
					return &testMiddlewareWorker{
						middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
							return []rivertype.WorkerMiddleware{
								river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
									panic("pre-next panic " + privateMarker)
								}),
							}
						},
						work: func(context.Context, *river.Job[mwArgs]) error {
							calls.Add(1)
							return nil
						},
					}
				},
			},
			{
				name: "panic_in_middleware_getter",
				worker: func(calls *atomic.Int32) river.Worker[mwArgs] {
					return &testMiddlewareWorker{
						middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
							panic("getter panic " + privateMarker)
						},
						work: func(context.Context, *river.Job[mwArgs]) error {
							calls.Add(1)
							return nil
						},
					}
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reset(t)
				tel := captureAttemptTelemetry(t)
				id := enqueueMWJob(t, appPool, inserter, tc.name, 1, nil)
				var workCalls atomic.Int32
				stop := startMiddlewareWorker(t, workerPool, tc.worker(&workCalls), 1)
				pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
				stop()

				if workCalls.Load() != 0 {
					t.Fatalf("work called %d times on middleware panic", workCalls.Load())
				}
				sj := inspectJob(t, db, id)
				if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_panic" {
					t.Fatalf("unexpected middleware panic job: %+v", sj)
				}
				tel.assertSingleAttempt(t, "panic", "job_panic")
			})
		}
	})

	t.Run("handler_error_panic_and_swallowed_error", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			swallow     bool
			panicInWork bool
			wantOutcome string
			wantReason  string
		}{
			{"handler_error", false, false, "failed", "job_failed"},
			{"handler_panic", false, true, "panic", "job_panic"},
			{"middleware_swallows_handler_error", true, false, "failed", "job_failed"},
			{"middleware_swallows_handler_panic", true, true, "panic", "job_panic"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reset(t)
				tel := captureAttemptTelemetry(t)
				id := enqueueMWJob(t, appPool, inserter, tc.name, 1, nil)
				var workCalls atomic.Int32
				var nextRetryCalls atomic.Int32
				worker := &testMiddlewareWorker{
					nextRetry: func(*river.Job[mwArgs]) time.Time {
						nextRetryCalls.Add(1)
						panic("custom NextRetry must not run: " + privateMarker)
					},
					middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) (err error) {
								if tc.swallow && tc.panicInWork {
									defer func() {
										if recover() != nil {
											err = nil
										}
									}()
								}
								err = next(ctx)
								if tc.swallow {
									return nil
								}
								return err
							}),
						}
					},
					work: func(context.Context, *river.Job[mwArgs]) error {
						workCalls.Add(1)
						if tc.panicInWork {
							panic("handler panic " + privateMarker)
						}
						return fmt.Errorf("handler boom: %s", privateMarker)
					},
				}
				stop := startMiddlewareWorker(t, workerPool, worker, 1)
				pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
				stop()

				if workCalls.Load() != 1 || nextRetryCalls.Load() != 0 {
					t.Fatalf("workCalls=%d nextRetryCalls=%d, want 1/0", workCalls.Load(), nextRetryCalls.Load())
				}
				sj := inspectJob(t, db, id)
				if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != tc.wantReason {
					t.Fatalf("unexpected %s job: %+v", tc.name, sj)
				}
				tel.assertSingleAttempt(t, tc.wantOutcome, tc.wantReason)
			})
		}
	})

	t.Run("custom_next_retry_is_ignored_on_retryable_failure", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "custom_next_retry", 3, nil)
		var nextRetryCalls atomic.Int32
		worker := &testMiddlewareWorker{
			nextRetry: func(*river.Job[mwArgs]) time.Time {
				nextRetryCalls.Add(1)
				panic("NextRetry panic " + privateMarker)
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				return fmt.Errorf("retryable: %s", privateMarker)
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT attempt=1 AND coalesce(cardinality(errors),0)=1 FROM app.river_job WHERE id=$1`, id)
		stop()

		if nextRetryCalls.Load() != 0 {
			t.Fatalf("custom NextRetry was called %d times", nextRetryCalls.Load())
		}
		sj := inspectJob(t, db, id)
		if (sj.state != "retryable" && sj.state != "available") || sj.firstError != "job_failed" {
			t.Fatalf("unexpected retryable job: %+v", sj)
		}
		tel.assertSingleAttempt(t, "failed", "job_failed")
	})

	t.Run("failure_after_successful_next_prevents_blind_replay", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			postPanic  bool
			dupNext    bool
			detachCtx  bool
			wantReason string
			wantStored string
		}{
			{"post_next_private_error", false, false, false, "job_failed", "JobCancelError: job_failed"},
			{"post_next_private_error_with_detached_ctx", false, false, true, "job_failed", "JobCancelError: job_failed"},
			{"post_next_panic", true, false, false, "job_panic", "JobCancelError: job_panic"},
			{"duplicate_next_call", false, true, false, "job_failed", "JobCancelError: job_failed"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reset(t)
				tel := captureAttemptTelemetry(t)
				id := enqueueMWJob(t, appPool, inserter, tc.name, 5, nil)
				var effects atomic.Int32
				var workCalls atomic.Int32
				worker := &testMiddlewareWorker{
					middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
								nextCtx := ctx
								if tc.detachCtx {
									nextCtx = context.WithoutCancel(ctx)
								}
								if err := next(nextCtx); err != nil {
									return err
								}
								if tc.dupNext {
									return next(nextCtx)
								}
								if tc.postPanic {
									panic("post-next panic " + privateMarker)
								}
								return fmt.Errorf("post-next error: %s", privateMarker)
							}),
						}
					},
					work: func(context.Context, *river.Job[mwArgs]) error {
						workCalls.Add(1)
						effects.Add(1)
						return nil
					},
				}
				stop := startMiddlewareWorker(t, workerPool, worker, 1)
				pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, id)
				stop()

				sj := inspectJob(t, db, id)
				if sj.state != "cancelled" || sj.attempt != 1 || !sj.finalized || sj.errorCount != 1 || sj.firstError != tc.wantStored {
					t.Fatalf("unexpected %s job: %+v", tc.name, sj)
				}
				if workCalls.Load() != 1 || effects.Load() != 1 {
					t.Fatalf("workCalls=%d effects=%d, want 1/1", workCalls.Load(), effects.Load())
				}
				tel.assertSingleAttempt(t, "cancelled", tc.wantReason)

				var replayStart time.Time
				check(t, db.QueryRow(t.Context(), `SELECT clock_timestamp()`).Scan(&replayStart))
				replayStop := startMiddlewareWorker(t, workerPool, &testMiddlewareWorker{
					work: func(context.Context, *river.Job[mwArgs]) error {
						workCalls.Add(1)
						effects.Add(1)
						return nil
					},
				}, 1)
				pgtest.AwaitSQL(t, db, 5*time.Second, 20*time.Millisecond,
					`SELECT EXISTS (SELECT FROM app.river_leader WHERE expires_at > now())
						AND EXISTS (SELECT FROM app.river_queue WHERE name = $1 AND updated_at >= $2)`, mwQueue, replayStart)
				time.Sleep(150 * time.Millisecond)
				replayStop()
				if workCalls.Load() != 1 || effects.Load() != 1 {
					t.Fatalf("recovery replayed committed effect: workCalls=%d effects=%d", workCalls.Load(), effects.Load())
				}
			})
		}
	})

	t.Run("middleware_replacing_ctx_sanitizes_internal_river_error", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "replaced_ctx", 1, nil)
		var workCalls atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(_ context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						return next(context.Background())
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				workCalls.Add(1)
				return nil
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
		stop()

		if workCalls.Load() != 0 {
			t.Fatalf("workCalls = %d, want 0", workCalls.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_failed" {
			t.Fatalf("unexpected replaced-ctx job: %+v", sj)
		}
		tel.assertSingleAttempt(t, "failed", "job_failed")
	})

	t.Run("post_next_shutdown_cancel_does_not_rewind_committed_effect", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "post_next_shutdown", 5, nil)
		workDone := make(chan struct{})
		var effects atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						if err := next(ctx); err != nil {
							return err
						}
						close(workDone)
						<-ctx.Done()
						return ctx.Err()
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				effects.Add(1)
				return nil
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		select {
		case <-workDone:
		case <-time.After(10 * time.Second):
			t.Fatal("work did not complete before shutdown")
		}
		stop()

		if effects.Load() != 1 {
			t.Fatalf("effects = %d, want 1", effects.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "cancelled" || sj.attempt != 1 || !sj.finalized || sj.errorCount != 1 || sj.firstError != "JobCancelError: job_failed" {
			t.Fatalf("post-next shutdown job was rewound or not cancelled: %+v", sj)
		}
		tel.assertSingleAttempt(t, "cancelled", "job_failed")
	})

	t.Run("post_next_failure_after_job_complete_tx_never_reports_success", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "complete_tx_then_post_err", 5, nil)
		var effects atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						if err := next(ctx); err != nil {
							return err
						}
						return fmt.Errorf("post-complete failure: %s", privateMarker)
					}),
				}
			},
			work: func(ctx context.Context, job *river.Job[mwArgs]) error {
				effects.Add(1)
				return pgx.BeginFunc(ctx, workerPool, func(tx pgx.Tx) error {
					_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
					return err
				})
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, id)
		stop()

		if effects.Load() != 1 {
			t.Fatalf("effects = %d, want 1", effects.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "completed" || sj.attempt != 1 {
			t.Fatalf("unexpected completed-tx job: %+v", sj)
		}
		tel.assertSingleAttempt(t, "cancelled", "job_failed")
	})

	t.Run("river_resumable_post_work_error_covered_by_admission", func(t *testing.T) {
		for _, swallow := range []bool{false, true} {
			name := "propagated"
			if swallow {
				name = "swallowed_by_middleware"
			}
			t.Run(name, func(t *testing.T) {
				reset(t)
				tel := captureAttemptTelemetry(t)
				id := enqueueMWJob(t, appPool, inserter, "resumable_post_err", 5,
					[]byte(`{"river:resumable_step":"missing_`+privateMarker+`"}`))
				var effects atomic.Int32
				worker := &testMiddlewareWorker{
					work: func(context.Context, *river.Job[mwArgs]) error {
						effects.Add(1)
						return nil
					},
				}
				if swallow {
					worker.middleware = func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
								_ = next(ctx)
								return nil
							}),
						}
					}
				}
				stop := startMiddlewareWorker(t, workerPool, worker, 1)
				pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, id)
				stop()

				if effects.Load() != 1 {
					t.Fatalf("effects = %d, want 1", effects.Load())
				}
				sj := inspectJob(t, db, id)
				if sj.state != "cancelled" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "JobCancelError: job_failed" {
					t.Fatalf("unexpected resumable post-work job (%s): %+v", name, sj)
				}
				tel.assertSingleAttempt(t, "cancelled", "job_failed")
			})
		}
	})

	t.Run("outer_middleware_swallowing_inner_post_work_failure_prevents_replay", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			innerPanic bool
			wantReason string
			wantStored string
		}{
			{"inner_error", false, "job_failed", "JobCancelError: job_failed"},
			{"inner_panic", true, "job_panic", "JobCancelError: job_panic"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reset(t)
				tel := captureAttemptTelemetry(t)
				id := enqueueMWJob(t, appPool, inserter, tc.name, 5, nil)
				var effects atomic.Int32
				worker := &testMiddlewareWorker{
					middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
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
					work: func(context.Context, *river.Job[mwArgs]) error {
						effects.Add(1)
						return nil
					},
				}
				stop := startMiddlewareWorker(t, workerPool, worker, 1)
				pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, id)
				stop()

				if effects.Load() != 1 {
					t.Fatalf("effects = %d, want 1", effects.Load())
				}
				sj := inspectJob(t, db, id)
				if sj.state != "cancelled" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != tc.wantStored {
					t.Fatalf("unexpected %s job: %+v", tc.name, sj)
				}
				tel.assertSingleAttempt(t, "cancelled", tc.wantReason)
			})
		}
	})

	t.Run("recovered_unmarshal_panic_before_work_fails_closed", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		var id int64
		check(t, pgx.BeginFunc(t.Context(), appPool, func(tx pgx.Tx) error {
			res, err := inserter.InsertTx(t.Context(), tx, panicUnmarshalArgs{Case: "unmarshal"}, &river.InsertOpts{
				Queue:       mwQueue,
				MaxAttempts: 1,
			})
			if err != nil {
				return err
			}
			id = res.Job.ID
			return nil
		}))
		var workCalls atomic.Int32
		r := jobs.NewRegistry()
		jobs.Register(r, mwQueue, 1, &panicUnmarshalWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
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
			work: func(context.Context, *river.Job[panicUnmarshalArgs]) error {
				workCalls.Add(1)
				return nil
			},
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- jobs.Run(ctx, workerPool, r) }()
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
		cancel()
		check(t, <-done)

		if workCalls.Load() != 0 {
			t.Fatalf("workCalls = %d, want 0", workCalls.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_panic" {
			t.Fatalf("unexpected unmarshal-panic job: %+v", sj)
		}
		tel.assertSingleAttempt(t, "panic", "job_panic")
	})

	t.Run("recovered_work_panic_converted_to_shutdown_cancel_not_rewound", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "panic_then_shutdown", 1, nil)
		entered := make(chan struct{})
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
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
			work: func(ctx context.Context, _ *river.Job[mwArgs]) error {
				close(entered)
				<-ctx.Done()
				panic("work panic during shutdown " + privateMarker)
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("work never entered")
		}
		stop()

		sj := inspectJob(t, db, id)
		if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_panic" {
			t.Fatalf("shutdown-converted work panic was rewound or misclassified: %+v", sj)
		}
		tel.assertSingleAttempt(t, "panic", "job_panic")
	})

	t.Run("explicit_cancel_and_safe_reason_through_middleware", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			err        error
			wantReason string
			wantStored string
		}{
			{"private_cancel", river.JobCancel(errors.New(privateMarker)), "job_failed", "JobCancelError: job_failed"},
			{"safe_reason_cancel", river.JobCancel(mwReasonError("mw_policy_denied")), "mw_policy_denied", "JobCancelError: mw_policy_denied"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reset(t)
				tel := captureAttemptTelemetry(t)
				id := enqueueMWJob(t, appPool, inserter, tc.name, 5, nil)
				var workCalls atomic.Int32
				worker := &testMiddlewareWorker{
					middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
						return []rivertype.WorkerMiddleware{
							river.WorkerMiddlewareFunc(func(context.Context, *rivertype.JobRow, func(context.Context) error) error {
								return tc.err
							}),
						}
					},
					work: func(context.Context, *river.Job[mwArgs]) error {
						workCalls.Add(1)
						return nil
					},
				}
				stop := startMiddlewareWorker(t, workerPool, worker, 1)
				pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='cancelled' FROM app.river_job WHERE id=$1`, id)
				stop()

				if workCalls.Load() != 0 {
					t.Fatalf("workCalls = %d, want 0", workCalls.Load())
				}
				sj := inspectJob(t, db, id)
				if sj.state != "cancelled" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != tc.wantStored {
					t.Fatalf("unexpected cancel job: %+v", sj)
				}
				tel.assertSingleAttempt(t, "cancelled", tc.wantReason)
			})
		}
	})

	t.Run("middleware_panic_preserves_worker_cancellation", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "cancel_before_panic", 5, nil)
		var workCalls atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
						defer func() { panic(privateMarker) }()
						return next(ctx)
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				workCalls.Add(1)
				return river.JobCancel(mwReasonError("payment_unconfirmed"))
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT coalesce(cardinality(errors), 0) > 0 FROM app.river_job WHERE id=$1`, id)
		stop()

		sj := inspectJob(t, db, id)
		if sj.state != "cancelled" || !sj.finalized || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "JobCancelError: payment_unconfirmed" {
			t.Fatalf("worker cancellation lost after middleware panic: %+v", sj)
		}
		if workCalls.Load() != 1 {
			t.Fatalf("work called %d times, want 1", workCalls.Load())
		}
		tel.assertSingleAttempt(t, "cancelled", "payment_unconfirmed")
	})

	t.Run("shutdown_stops_intake_and_restores_attempt", func(t *testing.T) {
		reset(t)
		tel := captureAttemptTelemetry(t)
		id := enqueueMWJob(t, appPool, inserter, "shutdown_interrupt", 1, nil)
		entered := make(chan struct{})
		var workCalls atomic.Int32
		worker := &testMiddlewareWorker{
			middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
				return []rivertype.WorkerMiddleware{
					river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, _ func(context.Context) error) error {
						close(entered)
						<-ctx.Done()
						return ctx.Err()
					}),
				}
			},
			work: func(context.Context, *river.Job[mwArgs]) error {
				workCalls.Add(1)
				return nil
			},
		}
		stop := startMiddlewareWorker(t, workerPool, worker, 1)
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("middleware never entered")
		}
		stop()

		if workCalls.Load() != 0 {
			t.Fatalf("workCalls = %d, want 0", workCalls.Load())
		}
		sj := inspectJob(t, db, id)
		if sj.state != "available" || sj.attempt != 0 || sj.errorCount != 0 {
			t.Fatalf("interrupted attempt was not restored cleanly: %+v", sj)
		}
		tel.assertSingleAttempt(t, "interrupted", "context canceled")

		var completedCalls atomic.Int32
		nextStop := startMiddlewareWorker(t, workerPool, &testMiddlewareWorker{
			work: func(context.Context, *river.Job[mwArgs]) error {
				completedCalls.Add(1)
				return nil
			},
		}, 1)
		pgtest.AwaitSQL(t, db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1`, id)
		nextStop()
		if completedCalls.Load() != 1 {
			t.Fatalf("replacement completedCalls = %d, want 1", completedCalls.Load())
		}
	})

	t.Run("unsupported_job_args_rejected_before_intake", func(t *testing.T) {
		reset(t)
		id := enqueueMWJob(t, appPool, inserter, "never_claimed", 3, nil)
		for _, tc := range []struct {
			name string
			reg  func() *jobs.Registry
		}{
			{
				name: "job_args_with_hooks",
				reg: func() *jobs.Registry {
					r := jobs.NewRegistry()
					jobs.Register(r, mwQueue, 1, river.WorkFunc(func(context.Context, *river.Job[mwHookArgs]) error { return nil }))
					return r
				},
			},
			{
				name: "job_args_with_plugins",
				reg: func() *jobs.Registry {
					r := jobs.NewRegistry()
					jobs.Register(r, mwQueue, 1, river.WorkFunc(func(context.Context, *river.Job[mwPluginArgs]) error { return nil }))
					return r
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := jobs.Run(t.Context(), workerPool, tc.reg())
				if !errors.Is(err, jobs.ErrRegistry) || jobs.StartupReason(err) != "job_registry_invalid" {
					t.Fatalf("%s Run = %v (reason=%q), want ErrRegistry", tc.name, err, jobs.StartupReason(err))
				}
			})
		}
		sj := inspectJob(t, db, id)
		if sj.state != "available" || sj.attempt != 0 {
			t.Fatalf("queued job was claimed despite rejected registry: %+v", sj)
		}
		assertNoLeader(t, db)
	})
}
