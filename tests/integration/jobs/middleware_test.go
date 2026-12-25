//go:build integration

package jobs_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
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
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const (
	mwQueue       = "middleware_test"
	privateMarker = "PRIVATE_MW_SECRET_MARKER_9173"
)

type mwReasonError string

func (e mwReasonError) Error() string     { return string(e) }
func (e mwReasonError) JobReason() string { return string(e) }

const (
	errMWUnconfirmed mwReasonError = "mail_unconfirmed"
	errMWConflict    mwReasonError = "mail_conflict"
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

type testWorker[T river.JobArgs] struct {
	river.WorkerDefaults[T]
	middleware func(*rivertype.JobRow) []rivertype.WorkerMiddleware
	work       func(context.Context, *river.Job[T]) error
	timeout    func(*river.Job[T]) time.Duration
	nextRetry  func(*river.Job[T]) time.Time
}

func (w *testWorker[T]) Middleware(job *rivertype.JobRow) []rivertype.WorkerMiddleware {
	if w.middleware != nil {
		return w.middleware(job)
	}
	return nil
}

func (w *testWorker[T]) Timeout(job *river.Job[T]) time.Duration {
	if w.timeout != nil {
		return w.timeout(job)
	}
	return 0
}

func (w *testWorker[T]) NextRetry(job *river.Job[T]) time.Time {
	if w.nextRetry != nil {
		return w.nextRetry(job)
	}
	return time.Time{}
}

func (w *testWorker[T]) Work(ctx context.Context, job *river.Job[T]) error {
	return w.work(ctx, job)
}

type attemptRecord struct {
	Msg     string `json:"msg"`
	JobID   int64  `json:"job_id"`
	Attempt int    `json:"attempt"`
	Level   string `json:"level"`
	Outcome string `json:"outcome"`
	Reason  string `json:"reason"`
	OpRef   string `json:"op_ref"`
}

type attemptTelemetry struct {
	log          *probe.SyncBuffer
	spanRecorder *tracetest.SpanRecorder
	metricReader *sdkmetric.ManualReader
}

func captureAttemptTelemetry(t *testing.T) *attemptTelemetry {
	t.Helper()
	log := &probe.SyncBuffer{}
	prevLog := slog.Default()
	slog.SetDefault(correlation.NewLogger(log))
	t.Cleanup(func() { slog.SetDefault(prevLog) })
	return &attemptTelemetry{
		log:          log,
		spanRecorder: oteltest.RecordSpans(t),
		metricReader: oteltest.RecordMetrics(t),
	}
}

func (at *attemptTelemetry) attempts(t *testing.T) []attemptRecord {
	t.Helper()
	return loggedAttempts(t, at.log.String())
}

func loggedAttempts(t *testing.T, raw string) []attemptRecord {
	t.Helper()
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
		if entry.Msg != "river attempt" {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func checkMetricAttrsRedacted(t *testing.T, metricName string, attrs attribute.Set) {
	t.Helper()
	for _, kv := range attrs.ToSlice() {
		if strings.Contains(string(kv.Key), privateMarker) || strings.Contains(kv.Value.String(), privateMarker) {
			t.Fatalf("private marker leaked into metric %s attribute %s=%q", metricName, kv.Key, kv.Value.String())
		}
	}
}

func (at *attemptTelemetry) metricCounts(t *testing.T) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	check(t, at.metricReader.Collect(t.Context(), &rm))
	counts := make(map[string]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if strings.Contains(m.Name, privateMarker) || strings.Contains(m.Description, privateMarker) {
				t.Fatalf("private marker leaked into metric metadata %s", m.Name)
			}
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					checkMetricAttrsRedacted(t, m.Name, dp.Attributes)
					if m.Name != "jobs_attempts_total" {
						continue
					}
					val, ok := dp.Attributes.Value(attribute.Key("job.outcome"))
					if !ok {
						t.Fatalf("jobs_attempts_total point missing job.outcome")
					}
					counts[val.AsString()] += dp.Value
				}
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					checkMetricAttrsRedacted(t, m.Name, dp.Attributes)
				}
			default:
				if m.Name == "jobs_attempts_total" {
					t.Fatalf("unexpected jobs_attempts_total metric data type %T", m.Data)
				}
			}
		}
	}
	return counts
}

func (at *attemptTelemetry) assertAttemptSequence(t *testing.T, want ...struct{ outcome, reason string }) {
	t.Helper()
	logs := at.attempts(t)
	if len(logs) != len(want) {
		t.Fatalf("expected %d river attempt logs, got %d (%+v)", len(want), len(logs), logs)
	}
	wantCounts := make(map[string]int64, len(want))
	for i, w := range want {
		if logs[i].Outcome != w.outcome || logs[i].Reason != w.reason {
			t.Fatalf("attempt log[%d] = %+v, want outcome=%q reason=%q", i, logs[i], w.outcome, w.reason)
		}
		wantCounts[w.outcome]++
	}
	counts := at.metricCounts(t)
	if !maps.Equal(counts, wantCounts) {
		t.Fatalf("jobs_attempts_total = %v, want %v", counts, wantCounts)
	}
	var attemptSpans []sdktrace.ReadOnlySpan
	for _, s := range at.spanRecorder.Ended() {
		if s.Name() == "river.attempt" {
			attemptSpans = append(attemptSpans, s)
		}
	}
	if len(attemptSpans) != len(want) {
		t.Fatalf("expected %d river.attempt spans, got %d", len(want), len(attemptSpans))
	}
	for i, span := range attemptSpans {
		if strings.Contains(span.Status().Description, privateMarker) {
			t.Fatalf("private marker leaked into span[%d] status description: %q", i, span.Status().Description)
		}
		attrs := make(map[string]string)
		for _, a := range span.Attributes() {
			val := a.Value.String()
			if strings.Contains(val, privateMarker) {
				t.Fatalf("private marker leaked into span[%d] attribute %s=%q", i, a.Key, val)
			}
			attrs[string(a.Key)] = val
		}
		if attrs["job.outcome"] != want[i].outcome || attrs["job.reason"] != want[i].reason {
			t.Fatalf("span[%d] attributes = %v, want outcome=%q reason=%q", i, attrs, want[i].outcome, want[i].reason)
		}
	}
}

func (at *attemptTelemetry) assertSingleAttempt(t *testing.T, wantOutcome, wantReason string) {
	t.Helper()
	at.assertAttemptSequence(t, struct{ outcome, reason string }{wantOutcome, wantReason})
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

func startWorker[T river.JobArgs](t *testing.T, pool *pgxpool.Pool, worker river.Worker[T], maxWorkers int) func() {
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

type middlewareEnv struct {
	db         *pgx.Conn
	appPool    *pgxpool.Pool
	workerPool *pgxpool.Pool
	inserter   *river.Client[pgx.Tx]
}

func newMiddlewareEnv(t *testing.T) *middlewareEnv {
	t.Helper()
	c := pgtest.Start(t)
	c.Provision(t, ordersRoot, "orders", "app,worker")
	db := adminConn(t, c)
	appStartup, appCancel := context.WithTimeout(t.Context(), 5*time.Second)
	appPool, err := postgres.NewPool(appStartup, "orders", c.Config("orders_app"))
	appCancel()
	check(t, err)
	t.Cleanup(appPool.Close)
	workerPool := warmedRuntimeWorkerPool(t, c.Config("orders_worker"))
	inserter, err := enqueue.NewInserter()
	check(t, err)
	return &middlewareEnv{db: db, appPool: appPool, workerPool: workerPool, inserter: inserter}
}

func (e *middlewareEnv) reset(t *testing.T) {
	t.Helper()
	_, err := e.db.Exec(t.Context(), "TRUNCATE app.river_job, app.river_leader, app.river_queue")
	check(t, err)
}

func (e *middlewareEnv) enqueueArgs(t *testing.T, args river.JobArgs, maxAttempts int, metadata []byte) int64 {
	t.Helper()
	var id int64
	check(t, pgx.BeginFunc(t.Context(), e.appPool, func(tx pgx.Tx) error {
		res, err := e.inserter.InsertTx(t.Context(), tx, args, &river.InsertOpts{
			Queue:       mwQueue,
			MaxAttempts: maxAttempts,
			Metadata:    metadata,
		})
		if err != nil {
			return err
		}
		id = res.Job.ID
		return nil
	}))
	return id
}

func (e *middlewareEnv) enqueueMWJob(t *testing.T, caseName string, maxAttempts int, metadata []byte) int64 {
	t.Helper()
	return e.enqueueArgs(t, mwArgs{Case: caseName}, maxAttempts, metadata)
}

func (e *middlewareEnv) assertJobNotReplayed(t *testing.T, cancelledID int64) {
	t.Helper()
	sentinelID := e.enqueueMWJob(t, "replay_sentinel", 1, nil)
	var replayed, sentinelCalls atomic.Int32
	replayStop := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(_ context.Context, job *river.Job[mwArgs]) error {
			switch job.ID {
			case cancelledID:
				replayed.Add(1)
			case sentinelID:
				sentinelCalls.Add(1)
			}
			return nil
		},
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, sentinelID)
	replayStop()
	if replayed.Load() != 0 || sentinelCalls.Load() != 1 {
		t.Fatalf("cancelled job %d replayed=%d sentinelCalls=%d, want 0/1", cancelledID, replayed.Load(), sentinelCalls.Load())
	}
}

func (e *middlewareEnv) testNormalSuccessAndWrappingOrder(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	const opRef = "0123456789abcdef"
	id := e.enqueueMWJob(t, "success", 3, []byte(`{"op_ref":"`+opRef+`"}`))

	var mu sync.Mutex
	var order []string
	var mwSawOpRef string
	var mwSawSpan bool
	var effects atomic.Int32
	var timeoutCalls atomic.Int32
	worker := &testWorker[mwArgs]{
		timeout: func(*river.Job[mwArgs]) time.Duration {
			timeoutCalls.Add(1)
			return -1
		},
		middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
			return []rivertype.WorkerMiddleware{
				river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
					mu.Lock()
					order = append(order, "outer_before")
					mwSawOpRef = correlation.OperationRef(ctx)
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
		work: func(ctx context.Context, _ *river.Job[mwArgs]) error {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > 10*time.Second {
				t.Errorf("attempt started without client-bounded deadline: ok=%v remaining=%v", ok, time.Until(deadline))
			}
			mu.Lock()
			order = append(order, "work")
			mu.Unlock()
			effects.Add(1)
			return nil
		},
	}
	stop := startWorker(t, e.workerPool, worker, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, id)
	stop()

	if timeoutCalls.Load() != 0 {
		t.Fatalf("custom Timeout was called %d times, want 0", timeoutCalls.Load())
	}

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
	sj := inspectJob(t, e.db, id)
	if sj.state != "completed" || sj.attempt != 1 || !sj.finalized || sj.errorCount != 0 {
		t.Fatalf("unexpected completed job: %+v", sj)
	}
	tel.assertSingleAttempt(t, "success", "")
}

func (e *middlewareEnv) testHandlerPanicRedacted(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "handler_panic", 1, nil)
	var workCalls atomic.Int32
	var nextRetryCalls atomic.Int32
	worker := &testWorker[mwArgs]{
		nextRetry: func(*river.Job[mwArgs]) time.Time {
			nextRetryCalls.Add(1)
			panic("custom NextRetry must not run: " + privateMarker)
		},
		work: func(context.Context, *river.Job[mwArgs]) error {
			workCalls.Add(1)
			panic("handler panic " + privateMarker)
		},
	}
	stop := startWorker(t, e.workerPool, worker, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
	stop()

	if workCalls.Load() != 1 || nextRetryCalls.Load() != 0 {
		t.Fatalf("workCalls=%d nextRetryCalls=%d, want 1/0", workCalls.Load(), nextRetryCalls.Load())
	}
	sj := inspectJob(t, e.db, id)
	if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_panic" {
		t.Fatalf("unexpected handler_panic job: %+v", sj)
	}
	tel.assertSingleAttempt(t, "panic", "job_panic")
}

func (e *middlewareEnv) testCustomNextRetryIgnored(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "custom_next_retry", 3, nil)
	var nextRetryCalls atomic.Int32
	worker := &testWorker[mwArgs]{
		nextRetry: func(*river.Job[mwArgs]) time.Time {
			nextRetryCalls.Add(1)
			panic("NextRetry panic " + privateMarker)
		},
		work: func(context.Context, *river.Job[mwArgs]) error {
			return fmt.Errorf("retryable: %s", privateMarker)
		},
	}
	stop := startWorker(t, e.workerPool, worker, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT attempt=1 AND coalesce(cardinality(errors),0)=1 FROM app.river_job WHERE id=$1`, id)
	stop()

	if nextRetryCalls.Load() != 0 {
		t.Fatalf("custom NextRetry was called %d times", nextRetryCalls.Load())
	}
	sj := inspectJob(t, e.db, id)
	if (sj.state != "retryable" && sj.state != "available") || sj.firstError != "job_failed" {
		t.Fatalf("unexpected retryable job: %+v", sj)
	}
	tel.assertSingleAttempt(t, "failed", "job_failed")
}

func (e *middlewareEnv) testPostNextPrivateError(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "post_next_private_error", 5, nil)
	var effects atomic.Int32
	var workCalls atomic.Int32
	worker := &testWorker[mwArgs]{
		middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
			return []rivertype.WorkerMiddleware{
				river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
					if err := next(ctx); err != nil {
						return err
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
	stop := startWorker(t, e.workerPool, worker, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, id)
	stop()

	sj := inspectJob(t, e.db, id)
	if sj.state != "cancelled" || sj.attempt != 1 || !sj.finalized || sj.errorCount != 1 || sj.firstError != "JobCancelError: job_failed" {
		t.Fatalf("unexpected post_next_private_error job: %+v", sj)
	}
	if workCalls.Load() != 1 || effects.Load() != 1 {
		t.Fatalf("workCalls=%d effects=%d, want 1/1", workCalls.Load(), effects.Load())
	}
	tel.assertSingleAttempt(t, "cancelled", "job_failed")
	e.assertJobNotReplayed(t, id)
}

func (e *middlewareEnv) testMiddlewareReplacingCtx(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "replaced_ctx", 1, nil)
	var workCalls atomic.Int32
	worker := &testWorker[mwArgs]{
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
	stop := startWorker(t, e.workerPool, worker, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
	stop()

	if workCalls.Load() != 0 {
		t.Fatalf("workCalls = %d, want 0", workCalls.Load())
	}
	sj := inspectJob(t, e.db, id)
	if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_failed" {
		t.Fatalf("unexpected replaced-ctx job: %+v", sj)
	}
	tel.assertSingleAttempt(t, "failed", "job_failed")
}

func (e *middlewareEnv) testPostNextShutdownCancel(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "post_next_shutdown", 5, nil)
	workDone := make(chan struct{})
	var effects atomic.Int32
	worker := &testWorker[mwArgs]{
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
	stop := startWorker(t, e.workerPool, worker, 1)
	select {
	case <-workDone:
	case <-time.After(10 * time.Second):
		t.Fatal("work did not complete before shutdown")
	}
	stop()

	if effects.Load() != 1 {
		t.Fatalf("effects = %d, want 1", effects.Load())
	}
	sj := inspectJob(t, e.db, id)
	if sj.state != "cancelled" || sj.attempt != 1 || !sj.finalized || sj.errorCount != 1 || sj.firstError != "JobCancelError: job_failed" {
		t.Fatalf("post-next shutdown job was rewound or not cancelled: %+v", sj)
	}
	tel.assertSingleAttempt(t, "cancelled", "job_failed")
}

func (e *middlewareEnv) testPostNextFailureAfterJobCompleteTx(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "complete_tx_then_post_err", 5, nil)
	var effects atomic.Int32
	worker := &testWorker[mwArgs]{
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
			return pgx.BeginFunc(ctx, e.workerPool, func(tx pgx.Tx) error {
				_, err := river.JobCompleteTx[*riverpgxv5.Driver](ctx, tx, job)
				return err
			})
		},
	}
	stop := startWorker(t, e.workerPool, worker, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, id)
	stop()

	if effects.Load() != 1 {
		t.Fatalf("effects = %d, want 1", effects.Load())
	}
	sj := inspectJob(t, e.db, id)
	if sj.state != "completed" || sj.attempt != 1 {
		t.Fatalf("unexpected completed-tx job: %+v", sj)
	}
	tel.assertSingleAttempt(t, "cancelled", "job_failed")
}

func (e *middlewareEnv) testRiverResumablePostWorkError(t *testing.T) {
	for _, swallow := range []bool{false, true} {
		name := "propagated"
		if swallow {
			name = "swallowed_by_middleware"
		}
		t.Run(name, func(t *testing.T) {
			e.reset(t)
			tel := captureAttemptTelemetry(t)
			id := e.enqueueMWJob(t, "resumable_post_err", 5,
				[]byte(`{"river:resumable_step":"missing_`+privateMarker+`"}`))
			var effects atomic.Int32
			worker := &testWorker[mwArgs]{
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
			stop := startWorker(t, e.workerPool, worker, 1)
			pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, id)
			stop()

			if effects.Load() != 1 {
				t.Fatalf("effects = %d, want 1", effects.Load())
			}
			sj := inspectJob(t, e.db, id)
			if sj.state != "cancelled" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "JobCancelError: job_failed" {
				t.Fatalf("unexpected resumable post-work job (%s): %+v", name, sj)
			}
			tel.assertSingleAttempt(t, "cancelled", "job_failed")
		})
	}
}

func (e *middlewareEnv) testRecoveredUnmarshalPanic(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueArgs(t, panicUnmarshalArgs{Case: "unmarshal"}, 1, nil)
	var workCalls atomic.Int32
	stop := startWorker(t, e.workerPool, &testWorker[panicUnmarshalArgs]{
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
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='discarded' FROM app.river_job WHERE id=$1`, id)
	stop()

	if workCalls.Load() != 0 {
		t.Fatalf("workCalls = %d, want 0", workCalls.Load())
	}
	sj := inspectJob(t, e.db, id)
	if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_panic" {
		t.Fatalf("unexpected unmarshal-panic job: %+v", sj)
	}
	tel.assertSingleAttempt(t, "panic", "job_panic")
}

func (e *middlewareEnv) testRecoveredWorkPanicConvertedToShutdown(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "panic_then_shutdown", 1, nil)
	entered := make(chan struct{})
	worker := &testWorker[mwArgs]{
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
	stop := startWorker(t, e.workerPool, worker, 1)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("work never entered")
	}
	stop()

	sj := inspectJob(t, e.db, id)
	if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "job_panic" {
		t.Fatalf("shutdown-converted work panic was rewound or misclassified: %+v", sj)
	}
	tel.assertSingleAttempt(t, "panic", "job_panic")
}

func (e *middlewareEnv) testShutdownStopsIntake(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "shutdown_interrupt", 1, nil)
	entered := make(chan struct{})
	var workCalls atomic.Int32
	worker := &testWorker[mwArgs]{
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
	stop := startWorker(t, e.workerPool, worker, 1)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("middleware never entered")
	}
	stop()

	if workCalls.Load() != 0 {
		t.Fatalf("workCalls = %d, want 0", workCalls.Load())
	}
	sj := inspectJob(t, e.db, id)
	if sj.state != "available" || sj.attempt != 0 || sj.errorCount != 0 {
		t.Fatalf("interrupted attempt was not restored cleanly: %+v", sj)
	}
	tel.assertSingleAttempt(t, "interrupted", "context canceled")

	var completedCalls atomic.Int32
	nextStop := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(context.Context, *river.Job[mwArgs]) error {
			completedCalls.Add(1)
			return nil
		},
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1`, id)
	nextStop()
	if completedCalls.Load() != 1 {
		t.Fatalf("replacement completedCalls = %d, want 1", completedCalls.Load())
	}
}

func (e *middlewareEnv) testDomainReasonWrappedRetry(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	const wantReason = "mail_unconfirmed"
	id := e.enqueueMWJob(t, "mail_unconfirmed_wrapped", 2, nil)
	var workCalls atomic.Int32
	stop1 := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(_ context.Context, job *river.Job[mwArgs]) error {
			workCalls.Add(1)
			if job.ID != id || job.Attempt != 1 || len(job.Errors) != 0 {
				t.Errorf("unexpected first delivery: id=%d attempt=%d errors=%d", job.ID, job.Attempt, len(job.Errors))
			}
			return fmt.Errorf("smtp lost %s: %w", privateMarker, errMWUnconfirmed)
		},
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond,
		`SELECT attempt=1 AND coalesce(cardinality(errors),0)=1 FROM app.river_job WHERE id=$1`, id)
	stop1()

	if calls := workCalls.Load(); calls != 1 {
		t.Fatalf("first attempt ran %d times, want 1", calls)
	}
	sj1 := inspectJob(t, e.db, id)
	if (sj1.state != "retryable" && sj1.state != "available") || sj1.attempt != 1 || sj1.finalized || sj1.errorCount != 1 || sj1.firstError != wantReason {
		t.Fatalf("unexpected retryable job after attempt 1: %+v", sj1)
	}
	tel.assertSingleAttempt(t, "failed", wantReason)

	_, err := e.db.Exec(t.Context(), `UPDATE app.river_job SET state='available', scheduled_at=now() - interval '1 second' WHERE id=$1`, id)
	check(t, err)
	stop2 := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(_ context.Context, job *river.Job[mwArgs]) error {
			workCalls.Add(1)
			if job.ID != id || job.Attempt != 2 || len(job.Errors) != 1 || job.Errors[0].Error != wantReason {
				t.Errorf("retry did not receive the original job and safe reason: id=%d attempt=%d errors=%d", job.ID, job.Attempt, len(job.Errors))
			}
			return nil
		},
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond,
		`SELECT state='completed' AND attempt=2 FROM app.river_job WHERE id=$1`, id)
	stop2()

	if calls := workCalls.Load(); calls != 2 {
		t.Fatalf("worker ran %d times after retry, want 2", calls)
	}
	sj2 := inspectJob(t, e.db, id)
	if sj2.state != "completed" || sj2.attempt != 2 || !sj2.finalized || sj2.errorCount != 1 || sj2.firstError != wantReason {
		t.Fatalf("unexpected completed job after retry: %+v", sj2)
	}
	tel.assertAttemptSequence(t,
		struct{ outcome, reason string }{"failed", wantReason},
		struct{ outcome, reason string }{"success", ""},
	)
}

func (e *middlewareEnv) testPermanentCancelBlocksRetry(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	const (
		wantReason = "mail_conflict"
		wantStored = "JobCancelError: mail_conflict"
	)
	id := e.enqueueMWJob(t, "mail_conflict_wrapped", 5, nil)
	var workCalls, effects atomic.Int32
	stop := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(context.Context, *river.Job[mwArgs]) error {
			workCalls.Add(1)
			effects.Add(1)
			return fmt.Errorf("conflict %s: %w", privateMarker, river.JobCancel(errMWConflict))
		},
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond,
		`SELECT state='cancelled' AND finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, id)
	stop()

	if workCalls.Load() != 1 || effects.Load() != 1 {
		t.Fatalf("workCalls=%d effects=%d, want 1/1", workCalls.Load(), effects.Load())
	}
	sj := inspectJob(t, e.db, id)
	if sj.state != "cancelled" || sj.attempt != 1 || !sj.finalized || sj.errorCount != 1 || sj.firstError != wantStored {
		t.Fatalf("unexpected cancelled job: %+v", sj)
	}
	tel.assertSingleAttempt(t, "cancelled", wantReason)
	e.assertJobNotReplayed(t, id)
}

func (e *middlewareEnv) testMiddlewareShutdownCancelPreservesFailure(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	id := e.enqueueMWJob(t, "work_err_then_shutdown", 1, nil)
	entered := make(chan struct{})
	worker := &testWorker[mwArgs]{
		middleware: func(*rivertype.JobRow) []rivertype.WorkerMiddleware {
			return []rivertype.WorkerMiddleware{
				river.WorkerMiddlewareFunc(func(ctx context.Context, _ *rivertype.JobRow, next func(context.Context) error) error {
					err := next(ctx)
					if err != nil && ctx.Err() != nil {
						return ctx.Err()
					}
					return err
				}),
			}
		},
		work: func(ctx context.Context, _ *river.Job[mwArgs]) error {
			close(entered)
			<-ctx.Done()
			return fmt.Errorf("provider %s: %w", privateMarker, errMWUnconfirmed)
		},
	}
	stop := startWorker(t, e.workerPool, worker, 1)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("work never entered")
	}
	stop()

	sj := inspectJob(t, e.db, id)
	if sj.state != "discarded" || sj.attempt != 1 || sj.errorCount != 1 || sj.firstError != "mail_unconfirmed" {
		t.Fatalf("work failure downgraded to interruption during shutdown: %+v", sj)
	}
	tel.assertSingleAttempt(t, "failed", "mail_unconfirmed")
}

func (e *middlewareEnv) testJobCancelTx(t *testing.T) {
	e.reset(t)
	availID := e.enqueueMWJob(t, "cancel_available", 3, nil)
	probeID := e.enqueueMWJob(t, "cancel_probe", 1, nil)

	var cancelledAvail *rivertype.JobRow
	check(t, pgx.BeginFunc(t.Context(), e.workerPool, func(tx pgx.Tx) error {
		var err error
		cancelledAvail, err = e.inserter.JobCancelTx(t.Context(), tx, availID)
		return err
	}))
	if cancelledAvail == nil || cancelledAvail.State != rivertype.JobStateCancelled {
		t.Fatalf("JobCancelTx(available) returned %+v, want cancelled", cancelledAvail)
	}

	err := pgx.BeginFunc(t.Context(), e.workerPool, func(tx pgx.Tx) error {
		_, cancelErr := e.inserter.JobCancelTx(t.Context(), tx, 999999999)
		return cancelErr
	})
	if !errors.Is(err, rivertype.ErrNotFound) {
		t.Fatalf("JobCancelTx(non-existent) returned %v, want rivertype.ErrNotFound", err)
	}

	var availCalls, probeCalls atomic.Int32
	stopProbe := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(_ context.Context, job *river.Job[mwArgs]) error {
			switch job.ID {
			case availID:
				availCalls.Add(1)
			case probeID:
				probeCalls.Add(1)
			}
			return nil
		},
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, probeID)
	stopProbe()

	if availCalls.Load() != 0 || probeCalls.Load() != 1 {
		t.Fatalf("availCalls=%d probeCalls=%d, want 0/1", availCalls.Load(), probeCalls.Load())
	}
	sjAvail := inspectJob(t, e.db, availID)
	if sjAvail.state != "cancelled" || sjAvail.attempt != 0 || !sjAvail.finalized {
		t.Fatalf("unexpected cancelled available job: %+v", sjAvail)
	}

	var alreadyCompleted *rivertype.JobRow
	check(t, pgx.BeginFunc(t.Context(), e.workerPool, func(tx pgx.Tx) error {
		var err error
		alreadyCompleted, err = e.inserter.JobCancelTx(t.Context(), tx, probeID)
		return err
	}))
	if alreadyCompleted == nil || alreadyCompleted.State != rivertype.JobStateCompleted {
		t.Fatalf("JobCancelTx(completed) returned %+v, want completed", alreadyCompleted)
	}
	if sjProbe := inspectJob(t, e.db, probeID); sjProbe.state != "completed" {
		t.Fatalf("completed job altered by JobCancelTx: %+v", sjProbe)
	}

	e.reset(t)
	tel := captureAttemptTelemetry(t)
	runID := e.enqueueMWJob(t, "cancel_running", 5, nil)
	entered := make(chan struct{})
	signalEntered := sync.OnceFunc(func() { close(entered) })
	var causeMu sync.Mutex
	var gotCause error
	var runCalls atomic.Int32
	stopRun := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(ctx context.Context, _ *river.Job[mwArgs]) error {
			runCalls.Add(1)
			signalEntered()
			<-ctx.Done()
			causeMu.Lock()
			gotCause = context.Cause(ctx)
			causeMu.Unlock()
			return fmt.Errorf("canceled %s: %w", privateMarker, ctx.Err())
		},
	}, 1)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("running job never entered Work")
	}
	pgtest.AwaitSQL(t, e.db, 5*time.Second, 20*time.Millisecond, `SELECT state='running' FROM app.river_job WHERE id=$1`, runID)

	check(t, pgx.BeginFunc(t.Context(), e.workerPool, func(tx pgx.Tx) error {
		_, err := e.inserter.JobCancelTx(t.Context(), tx, runID)
		return err
	}))
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond,
		`SELECT state='cancelled' AND finalized_at IS NOT NULL FROM app.river_job WHERE id=$1`, runID)
	stopRun()

	causeMu.Lock()
	remoteCause := gotCause
	causeMu.Unlock()
	if !errors.Is(remoteCause, rivertype.ErrJobCancelledRemotely) {
		t.Fatalf("running job context cause = %v, want rivertype.ErrJobCancelledRemotely", remoteCause)
	}
	if runCalls.Load() != 1 {
		t.Fatalf("runCalls = %d, want 1", runCalls.Load())
	}
	sjRun := inspectJob(t, e.db, runID)
	if sjRun.state != "cancelled" || sjRun.attempt != 1 || !sjRun.finalized || sjRun.errorCount != 1 || sjRun.firstError != "JobCancelError: job cancelled remotely" {
		t.Fatalf("unexpected remotely cancelled job: %+v", sjRun)
	}
	tel.assertSingleAttempt(t, "cancelled", "job_failed")
}

func (e *middlewareEnv) testDelayedAttemptOneSpanLink(t *testing.T) {
	e.reset(t)
	tel := captureAttemptTelemetry(t)
	const (
		parentTrace = "0123456789abcdef0123456789abcdef"
		parentSpan  = "0123456789abcdef"
		opRef       = "fedcba9876543210"
	)
	meta := []byte(`{"traceparent":"00-` + parentTrace + `-` + parentSpan + `-01","op_ref":"` + opRef + `"}`)
	immediateID := e.enqueueMWJob(t, "immediate", 3, meta)
	delayedID := e.enqueueMWJob(t, "delayed", 3, meta)
	_, err := e.db.Exec(t.Context(), `UPDATE app.river_job SET created_at = scheduled_at - interval '2 seconds' WHERE id=$1`, delayedID)
	check(t, err)

	stop := startWorker(t, e.workerPool, &testWorker[mwArgs]{
		work: func(context.Context, *river.Job[mwArgs]) error { return nil },
	}, 1)
	pgtest.AwaitSQL(t, e.db, 15*time.Second, 20*time.Millisecond,
		`SELECT (SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$1)
		    AND (SELECT state='completed' AND attempt=1 FROM app.river_job WHERE id=$2)`,
		immediateID, delayedID)
	stop()

	byID := make(map[string]sdktrace.ReadOnlySpan, 2)
	for _, sp := range tel.spanRecorder.Ended() {
		if sp.Name() != "river.attempt" {
			continue
		}
		for _, a := range sp.Attributes() {
			if a.Key == "job.id" {
				byID[a.Value.String()] = sp
			}
		}
	}
	immSpan, ok := byID[strconv.FormatInt(immediateID, 10)]
	if !ok {
		t.Fatalf("missing river.attempt span for immediate job %d", immediateID)
	}
	if immSpan.SpanContext().TraceID().String() != parentTrace ||
		immSpan.Parent().SpanID().String() != parentSpan ||
		len(immSpan.Links()) != 0 {
		t.Fatalf("immediate attempt-1 job did not inherit parent trace: trace=%s parent=%s links=%+v",
			immSpan.SpanContext().TraceID(), immSpan.Parent().SpanID(), immSpan.Links())
	}
	delSpan, ok := byID[strconv.FormatInt(delayedID, 10)]
	if !ok {
		t.Fatalf("missing river.attempt span for delayed job %d", delayedID)
	}
	if delSpan.SpanContext().TraceID().String() == parentTrace ||
		delSpan.Parent().IsValid() ||
		len(delSpan.Links()) != 1 ||
		delSpan.Links()[0].SpanContext.TraceID().String() != parentTrace ||
		delSpan.Links()[0].SpanContext.SpanID().String() != parentSpan {
		t.Fatalf("delayed attempt-1 job did not use span link without parent: trace=%s parentValid=%v links=%+v",
			delSpan.SpanContext().TraceID(), delSpan.Parent().IsValid(), delSpan.Links())
	}
}

func TestRiverWorkerMiddlewareExecutionPaths(t *testing.T) {
	env := newMiddlewareEnv(t)
	t.Run("normal_success_and_wrapping_order", env.testNormalSuccessAndWrappingOrder)
	t.Run("handler_panic_redacted_without_stack_trace", env.testHandlerPanicRedacted)
	t.Run("custom_next_retry_is_ignored_on_retryable_failure", env.testCustomNextRetryIgnored)
	t.Run("post_next_private_error_prevents_blind_replay", env.testPostNextPrivateError)
	t.Run("middleware_replacing_ctx_sanitizes_internal_river_error", env.testMiddlewareReplacingCtx)
	t.Run("post_next_shutdown_cancel_does_not_rewind_committed_effect", env.testPostNextShutdownCancel)
	t.Run("post_next_failure_after_job_complete_tx_never_reports_success", env.testPostNextFailureAfterJobCompleteTx)
	t.Run("river_resumable_post_work_error_covered_by_admission", env.testRiverResumablePostWorkError)
	t.Run("recovered_unmarshal_panic_before_work_fails_closed", env.testRecoveredUnmarshalPanic)
	t.Run("recovered_work_panic_converted_to_shutdown_cancel_not_rewound", env.testRecoveredWorkPanicConvertedToShutdown)
	t.Run("shutdown_stops_intake_and_restores_attempt", env.testShutdownStopsIntake)
	t.Run("domain_reason_wrapped_retry_and_next_attempt", env.testDomainReasonWrappedRetry)
	t.Run("permanent_cancel_safe_reason_blocks_retry", env.testPermanentCancelBlocksRetry)
	t.Run("middleware_shutdown_cancel_preserves_work_failure", env.testMiddlewareShutdownCancelPreservesFailure)
	t.Run("job_cancel_tx_available_running_and_guards", env.testJobCancelTx)
	t.Run("delayed_attempt_one_uses_span_link_not_parent", env.testDelayedAttemptOneSpanLink)
}
