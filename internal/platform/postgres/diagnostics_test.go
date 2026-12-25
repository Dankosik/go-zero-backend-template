package postgres_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/postgres"
)

func TestClassify(t *testing.T) {
	cfg, err := pgconn.ParseConfig("postgres://127.0.0.1/db?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return nil, os.ErrDeadlineExceeded
	}
	_, timeout := pgconn.ConnectConfig(t.Context(), cfg)
	if !pgconn.Timeout(timeout) || errors.Is(timeout, context.DeadlineExceeded) {
		t.Fatal("expected a driver timeout independent of the caller deadline")
	}
	for _, tt := range []struct {
		err   error
		kind  postgres.Kind
		cause string
	}{
		{nil, postgres.Other, "none"},
		{timeout, postgres.Timeout, "deadline"},
		{postgres.ErrAcquireTimeout, postgres.Unavailable, "deadline"},
		{context.DeadlineExceeded, postgres.Timeout, "deadline"},
		{context.Canceled, postgres.Canceled, "canceled"},
		{pgconn.ErrConnClosed, postgres.Unavailable, "connection"},
		{&tls.CertificateVerificationError{Err: errors.New("untrusted")}, postgres.Unavailable, "trust"},
		{postgres.ErrTarget, postgres.Target, "target"},
		{&pgconn.PgError{Code: "23505"}, postgres.UniqueViolation, "23505"},
		{&pgconn.PgError{Code: "57014"}, postgres.Timeout, "57014"},
		{&pgconn.PgError{Code: "secret"}, postgres.Other, "failed"},
	} {
		if kind, cause := postgres.Classify(t.Context(), tt.err); kind != tt.kind || cause != tt.cause {
			t.Errorf("%T classified as %v/%s, want %v/%s", tt.err, kind, cause, tt.kind, tt.cause)
		}
	}
	for _, code := range []string{"40001", "40P01", "55P03", "53300", "42501", "42P01", "42703", "57P01", "57P02", "57P03", "28P01", "28000", "3D000"} {
		err := errors.Join(errors.New("command"), &pgconn.PgError{Code: code})
		if kind, cause := postgres.Classify(t.Context(), err); kind != postgres.Unavailable || cause != code {
			t.Errorf("%s classified as %v/%s", code, kind, cause)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if kind, cause := postgres.Classify(ctx, pgconn.ErrConnClosed); kind != postgres.Canceled || cause != "canceled" {
		t.Fatal("connection error masked caller cancellation")
	}
}

func TestObservePool(t *testing.T) {
	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var logs bytes.Buffer
	defer logx.SetWriter(logx.Reset())
	logx.SetWriter(logx.NewWriter(&logs))
	_, cause := postgres.Classify(ctx, &pgconn.PgError{
		Code: "42501", Message: "secret@example.test", Detail: "SELECT secret",
	})
	postgres.Observe(ctx, pool, postgres.Observation{
		Message: "ledger postgres",
		Phase:   "write",
		Elapsed: time.Millisecond,
		Outcome: "unavailable",
		Cause:   cause,
	})
	var event map[string]any
	if json.Unmarshal(logs.Bytes(), &event) != nil || bytes.Contains(logs.Bytes(), []byte("secret")) || bytes.Contains(logs.Bytes(), []byte("pgxTestCanary")) {
		t.Fatal("diagnostic malformed or leaked sensitive data")
	}
	if event["phase"] != "write" || event["outcome"] != "unavailable" || event["cause"] != "42501" || event["max"] != float64(1) {
		t.Fatal("incorrect phase, result or pool capacity")
	}
	for _, key := range []string{"acquired", "idle", "constructing", "canceled_acquires", "empty_wait_ms"} {
		if event[key] != float64(0) {
			t.Errorf("missing or nonzero %s on a fresh pool", key)
		}
	}
}

func TestTechnicalOutcomeAndObserver(t *testing.T) {
	if errors.Is(postgres.ErrAcquireTimeout, context.DeadlineExceeded) {
		t.Fatal("ErrAcquireTimeout matched context.DeadlineExceeded")
	}
	kind, outcome, cause := postgres.TechnicalOutcome(t.Context(), postgres.ErrAcquireTimeout)
	if kind != postgres.Unavailable || outcome != "unavailable" || cause != "deadline" {
		t.Fatalf("TechnicalOutcome(ErrAcquireTimeout) = (%v, %q, %q)", kind, outcome, cause)
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if kind, outcome, cause := postgres.TechnicalOutcome(canceled, postgres.ErrAcquireTimeout); kind != postgres.Canceled || outcome != "canceled" || cause != "canceled" {
		t.Fatalf("canceled ctx did not override ErrAcquireTimeout: (%v, %q, %q)", kind, outcome, cause)
	}
	if _, outcome, cause := postgres.TechnicalOutcome(canceled, errors.Join(postgres.ErrCommitUnknown, io.ErrUnexpectedEOF)); outcome != "outcome_unknown" || cause != "connection" {
		t.Fatalf("canceled ctx hid ErrCommitUnknown: (%q, %q)", outcome, cause)
	}
	if _, outcome, cause := postgres.TechnicalOutcome(canceled, errors.Join(postgres.ErrCommitAborted, &pgconn.PgError{Code: "40001"})); outcome != "aborted" || cause != "40001" {
		t.Fatalf("canceled ctx hid ErrCommitAborted: (%q, %q)", outcome, cause)
	}

	var nilObs postgres.Observer
	if conn, err := nilObs.Acquire(t.Context(), time.Second, 0); conn != nil || !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("nil pool Observer.Acquire = (%v, %v), want ErrTarget", conn, err)
	}

	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	var logs bytes.Buffer
	defer logx.SetWriter(logx.Reset())
	logx.SetWriter(logx.NewWriter(&logs))

	sentinel := errors.New("mapped_unavailable")
	commitMapped := errors.New("mapped_commit")
	obs := postgres.Observer{
		Pool:    pool,
		Message: "ledger postgres",
		MapError: func(ctx context.Context, err error) postgres.Result {
			kind, outcome, cause := postgres.TechnicalOutcome(ctx, err)
			if kind == postgres.Unavailable {
				return postgres.Result{Outcome: outcome, Cause: cause, Err: sentinel}
			}
			return postgres.Result{Outcome: outcome, Cause: cause, Err: err}
		},
		MapCommit: func(err error) postgres.Result {
			return postgres.Result{Outcome: "aborted", Cause: "23514", Err: commitMapped}
		},
	}

	if conn, err := obs.Acquire(ctx, 0, 10*time.Millisecond); conn != nil || !errors.Is(err, sentinel) {
		t.Fatalf("Observer.Acquire(0) = (%v, %v), want mapped unavailable", conn, err)
	}
	if err := obs.Report(ctx, "begin", time.Now(), nil); err != nil {
		t.Fatalf("Report(begin, nil) = %v", err)
	}
	if err := obs.Report(ctx, "write", time.Now(), nil); err != nil {
		t.Fatalf("Report(write, nil) = %v", err)
	}
	if err := obs.Report(ctx, "write", time.Now(), pgconn.ErrConnClosed); !errors.Is(err, sentinel) {
		t.Fatalf("Report(write, err) = %v, want mapped unavailable", err)
	}
	if err := obs.Report(ctx, "commit", time.Now(), nil); err != nil {
		t.Fatalf("Report(commit, nil) = %v", err)
	}
	if err := obs.Report(ctx, "commit", time.Now(), postgres.ErrCommitAborted); !errors.Is(err, commitMapped) {
		t.Fatalf("Report(commit, err) = %v, want mapped commit error", err)
	}
	defaultCommitObs := postgres.Observer{Pool: pool, Message: "ledger postgres", MapError: obs.MapError}
	unknownCommit := errors.Join(postgres.ErrCommitUnknown, io.ErrUnexpectedEOF)
	if err := defaultCommitObs.Report(ctx, "commit", time.Now(), unknownCommit); !errors.Is(err, postgres.ErrCommitUnknown) {
		t.Fatalf("Report(commit, unknown, MapCommit=nil) = %v, want ErrCommitUnknown", err)
	}
	abortedCommit := errors.Join(postgres.ErrCommitAborted, &pgconn.PgError{Code: "40001"})
	if err := defaultCommitObs.Report(ctx, "commit", time.Now(), abortedCommit); !errors.Is(err, postgres.ErrCommitAborted) {
		t.Fatalf("Report(commit, aborted, MapCommit=nil) = %v, want ErrCommitAborted", err)
	}
	if err := obs.Report(ctx, "rollback", time.Now(), context.DeadlineExceeded); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Report(rollback, err) = %v, want DeadlineExceeded", err)
	}
	if err := obs.Report(ctx, "rollback", time.Now(), pgconn.ErrConnClosed); !errors.Is(err, pgconn.ErrConnClosed) {
		t.Fatalf("Report(rollback, closed) = %v, want ErrConnClosed", err)
	}
	pool.Close()
	if conn, err := obs.Acquire(ctx, time.Second, 10*time.Millisecond); conn != nil || !errors.Is(err, sentinel) {
		t.Fatalf("Observer.Acquire(closed pool) = (%v, %v), want mapped unavailable", conn, err)
	}

	var phases []string
	for line := range bytes.SplitSeq(bytes.TrimSpace(logs.Bytes()), []byte{'\n'}) {
		var ev struct {
			Phase   string `json:"phase"`
			Outcome string `json:"outcome"`
			Cause   string `json:"cause"`
		}
		if err := json.Unmarshal(line, &ev); err != nil {
			t.Fatalf("invalid log line %q: %v", line, err)
		}
		phases = append(phases, ev.Phase+"="+ev.Outcome+"/"+ev.Cause)
	}
	want := []string{
		"acquire=unavailable/deadline",
		"write=ok/none",
		"write=unavailable/connection",
		"commit=ok/none",
		"commit=aborted/23514",
		"commit=outcome_unknown/connection",
		"commit=aborted/40001",
		"rollback=timeout/deadline",
		"rollback=unavailable/connection",
		"acquire=unavailable/failed",
	}
	if len(phases) != len(want) {
		t.Fatalf("observed phases = %v, want %v", phases, want)
	}
	for i := range want {
		if phases[i] != want[i] {
			t.Fatalf("phase[%d] = %q, want %q (all=%v)", i, phases[i], want[i], phases)
		}
	}
}

func TestObservePoolAndOperationMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		if err := mp.Shutdown(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})

	var logs bytes.Buffer
	defer logx.SetWriter(logx.Reset())
	logx.SetWriter(logx.NewWriter(&logs))

	ctx, cfg, _ := testConfig(t)
	pool, err := postgres.NewPool(ctx, "ledger2", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	postgres.ObservePool(nil, "app")()
	postgres.ObservePool(pool, "")()
	stopPool := postgres.ObservePool(pool, "app")
	defer stopPool()

	obs := postgres.Observer{Pool: pool, Message: "ledger postgres"}
	if conn, err := obs.Acquire(ctx, 0, 0); conn != nil || err == nil {
		t.Fatalf("Observer.Acquire(0) = (%v, %v), want error", conn, err)
	}
	_ = obs.Report(ctx, "write", time.Now().Add(-5*time.Millisecond), &pgconn.PgError{Code: "57014"})
	_ = obs.Report(ctx, "commit", time.Now().Add(-10*time.Millisecond), errors.Join(postgres.ErrCommitUnknown, io.ErrUnexpectedEOF))

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}

	metricsByName := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			metricsByName[m.Name] = m
		}
	}

	poolGauge, ok := metricsByName["db_pool_connections"].Data.(metricdata.Gauge[int64])
	if !ok {
		t.Fatalf("missing db_pool_connections gauge: %v", metricsByName)
	}
	gotStates := map[string]int64{}
	for _, dp := range poolGauge.DataPoints {
		role, _ := dp.Attributes.Value("db.pool.role")
		state, _ := dp.Attributes.Value("state")
		if role.AsString() != "app" {
			t.Fatalf("unexpected pool role %q", role.AsString())
		}
		gotStates[state.AsString()] = dp.Value
	}
	for state, wantVal := range map[string]int64{"acquired": 0, "idle": 0, "constructing": 0, "max": 1} {
		if got, present := gotStates[state]; !present || got != wantVal {
			t.Fatalf("db_pool_connections[%s] = (%d, %v), want (%d, true)", state, got, present, wantVal)
		}
	}

	for _, name := range []string{"db_pool_acquire_canceled_total", "db_pool_empty_wait_seconds_total"} {
		m, present := metricsByName[name]
		if !present {
			t.Fatalf("missing pool metric %s", name)
		}
		roleAttr := attribute.NewSet(attribute.String("db.pool.role", "app"))
		switch data := m.Data.(type) {
		case metricdata.Sum[int64]:
			if len(data.DataPoints) != 1 || !data.DataPoints[0].Attributes.Equals(&roleAttr) {
				t.Fatalf("%s points = %+v", name, data.DataPoints)
			}
		case metricdata.Sum[float64]:
			if len(data.DataPoints) != 1 || !data.DataPoints[0].Attributes.Equals(&roleAttr) {
				t.Fatalf("%s points = %+v", name, data.DataPoints)
			}
		default:
			t.Fatalf("unexpected %s data type %T", name, m.Data)
		}
	}

	opsSum, ok := metricsByName["db_operations_total"].Data.(metricdata.Sum[int64])
	if !ok || len(opsSum.DataPoints) != 3 {
		t.Fatalf("db_operations_total = %+v, want 3 data points", metricsByName["db_operations_total"])
	}
	for _, wantSet := range []attribute.Set{
		attribute.NewSet(attribute.String("db.phase", "acquire"), attribute.String("db.outcome", "unavailable"), attribute.String("db.cause", "deadline")),
		attribute.NewSet(attribute.String("db.phase", "write"), attribute.String("db.outcome", "timeout"), attribute.String("db.cause", "57014")),
		attribute.NewSet(attribute.String("db.phase", "commit"), attribute.String("db.outcome", "outcome_unknown"), attribute.String("db.cause", "connection")),
	} {
		found := false
		for _, dp := range opsSum.DataPoints {
			if dp.Attributes.Equals(&wantSet) && dp.Value == 1 {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing db_operations_total point %v in %+v", wantSet.ToSlice(), opsSum.DataPoints)
		}
	}

	durHist, ok := metricsByName["db_operation_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("missing db_operation_duration_seconds histogram")
	}
	var durCount uint64
	for _, dp := range durHist.DataPoints {
		durCount += dp.Count
	}
	if durCount != 3 {
		t.Fatalf("db_operation_duration_seconds total count = %d, want 3", durCount)
	}

	commitSum, ok := metricsByName["db_commit_outcomes_total"].Data.(metricdata.Sum[int64])
	if !ok || len(commitSum.DataPoints) != 1 || commitSum.DataPoints[0].Value != 1 {
		t.Fatalf("db_commit_outcomes_total = %+v, want single commit point", metricsByName["db_commit_outcomes_total"])
	}
	wantCommit := attribute.NewSet(attribute.String("db.outcome", "outcome_unknown"))
	if !commitSum.DataPoints[0].Attributes.Equals(&wantCommit) {
		t.Fatalf("db_commit_outcomes_total attrs = %v, want %v", commitSum.DataPoints[0].Attributes.ToSlice(), wantCommit.ToSlice())
	}

	stopPool()
	var afterStop metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &afterStop); err != nil {
		t.Fatal(err)
	}
	for _, sm := range afterStop.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "db_pool_connections" {
				if g, ok := m.Data.(metricdata.Gauge[int64]); ok && len(g.DataPoints) != 0 {
					t.Fatalf("unregistered ObservePool still emitted %d points", len(g.DataPoints))
				}
			}
		}
	}
}
