package postgres

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"math"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/oteltest"
)

type syncWriteLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncWriteLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncWriteLogBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (b *syncWriteLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func captureWriteLogs(t testing.TB) *syncWriteLogBuffer {
	t.Helper()
	buf := &syncWriteLogBuffer{}
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(buf))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

func discardWriteLogs(t testing.TB) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(correlation.NewLogger(io.Discard))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

type stubTx struct {
	pgx.Tx
	exec     func(context.Context, string, ...any) (pgconn.CommandTag, error)
	commit   func(context.Context) error
	rollback func(context.Context) error
}

func (tx stubTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if tx.exec != nil {
		return tx.exec(ctx, sql, args...)
	}
	return pgconn.CommandTag{}, nil
}

func (tx stubTx) Commit(ctx context.Context) error {
	if tx.commit != nil {
		return tx.commit(ctx)
	}
	return nil
}

func (tx stubTx) Rollback(ctx context.Context) error {
	if tx.rollback != nil {
		return tx.rollback(ctx)
	}
	return pgx.ErrTxClosed
}

type stubConn struct {
	beginTx func(context.Context, pgx.TxOptions) (pgx.Tx, error)
	release func()
}

func (c stubConn) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return c.beginTx(ctx, txOptions)
}

func (c stubConn) Release() {
	if c.release != nil {
		c.release()
	}
}

func writeTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:55432/ledger2?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func parsePhaseLogs(t *testing.T, buf *syncWriteLogBuffer) []string {
	t.Helper()
	raw := bytes.TrimSpace(buf.Bytes())
	if len(raw) == 0 {
		return nil
	}
	var phases []string
	for line := range bytes.SplitSeq(raw, []byte{'\n'}) {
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
	return phases
}

func TestWriteObserverPhasesAndErrorMapping(t *testing.T) {
	pool := writeTestPool(t)
	logs := captureWriteLogs(t)

	sentinel := errors.New("mapped_unavailable")
	commitMapped := errors.New("mapped_commit")
	obs := Observer{
		Pool:    pool,
		Message: "ledger postgres",
		MapError: func(ctx context.Context, err error) Result {
			kind, outcome, cause := TechnicalOutcome(ctx, err)
			if kind == Unavailable {
				return Result{Outcome: outcome, Cause: cause, Err: sentinel}
			}
			return Result{Outcome: outcome, Cause: cause, Err: err}
		},
		MapCommit: func(error) Result {
			return Result{Outcome: "aborted", Cause: "23514", Err: commitMapped}
		},
	}
	defaultCommitObs := Observer{Pool: pool, Message: "ledger postgres", MapError: obs.MapError}

	released := 0
	connWith := func(tx pgx.Tx, beginErr error) stubConn {
		return stubConn{
			beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				return tx, beginErr
			},
			release: func() { released++ },
		}
	}

	if _, err := write(t.Context(), connWith(nil, pgconn.ErrConnClosed), 100*time.Millisecond, obs, func(context.Context, pgx.Tx) (int, bool, error) {
		t.Fatal("save called after BeginTx failure")
		return 0, false, nil
	}); !errors.Is(err, sentinel) {
		t.Fatalf("begin failure err = %v, want mapped unavailable", err)
	}

	if _, err := write(t.Context(), connWith(stubTx{
		rollback: func(context.Context) error { return context.DeadlineExceeded },
	}, nil), 100*time.Millisecond, obs, func(context.Context, pgx.Tx) (int, bool, error) {
		return 0, false, pgconn.ErrConnClosed
	}); !errors.Is(err, sentinel) {
		t.Fatalf("write failure err = %v, want mapped unavailable", err)
	}

	if v, err := write(t.Context(), connWith(stubTx{
		rollback: func(context.Context) error { return nil },
	}, nil), 100*time.Millisecond, obs, func(context.Context, pgx.Tx) (int, bool, error) {
		return 7, false, nil
	}); err != nil || v != 7 {
		t.Fatalf("unchanged write = (%d, %v), want (7, nil)", v, err)
	}

	if v, err := write(t.Context(), connWith(stubTx{}, nil), 100*time.Millisecond, obs, func(context.Context, pgx.Tx) (int, bool, error) {
		return 9, true, nil
	}); err != nil || v != 9 {
		t.Fatalf("committed write = (%d, %v), want (9, nil)", v, err)
	}

	if _, err := write(t.Context(), connWith(stubTx{
		commit:   func(context.Context) error { return &pgconn.PgError{Code: "40001"} },
		rollback: func(context.Context) error { return pgconn.ErrConnClosed },
	}, nil), 100*time.Millisecond, obs, func(context.Context, pgx.Tx) (int, bool, error) {
		return 1, true, nil
	}); !errors.Is(err, commitMapped) {
		t.Fatalf("mapped commit error = %v, want %v", err, commitMapped)
	}

	if _, err := write(t.Context(), connWith(stubTx{
		commit: func(context.Context) error { return io.ErrUnexpectedEOF },
	}, nil), 100*time.Millisecond, defaultCommitObs, func(context.Context, pgx.Tx) (int, bool, error) {
		return 1, true, nil
	}); !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("default unknown commit error = %v, want ErrCommitUnknown", err)
	}

	if _, err := write(t.Context(), connWith(stubTx{
		commit: func(context.Context) error { return &pgconn.PgError{Code: "40001"} },
	}, nil), 100*time.Millisecond, defaultCommitObs, func(context.Context, pgx.Tx) (int, bool, error) {
		return 1, true, nil
	}); !errors.Is(err, ErrCommitAborted) {
		t.Fatalf("default aborted commit error = %v, want ErrCommitAborted", err)
	}

	if released != 7 {
		t.Fatalf("conn.Release calls = %d, want 7", released)
	}
	want := []string{
		"begin=unavailable/connection",
		"write=unavailable/connection",
		"rollback=timeout/deadline",
		"write=ok/none",
		"rollback=ok/none",
		"write=ok/none",
		"commit=ok/none",
		"write=ok/none",
		"commit=aborted/23514",
		"rollback=unavailable/connection",
		"write=ok/none",
		"commit=outcome_unknown/connection",
		"write=ok/none",
		"commit=aborted/40001",
	}
	if got := parsePhaseLogs(t, logs); !slices.Equal(got, want) {
		t.Fatalf("observed phases = %v, want %v", got, want)
	}
}

func TestWriteIsolatesPhaseLatencyFromRollbackAndRelease(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	pool := writeTestPool(t)
	discardWriteLogs(t)

	obs := Observer{Pool: pool, Message: "ledger postgres"}
	synctest.Test(t, func(t *testing.T) {
		conn := stubConn{
			beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
				return stubTx{
					rollback: func(context.Context) error {
						time.Sleep(40 * time.Millisecond)
						return nil
					},
				}, nil
			},
			release: func() {
				time.Sleep(30 * time.Millisecond)
			},
		}
		_, err := write(t.Context(), conn, 100*time.Millisecond, obs, func(context.Context, pgx.Tx) (int, bool, error) {
			time.Sleep(10 * time.Millisecond)
			return 0, false, errors.New("write failed")
		})
		if err == nil {
			t.Fatal("expected write error")
		}
	})

	metricsByName := oteltest.CollectMetrics(t, reader)
	durHist, ok := metricsByName["db_operation_duration_seconds"].Data.(metricdata.Histogram[float64])
	if !ok {
		t.Fatalf("missing db_operation_duration_seconds histogram")
	}
	gotByPhase := map[string]float64{}
	for _, dp := range durHist.DataPoints {
		phase, _ := dp.Attributes.Value("db.phase")
		gotByPhase[phase.AsString()] = dp.Sum
	}
	if math.Abs(gotByPhase["write"]-0.010) > 1e-6 {
		t.Fatalf("write duration = %vs, want 0.010s (isolated from rollback and release)", gotByPhase["write"])
	}
	if math.Abs(gotByPhase["rollback"]-0.040) > 1e-6 {
		t.Fatalf("rollback duration = %vs, want 0.040s (isolated from release)", gotByPhase["rollback"])
	}
}

func TestWriteCommitPanicDoesNotEmitCommitOK(t *testing.T) {
	reader := oteltest.RecordMetrics(t)
	pool := writeTestPool(t)
	logs := captureWriteLogs(t)

	obs := Observer{Pool: pool, Message: "ledger postgres"}
	rolledBack := false
	released := false
	conn := stubConn{
		beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			return stubTx{
				commit: func(context.Context) error {
					panic("commit boom")
				},
				rollback: func(context.Context) error {
					rolledBack = true
					return nil
				},
			}, nil
		},
		release: func() { released = true },
	}

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = write(t.Context(), conn, 100*time.Millisecond, obs, func(context.Context, pgx.Tx) (int, bool, error) {
			return 1, true, nil
		})
	}()
	if recovered != "commit boom" {
		t.Fatalf("recovered = %v, want commit boom", recovered)
	}
	if !rolledBack || !released {
		t.Fatalf("rolledBack=%t released=%t, want both true", rolledBack, released)
	}
	want := []string{"write=ok/none", "rollback=ok/none"}
	if got := parsePhaseLogs(t, logs); !slices.Equal(got, want) {
		t.Fatalf("observed phases after commit panic = %v, want %v", got, want)
	}
	metricsByName := oteltest.CollectMetrics(t, reader)
	if m, ok := metricsByName["db_commit_outcomes_total"]; ok {
		t.Fatalf("db_commit_outcomes_total unexpectedly emitted after commit panic: %+v", m)
	}
}

func TestWriteUsesConfiguredWriteTimeouts(t *testing.T) {
	discardWriteLogs(t)
	pool := writeTestPool(t)
	recordWriteTimeouts(pool, writeTimeouts{lockMillis: 900, statementMillis: 2000})
	t.Cleanup(func() { _ = ClosePool(t.Context(), pool) })

	var gotSQL string
	conn := stubConn{
		beginTx: func(context.Context, pgx.TxOptions) (pgx.Tx, error) {
			return stubTx{
				exec: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
					gotSQL = sql
					return pgconn.CommandTag{}, nil
				},
			}, nil
		},
	}
	v, err := write(t.Context(), conn, 100*time.Millisecond, Observer{Pool: pool}, func(context.Context, pgx.Tx) (int, bool, error) {
		return 1, true, nil
	})
	if err != nil || v != 1 {
		t.Fatalf("write = (%d, %v), want (1, nil)", v, err)
	}
	want := "SET LOCAL lock_timeout='900ms'; SET LOCAL statement_timeout='2s'"
	if gotSQL != want {
		t.Fatalf("write SET LOCAL = %q, want %q", gotSQL, want)
	}
}
