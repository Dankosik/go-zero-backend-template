package worker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/postgrestest"
	local "example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/telemetry"
	"example.com/backend/internal/platform/worker"
)

func isolateTelemetry(t *testing.T) {
	t.Helper()
	oteltest.IsolateGlobals(t)
	otel.SetMeterProvider(noop.NewMeterProvider())
}

func TestRunLifecycleAndDrainTimeoutLeakGuard(t *testing.T) {
	isolateTelemetry(t)
	fix := postgrestest.WriteFixture(t, "worker-pass-canary\n")
	opts := worker.Options{
		Owner:       "orders",
		ServiceName: "orders-worker",
		Postgres:    fix.Config("orders", "orders_worker"),
	}

	t.Run("normal_return_closes_pool", func(t *testing.T) {
		var poolRef *pgxpool.Pool
		err := worker.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef = pool
			return nil
		})
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
		if poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef) {
			t.Fatal("pool was not closed on clean return")
		}
	})

	t.Run("callback_panic_closes_pool_and_propagates", func(t *testing.T) {
		var poolRef *pgxpool.Pool
		const panicValue = "worker callback panic"
		defer func() {
			if got := recover(); got != panicValue {
				t.Errorf("Run panic = %v, want %v", got, panicValue)
			}
			if poolRef == nil || !postgrestest.IsClosedPool(t.Context(), poolRef) {
				t.Error("pool was not closed on callback panic")
			}
		}()
		_ = worker.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef = pool
			panic(panicValue)
		})
	})

	t.Run("drain_timeout_skips_blocking_pool_close", func(t *testing.T) {
		var poolRef *pgxpool.Pool
		t.Cleanup(func() {
			if poolRef != nil {
				poolRef.Close()
			}
		})
		err := worker.Run(t.Context(), opts, func(_ context.Context, pool *pgxpool.Pool) error {
			poolRef = pool
			return fmt.Errorf("stuck handler: %w", worker.ErrDrainTimeout)
		})
		if !errors.Is(err, worker.ErrDrainTimeout) {
			t.Fatalf("Run returned %v, want ErrDrainTimeout", err)
		}
		if poolRef == nil || postgrestest.IsClosedPool(t.Context(), poolRef) {
			t.Fatal("pool was closed despite ErrDrainTimeout")
		}
	})

	t.Run("rejects_nil_run_and_canceled_context", func(t *testing.T) {
		if err := worker.Run(t.Context(), opts, nil); !errors.Is(err, worker.ErrConfig) {
			t.Fatalf("nil run returned %v, want ErrConfig", err)
		}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := worker.Run(canceled, opts, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("run entered on canceled context")
			return nil
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled Run returned %v, want context.Canceled", err)
		}
	})

	t.Run("distinguishes_internal_startup_timeout_from_parent_deadline", func(t *testing.T) {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			for {
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				wg.Go(func() {
					<-stop
					_ = conn.Close()
				})
			}
		})
		t.Cleanup(func() {
			close(stop)
			_ = ln.Close()
			wg.Wait()
		})

		stalled := fix
		stalled.Address = ln.Addr().String()
		stalledOpts := worker.Options{
			Owner:          "orders",
			ServiceName:    "orders-worker",
			Postgres:       stalled.Config("orders", "orders_worker"),
			StartupTimeout: 50 * time.Millisecond,
			CheckAccess: func(ctx context.Context, pool *pgxpool.Pool) error {
				return pool.Ping(ctx)
			},
		}
		err = worker.Run(t.Context(), stalledOpts, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("run entered despite stalled postgres")
			return nil
		})
		if !errors.Is(err, worker.ErrStartup) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("internal startup timeout = %v, want ErrStartup", err)
		}

		parent, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		stalledOpts.StartupTimeout = 2 * time.Second
		err = worker.Run(parent, stalledOpts, func(context.Context, *pgxpool.Pool) error {
			t.Fatal("run entered despite parent deadline")
			return nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("parent deadline = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("rejects_invalid_telemetry_and_postgres_config", func(t *testing.T) {
		badTel := opts
		badTel.Telemetry = &telemetry.Config{Enabled: true, Endpoint: "bad"}
		if err := worker.Run(t.Context(), badTel, func(context.Context, *pgxpool.Pool) error { return nil }); !errors.Is(err, worker.ErrConfig) || !errors.Is(err, telemetry.ErrConfig) {
			t.Fatalf("invalid telemetry = %v, want worker.ErrConfig + telemetry.ErrConfig", err)
		}
		badPG := opts
		badPG.Postgres = postgres.Config{}
		if err := worker.Run(t.Context(), badPG, func(context.Context, *pgxpool.Pool) error { return nil }); !errors.Is(err, worker.ErrConfig) || !errors.Is(err, postgres.ErrConfig) {
			t.Fatalf("invalid postgres = %v, want worker.ErrConfig + postgres.ErrConfig", err)
		}
	})
}

func TestReportFailure(t *testing.T) {
	var buf bytes.Buffer
	if code := worker.ReportFailure(&buf, "orders jobs", nil, func(error) string { return "unused" }); code != 0 || buf.Len() != 0 {
		t.Fatalf("nil err got code=%d buf=%q", code, buf.String())
	}
	code := worker.ReportFailure(&buf, "orders jobs", errors.New("raw secret"), func(error) string { return "job_startup_failed" })
	if code != 1 || buf.String() != "orders jobs failed job_startup_failed\n" {
		t.Fatalf("error got code=%d buf=%q", code, buf.String())
	}
}

func TestRunLogsProcessRuntimeOnlyAfterStartup(t *testing.T) {
	isolateTelemetry(t)
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

	fix := postgrestest.WriteFixture(t, "worker-runtime-log-canary\n")
	opts := worker.Options{
		Owner:       "orders",
		ServiceName: "orders-worker",
		Postgres:    fix.Config("orders", "orders_worker"),
	}

	denied := opts
	denied.CheckAccess = func(context.Context, *pgxpool.Pool) error {
		return errors.New("access_denied")
	}
	if err := worker.Run(t.Context(), denied, func(context.Context, *pgxpool.Pool) error {
		t.Fatal("run entered after failed CheckAccess")
		return nil
	}); err == nil {
		t.Fatal("expected CheckAccess error")
	}
	if strings.Contains(logs.String(), `"process_runtime"`) {
		t.Fatalf("failed CheckAccess emitted process_runtime log: %s", logs.String())
	}

	if err := worker.Run(t.Context(), opts, func(context.Context, *pgxpool.Pool) error {
		return nil
	}); err != nil {
		t.Fatalf("Run() = %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, `"msg":"process_runtime"`) || !strings.Contains(out, `"role":"worker"`) {
		t.Fatalf("missing process_runtime worker log: %s", out)
	}
}
