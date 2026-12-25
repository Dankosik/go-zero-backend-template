package svc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/postgres"
)

func TestCheckAccessPreservesContextErrors(t *testing.T) {
	t.Parallel()

	if err := (*svc.Service)(nil).CheckAccess(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("nil Service.CheckAccess = %v, want ErrDependencyUnavailable", err)
	}
	if err := (&svc.Service{}).CheckAccess(t.Context()); !errors.Is(err, svc.ErrDependencyUnavailable) {
		t.Fatalf("zero Service.CheckAccess = %v, want ErrDependencyUnavailable", err)
	}

	cfg, err := pgxpool.ParseConfig("postgres://payments_app@127.0.0.1:1/payments")
	if err != nil {
		t.Fatal(err)
	}
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		return errors.New("connection refused")
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	service, err := svc.New(pool)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("canceled_context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := service.CheckAccess(ctx)
		if !errors.Is(err, context.Canceled) || errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled (not ErrTarget)", err)
		}
	})

	t.Run("deadline_exceeded_context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		err := service.CheckAccess(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(expired) = %v, want context.DeadlineExceeded (not ErrTarget)", err)
		}
	})

	t.Run("live_context_maps_db_failure_to_err_target", func(t *testing.T) {
		t.Parallel()
		err := service.CheckAccess(t.Context())
		if !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("CheckAccess(live failed connect) = %v, want postgres.ErrTarget", err)
		}
	})
}
