package svc

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestMapPaymentErrorIdempotent(t *testing.T) {
	ctx := t.Context()
	first := mapPaymentError(ctx, &pgconn.PgError{Code: "57014"})
	if !errors.Is(first.Err, ErrDependencyTimeout) || first.Outcome != "timeout" || first.Cause != "57014" {
		t.Fatalf("initial 57014 mapping = %+v", first)
	}
	second := mapPaymentError(ctx, first.Err)
	if !errors.Is(second.Err, ErrDependencyTimeout) || second.Outcome != "timeout" {
		t.Fatalf("re-mapped ErrDependencyTimeout = %+v, want timeout/ErrDependencyTimeout", second)
	}
	unavail := mapPaymentError(ctx, ErrDependencyUnavailable)
	if !errors.Is(unavail.Err, ErrDependencyUnavailable) || unavail.Outcome != "unavailable" {
		t.Fatalf("re-mapped ErrDependencyUnavailable = %+v, want unavailable/ErrDependencyUnavailable", unavail)
	}
}
