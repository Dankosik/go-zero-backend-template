package svc

import (
	"errors"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMapPaymentErrorIdempotent(t *testing.T) {
	ctx := t.Context()
	first := mapPaymentError(ctx, &pgconn.PgError{Code: pgerrcode.QueryCanceled})
	if !errors.Is(first.Err, ErrDependencyTimeout) || first.Outcome != "timeout" || first.Cause != pgerrcode.QueryCanceled {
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

func TestNilServiceDependenciesFailClosed(t *testing.T) {
	t.Parallel()
	const id = "8e03978e-40d5-43e8-bc93-6894a57f9324"
	actor := Actor{TenantID: id, PrincipalID: id}
	req := StartRequest{
		ReservationID: id,
		OrderID:       id,
		AmountMinor:   100,
		Currency:      "USD",
		PaymentToken:  "tok_ok",
	}
	for _, s := range []*Service{nil, {}} {
		if err := s.CheckAccess(t.Context()); !errors.Is(err, ErrDependencyUnavailable) {
			t.Fatalf("CheckAccess(%v) = %v, want ErrDependencyUnavailable", s, err)
		}
		if _, _, err := s.StartPayment(t.Context(), actor, id, req); !errors.Is(err, ErrDependencyUnavailable) {
			t.Fatalf("StartPayment(%v) = %v, want ErrDependencyUnavailable", s, err)
		}
		if _, err := s.GetPayment(t.Context(), actor, id); !errors.Is(err, ErrDependencyUnavailable) {
			t.Fatalf("GetPayment(%v) = %v, want ErrDependencyUnavailable", s, err)
		}
	}
	noInserter := &Service{Pool: new(pgxpool.Pool)}
	if err := noInserter.CheckAccess(t.Context()); !errors.Is(err, ErrDependencyUnavailable) {
		t.Fatalf("CheckAccess(nil inserter) = %v, want ErrDependencyUnavailable", err)
	}
	if _, _, err := noInserter.StartPayment(t.Context(), actor, id, req); !errors.Is(err, ErrDependencyUnavailable) {
		t.Fatalf("StartPayment(nil inserter) = %v, want ErrDependencyUnavailable", err)
	}
}
