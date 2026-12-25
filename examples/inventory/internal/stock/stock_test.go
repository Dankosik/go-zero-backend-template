package stock_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

func allowAll(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
	return nil
}

func TestValidReasonRejectsTimeoutAndWrongOutcome(t *testing.T) {
	for _, tc := range []struct {
		outcome stock.Outcome
		reason  stock.Reason
		want    bool
	}{
		{stock.OutcomeConfirmed, stock.ReasonPaymentSettled, true},
		{stock.OutcomeConfirmed, stock.ReasonPaymentDeclined, false},
		{stock.OutcomeConfirmed, stock.Reason("timeout"), false},
		{stock.OutcomeReleased, stock.ReasonPaymentDeclined, true},
		{stock.OutcomeReleased, stock.ReasonPaymentCancelled, true},
		{stock.OutcomeReleased, stock.ReasonPaymentReversed, true},
		{stock.OutcomeReleased, stock.ReasonCancelledBeforePayment, true},
		{stock.OutcomeReleased, stock.ReasonOperatorRemedy, true},
		{stock.OutcomeReleased, stock.ReasonPaymentSettled, false},
		{stock.OutcomeReleased, stock.Reason("timeout"), false},
		{stock.OutcomeReleased, stock.Reason("expired"), false},
		{stock.OutcomeReleased, stock.Reason(""), false},
		{stock.Outcome("other"), stock.ReasonPaymentDeclined, false},
	} {
		if got := stock.ValidReason(tc.outcome, tc.reason); got != tc.want {
			t.Fatalf("ValidReason(%q, %q) = %v, want %v", tc.outcome, tc.reason, got, tc.want)
		}
	}
}

func TestStoreFailsClosedOnZeroValueAndInvalidInputs(t *testing.T) {
	ctx := t.Context()
	actor := stock.Actor{TenantID: uuid.NewV7(), PrincipalID: uuid.NewV7()}
	validReserve := stock.ReserveRequest{
		OrderID:  uuid.NewV7(),
		SKU:      "SKU-1",
		Quantity: 1,
		Key:      uuid.NewV7(),
	}
	validRelease := stock.DecisionRequest{
		ReservationID: uuid.NewV7(),
		OrderID:       validReserve.OrderID,
		Key:           uuid.NewV7(),
		Reason:        stock.ReasonPaymentDeclined,
		EvidenceRef:   "pay-1",
	}

	var zero stock.Store
	if _, _, err := zero.Reserve(ctx, actor, validReserve); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("zero Store.Reserve = %v, want ErrForbidden", err)
	}
	if _, err := zero.Release(ctx, actor, validRelease); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("zero Store.Release = %v, want ErrForbidden", err)
	}
	if _, err := zero.Get(ctx, actor, validRelease.ReservationID); !errors.Is(err, stock.ErrForbidden) {
		t.Fatalf("zero Store.Get = %v, want ErrForbidden", err)
	}
	if err := zero.CheckStartup(ctx); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("zero Store.CheckStartup = %v, want ErrTarget", err)
	}
	if zero.Ready(ctx) {
		t.Fatal("zero Store.Ready = true, want false")
	}

	s := stock.Store{Authorize: allowAll}
	for _, badActor := range []stock.Actor{
		{TenantID: actor.TenantID},
		{PrincipalID: actor.PrincipalID},
	} {
		if _, _, err := s.Reserve(ctx, badActor, validReserve); !errors.Is(err, stock.ErrForbidden) {
			t.Fatalf("Reserve(%+v) = %v, want ErrForbidden", badActor, err)
		}
		if _, err := s.Release(ctx, badActor, validRelease); !errors.Is(err, stock.ErrForbidden) {
			t.Fatalf("Release(%+v) = %v, want ErrForbidden", badActor, err)
		}
		if _, err := s.Get(ctx, badActor, validRelease.ReservationID); !errors.Is(err, stock.ErrForbidden) {
			t.Fatalf("Get(%+v) = %v, want ErrForbidden", badActor, err)
		}
	}

	for _, bad := range []stock.ReserveRequest{
		{SKU: "SKU-1", Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "", Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU\x001", Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: string([]byte{0xff}), Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: strings.Repeat("a", 129), Quantity: 1, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU-1", Quantity: 0, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU-1", Quantity: -3, Key: validReserve.Key},
		{OrderID: validReserve.OrderID, SKU: "SKU-1", Quantity: 1},
	} {
		if _, _, err := s.Reserve(ctx, actor, bad); !errors.Is(err, stock.ErrInvalidInput) {
			t.Fatalf("Reserve(%+v) = %v, want ErrInvalidInput", bad, err)
		}
	}

	for _, bad := range []stock.DecisionRequest{
		{OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.Reason("timeout"), EvidenceRef: "timer-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-1"},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: ""},
		{ReservationID: validRelease.ReservationID, OrderID: validRelease.OrderID, Key: validRelease.Key, Reason: stock.ReasonPaymentDeclined, EvidenceRef: strings.Repeat("e", 257)},
	} {
		if _, err := s.Release(ctx, actor, bad); !errors.Is(err, stock.ErrInvalidInput) {
			t.Fatalf("Release(%+v) = %v, want ErrInvalidInput", bad, err)
		}
	}

	if _, _, err := stock.ReserveTx(ctx, nil, actor, validReserve, allowAll); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("ReserveTx with nil tx = %v, want ErrTarget", err)
	}
	if _, _, err := stock.ReleaseTx(ctx, nil, actor, validRelease, allowAll); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("ReleaseTx with nil tx = %v, want ErrTarget", err)
	}
	if _, _, err := s.Reserve(ctx, actor, validReserve); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Reserve with nil DB = %v, want ErrTarget", err)
	}
	if _, err := s.Release(ctx, actor, validRelease); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Release with nil DB = %v, want ErrTarget", err)
	}
	if _, err := s.Get(ctx, actor, uuid.Nil()); !errors.Is(err, stock.ErrInvalidInput) {
		t.Fatalf("Get with nil ID = %v, want ErrInvalidInput", err)
	}
	if _, err := s.Get(ctx, actor, validRelease.ReservationID); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("Get with nil DB = %v, want ErrTarget", err)
	}
}

type stubRow struct {
	scan func(...any) error
}

func (r stubRow) Scan(dest ...any) error {
	return r.scan(dest...)
}

type stubSavepoint struct {
	pgx.Tx
	queryRow func(context.Context, string, ...any) pgx.Row
	exec     func(context.Context, string, ...any) (pgconn.CommandTag, error)
	rollback func(context.Context) error
	commit   func(context.Context) error
}

func (s *stubSavepoint) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return s.queryRow(ctx, sql, args...)
}

func (s *stubSavepoint) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return s.exec(ctx, sql, args...)
}

func (s *stubSavepoint) Rollback(ctx context.Context) error {
	return s.rollback(ctx)
}

func (s *stubSavepoint) Commit(ctx context.Context) error {
	return s.commit(ctx)
}

type stubParentTx struct {
	pgx.Tx
	sp *stubSavepoint
}

func (t *stubParentTx) Begin(context.Context) (pgx.Tx, error) {
	return t.sp, nil
}

func TestReserveTxSavepointRollbackAndExecUnavailable(t *testing.T) {
	actor := stock.Actor{TenantID: uuid.NewV7(), PrincipalID: uuid.NewV7()}
	req := stock.ReserveRequest{
		OrderID:  uuid.NewV7(),
		SKU:      "SKU-1",
		Quantity: 1,
		Key:      uuid.NewV7(),
	}
	rbBoom := errors.New("savepoint rollback canceled")
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name      string
		insertErr error
		execTag   pgconn.CommandTag
	}{
		{
			name:      "conflict_rollback_failure_triggers_deferred_cleanup",
			insertErr: pgx.ErrNoRows,
		},
		{
			name:      "fk_violation_rollback_failure_triggers_deferred_cleanup",
			insertErr: &pgconn.PgError{Code: pgerrcode.ForeignKeyViolation},
		},
		{
			name:    "zero_rows_update_rollback_failure_triggers_deferred_cleanup",
			execTag: pgconn.NewCommandTag("UPDATE 0"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			var rollbacks []bool
			sp := &stubSavepoint{
				queryRow: func(_ context.Context, _ string, _ ...any) pgx.Row {
					return stubRow{scan: func(dest ...any) error {
						if tc.insertErr != nil {
							return tc.insertErr
						}
						ts, ok := dest[0].(*time.Time)
						if !ok {
							return errors.New("unexpected scan target")
						}
						*ts = now
						return nil
					}}
				},
				exec: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
					return tc.execTag, nil
				},
				rollback: func(rbCtx context.Context) error {
					canceled := rbCtx.Err() != nil
					rollbacks = append(rollbacks, canceled)
					if canceled {
						return rbBoom
					}
					return nil
				},
				commit: func(context.Context) error {
					return nil
				},
			}
			_, changed, err := stock.ReserveTx(ctx, &stubParentTx{sp: sp}, actor, req, allowAll)
			if !errors.Is(err, rbBoom) || changed {
				t.Fatalf("ReserveTx = (changed=%v, err=%v), want (false, %v)", changed, err, rbBoom)
			}
			if len(rollbacks) != 2 || !rollbacks[0] || rollbacks[1] {
				t.Fatalf("rollback sequence (ctx canceled?) = %v, want [true false]", rollbacks)
			}
		})
	}

	t.Run("zero_rows_update_returns_unavailable_with_single_rollback", func(t *testing.T) {
		var rollbacks int
		sp := &stubSavepoint{
			queryRow: func(_ context.Context, _ string, _ ...any) pgx.Row {
				return stubRow{scan: func(dest ...any) error {
					ts, ok := dest[0].(*time.Time)
					if !ok {
						return errors.New("unexpected scan target")
					}
					*ts = now
					return nil
				}}
			},
			exec: func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag("UPDATE 0"), nil
			},
			rollback: func(context.Context) error {
				rollbacks++
				return nil
			},
			commit: func(context.Context) error {
				return nil
			},
		}
		_, changed, err := stock.ReserveTx(t.Context(), &stubParentTx{sp: sp}, actor, req, allowAll)
		if !errors.Is(err, stock.ErrUnavailable) || changed {
			t.Fatalf("ReserveTx = (changed=%v, err=%v), want (false, ErrUnavailable)", changed, err)
		}
		if rollbacks != 1 {
			t.Fatalf("rollbacks = %d, want 1", rollbacks)
		}
	})
}
