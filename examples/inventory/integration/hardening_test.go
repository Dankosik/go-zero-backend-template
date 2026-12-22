//go:build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/inventory/internal/handler"
	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
)

type beforeTargetRead struct {
	once sync.Once
	win  func()
}

func (b *beforeTargetRead) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, "LEFT JOIN app.stock_reservation_decision") {
		b.once.Do(b.win)
	}
	return ctx
}

func (*beforeTargetRead) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestDecisionCommittedBetweenReads(t *testing.T) {
	w := newWarehouse(t)
	ctx := t.Context()
	actor := stock.Actor{TenantID: uuid.Must(uuid.NewV7()), PrincipalID: uuid.Must(uuid.NewV7())}
	writer := stock.Store{DB: w.app, Authorize: allowAuthorizer}
	for _, tc := range []struct {
		name                          string
		direct, confirm, deny, revoke bool
	}{
		{name: "store_release"},
		{name: "store_confirm_denied", confirm: true, deny: true},
		{name: "tx_confirm", direct: true, confirm: true},
		{name: "tx_release_denied", direct: true, deny: true},
		{name: "store_release_revoked", revoke: true},
		{name: "tx_confirm_revoked", direct: true, confirm: true, revoke: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w.seed(t, actor.TenantID, tc.name, 1)
			hold, _, err := writer.Reserve(ctx, actor, stock.ReserveRequest{
				OrderID: uuid.Must(uuid.NewV7()), SKU: tc.name, Quantity: 1, Key: uuid.Must(uuid.NewV7()),
			})
			if err != nil {
				t.Fatal(err)
			}
			decide, decideTx := writer.Release, stock.ReleaseTx
			reason, available := stock.ReasonPaymentDeclined, int64(1)
			if tc.confirm {
				decide, decideTx = writer.Confirm, stock.ConfirmTx
				reason, available = stock.ReasonPaymentSettled, 0
			}
			req := stock.DecisionRequest{ReservationID: hold.ID, OrderID: hold.OrderID, Key: uuid.Must(uuid.NewV7()), Reason: reason, EvidenceRef: "payment-1"}
			var winner stock.Decision
			var winErr error
			cfg := w.app.Config()
			cfg.ConnConfig.Tracer = &beforeTargetRead{win: func() {
				winner, winErr = decide(ctx, actor, req)
			}}
			reader, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			if err := reader.Ping(ctx); err != nil {
				t.Fatal(err)
			}
			authorize := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, r stock.Reservation) error {
				if tc.revoke && winner.ReservationID != uuid.Nil && r.ID == uuid.Nil {
					return stock.ErrForbidden
				}
				if tc.deny && r.DecidedAt != nil {
					return stock.ErrForbidden
				}
				return nil
			}
			var got stock.Decision
			if tc.direct {
				tx, beginErr := reader.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
				if beginErr != nil {
					t.Fatal(beginErr)
				}
				defer func() { _ = postgres.Rollback(ctx, tx) }()
				var changed bool
				got, changed, err = decideTx(ctx, tx, actor, req, authorize)
				if changed {
					t.Fatal("duplicate command changed the reservation")
				}
				if err == nil {
					if commitErr := postgres.Commit(ctx, tx); commitErr != nil {
						t.Fatal(commitErr)
					}
				}
			} else {
				store := stock.Store{DB: reader, Authorize: authorize}
				if tc.confirm {
					got, err = store.Confirm(ctx, actor, req)
				} else {
					got, err = store.Release(ctx, actor, req)
				}
			}
			if winErr != nil || winner.ReservationID != hold.ID || winner.Replayed {
				t.Fatalf("concurrent decision did not commit: %+v, %v", winner, winErr)
			}
			w.assertConservation(t, actor.TenantID, tc.name, 1, available)
			if tc.deny || tc.revoke {
				if !errors.Is(err, stock.ErrForbidden) || got != (stock.Decision{}) {
					t.Fatalf("denied replay returned %+v, %v", got, err)
				}
				return
			}
			winner.Replayed = true
			if err != nil || got != winner {
				t.Fatalf("replay returned %+v, %v, want %+v", got, err, winner)
			}
		})
	}
}

func TestReserveTxCallerManagedTxOnUnavailable(t *testing.T) {
	w := newWarehouse(t)
	ctx := t.Context()
	tenant := uuid.Must(uuid.NewV7())
	actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}
	w.seed(t, tenant, "SKU-KEEP", 1)
	w.seed(t, tenant, "SKU-ZERO", 0)

	tx, err := w.rrApp.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()

	keepReq := stock.ReserveRequest{OrderID: uuid.Must(uuid.NewV7()), SKU: "SKU-KEEP", Quantity: 1, Key: uuid.Must(uuid.NewV7())}
	kept, changed, err := stock.ReserveTx(ctx, tx, actor, keepReq, allowAuthorizer)
	if err != nil || !changed {
		t.Fatalf("keep ReserveTx failed: changed=%v err=%v", changed, err)
	}

	zeroReq := stock.ReserveRequest{OrderID: uuid.Must(uuid.NewV7()), SKU: "SKU-ZERO", Quantity: 1, Key: uuid.Must(uuid.NewV7())}
	if _, ch, err := stock.ReserveTx(ctx, tx, actor, zeroReq, allowAuthorizer); !errors.Is(err, stock.ErrUnavailable) || ch {
		t.Fatalf("zero ReserveTx = (changed=%v, err=%v), want (false, ErrUnavailable)", ch, err)
	}

	missingReq := stock.ReserveRequest{OrderID: uuid.Must(uuid.NewV7()), SKU: "SKU-MISSING", Quantity: 1, Key: uuid.Must(uuid.NewV7())}
	if _, ch, err := stock.ReserveTx(ctx, tx, actor, missingReq, allowAuthorizer); !errors.Is(err, stock.ErrUnavailable) || ch {
		t.Fatalf("missing ReserveTx = (changed=%v, err=%v), want (false, ErrUnavailable)", ch, err)
	}

	if err := postgres.Commit(ctx, tx); err != nil {
		t.Fatalf("caller tx commit failed after handled ErrUnavailable: %v", err)
	}

	w.assertConservation(t, tenant, "SKU-KEEP", 1, 0)
	w.assertConservation(t, tenant, "SKU-ZERO", 0, 0)

	var count int
	if err := w.admin.QueryRow(ctx, `SELECT count(*) FROM app.stock_reservation
		WHERE tenant_id = $1 AND reservation_id <> $2`, tenant, kept.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("ghost reservations committed: count=%d err=%v", count, err)
	}

	if _, err := w.admin.Exec(ctx, "UPDATE app.stock_item SET available = 1 WHERE tenant_id = $1 AND sku = 'SKU-ZERO'", tenant); err != nil {
		t.Fatal(err)
	}
	store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
	created, outcome, err := store.Reserve(ctx, actor, zeroReq)
	if err != nil || outcome != idempotency.OutcomeCreated || created.ID == uuid.Nil {
		t.Fatalf("retrying previously unavailable key after restock: res=%+v outcome=%q err=%v", created, outcome, err)
	}
	w.assertConservation(t, tenant, "SKU-ZERO", 1, 0)
}

func TestInventoryConcurrentSameKeyAndDoubleRelease(t *testing.T) {
	w := newWarehouse(t)
	ctx := t.Context()
	tenant := uuid.Must(uuid.NewV7())
	actor1 := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}
	actor2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}

	for _, tc := range []struct {
		name       string
		sku        string
		outcome    stock.Outcome
		sameKey    bool
		denyClosed bool
	}{
		{"concurrent_release_same_key_allow", "DBL-REL-SAME", stock.OutcomeReleased, true, false},
		{"concurrent_release_same_key_deny_closed", "DBL-REL-SAME-DENY", stock.OutcomeReleased, true, true},
		{"concurrent_release_distinct_keys_allow", "DBL-REL-DIFF", stock.OutcomeReleased, false, false},
		{"concurrent_release_distinct_keys_deny_closed", "DBL-REL-DIFF-DENY", stock.OutcomeReleased, false, true},
		{"concurrent_confirm_same_key_allow", "DBL-CFM-SAME", stock.OutcomeConfirmed, true, false},
		{"concurrent_confirm_same_key_deny_closed", "DBL-CFM-SAME-DENY", stock.OutcomeConfirmed, true, true},
		{"concurrent_confirm_distinct_keys_allow", "DBL-CFM-DIFF", stock.OutcomeConfirmed, false, false},
		{"concurrent_confirm_distinct_keys_deny_closed", "DBL-CFM-DIFF-DENY", stock.OutcomeConfirmed, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w.seed(t, tenant, tc.sku, 1)
			reason := stock.ReasonPaymentDeclined
			wantAvailable := int64(1)
			wantState := stock.StateReleased
			wantConflict := stock.ErrAlreadyReleased
			if tc.outcome == stock.OutcomeConfirmed {
				reason = stock.ReasonPaymentSettled
				wantAvailable = 0
				wantState = stock.StateConfirmed
				wantConflict = stock.ErrAlreadyConfirmed
			}

			var (
				mu             sync.Mutex
				observedClosed []stock.Reservation
			)
			policy := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
				if target.ID != uuid.Nil && target.State != stock.StateReserved {
					mu.Lock()
					observedClosed = append(observedClosed, target)
					mu.Unlock()
					if tc.denyClosed {
						return stock.ErrForbidden
					}
				}
				return nil
			}
			store := stock.Store{DB: w.rrApp, Authorize: policy}
			orderID := uuid.Must(uuid.NewV7())
			h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: tc.sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
			if err != nil {
				t.Fatal(err)
			}

			holder, err := w.rrApp.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Release()
			tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = postgres.Rollback(ctx, tx) }()

			winnerKey := uuid.Must(uuid.NewV7())
			holderReq := stock.DecisionRequest{
				ReservationID: h1.ID, OrderID: orderID, Key: winnerKey,
				Reason: reason, EvidenceRef: "pay-dbl",
			}
			var changed bool
			if tc.outcome == stock.OutcomeConfirmed {
				_, changed, err = stock.ConfirmTx(ctx, tx, actor1, holderReq, allowAuthorizer)
			} else {
				_, changed, err = stock.ReleaseTx(ctx, tx, actor1, holderReq, allowAuthorizer)
			}
			if err != nil || !changed {
				t.Fatalf("holder decision tx failed: changed=%v err=%v", changed, err)
			}

			contenderActor := actor2
			contenderKey := uuid.Must(uuid.NewV7())
			if tc.sameKey {
				contenderActor = actor1
				contenderKey = winnerKey
			}
			contenderReq := stock.DecisionRequest{
				ReservationID: h1.ID, OrderID: orderID, Key: contenderKey,
				Reason: reason, EvidenceRef: "pay-dbl",
			}
			invoke := func() (stock.Decision, error) {
				if tc.outcome == stock.OutcomeConfirmed {
					return store.Confirm(ctx, contenderActor, contenderReq)
				}
				return store.Release(ctx, contenderActor, contenderReq)
			}

			done := make(chan struct{})
			var (
				raceDec stock.Decision
				raceErr error
			)
			go func() {
				defer close(done)
				raceDec, raceErr = invoke()
			}()
			waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
			if err := postgres.Commit(ctx, tx); err != nil {
				t.Fatal(err)
			}
			<-done

			mu.Lock()
			raceSeen := append([]stock.Reservation(nil), observedClosed...)
			observedClosed = nil
			mu.Unlock()

			seqDec, seqErr := invoke()

			mu.Lock()
			seqSeen := append([]stock.Reservation(nil), observedClosed...)
			mu.Unlock()

			if len(raceSeen) == 0 {
				t.Fatalf("concurrent contender never passed closed state to Authorizer (raceErr=%v seqErr=%v)", raceErr, seqErr)
			}
			if len(seqSeen) == 0 {
				t.Fatalf("sequential call never passed closed state to Authorizer (seqErr=%v)", seqErr)
			}
			for _, seen := range append(raceSeen, seqSeen...) {
				if seen.State != wantState || seen.Reason != reason || seen.EvidenceRef != "pay-dbl" || seen.DecidedAt == nil {
					t.Fatalf("Authorizer received incomplete closed state: %+v", seen)
				}
			}

			switch {
			case tc.sameKey && !tc.denyClosed:
				if raceErr != nil || !raceDec.Replayed || raceDec.Outcome != tc.outcome {
					t.Fatalf("concurrent same-key = (dec=%+v, err=%v), want replayed %q", raceDec, raceErr, tc.outcome)
				}
				if seqErr != nil || !seqDec.Replayed || seqDec.Outcome != tc.outcome || !seqDec.DecidedAt.Equal(raceDec.DecidedAt) {
					t.Fatalf("sequential same-key = (dec=%+v, err=%v), want match with race=%+v", seqDec, seqErr, raceDec)
				}
			case tc.sameKey && tc.denyClosed:
				if !errors.Is(raceErr, stock.ErrForbidden) || !errors.Is(seqErr, stock.ErrForbidden) {
					t.Fatalf("same-key deny-closed: raceErr=%v seqErr=%v, want both ErrForbidden", raceErr, seqErr)
				}
			case !tc.sameKey && !tc.denyClosed:
				if !errors.Is(raceErr, wantConflict) || !errors.Is(seqErr, wantConflict) {
					t.Fatalf("distinct-key allow: raceErr=%v seqErr=%v, want both %v", raceErr, seqErr, wantConflict)
				}
			default:
				if !errors.Is(raceErr, stock.ErrNotFound) || !errors.Is(seqErr, stock.ErrNotFound) {
					t.Fatalf("distinct-key deny-closed: raceErr=%v seqErr=%v, want both ErrNotFound", raceErr, seqErr)
				}
			}
			w.assertConservation(t, tenant, tc.sku, 1, wantAvailable)
		})
	}

	t.Run("concurrent_action_revoked_while_blocked_returns_forbidden", func(t *testing.T) {
		sku := "RACE-ACT-REVOKE"
		w.seed(t, tenant, sku, 1)
		var (
			mu          sync.Mutex
			revokeActor bool
		)
		policy := func(_ context.Context, _ idempotency.RowQuerier, actor stock.Actor, _ stock.Action, target stock.Reservation) error {
			mu.Lock()
			defer mu.Unlock()
			if revokeActor && actor.PrincipalID == actor2.PrincipalID && target.ID == uuid.Nil {
				return stock.ErrForbidden
			}
			return nil
		}
		store := stock.Store{DB: w.rrApp, Authorize: policy}
		orderID := uuid.Must(uuid.NewV7())
		h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
		if err != nil {
			t.Fatal(err)
		}

		holder, err := w.rrApp.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Release()
		tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		if _, changed, err := stock.ReleaseTx(ctx, tx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-act-rev",
		}, allowAuthorizer); err != nil || !changed {
			t.Fatalf("holder ReleaseTx failed: changed=%v err=%v", changed, err)
		}

		done := make(chan struct{})
		var raceErr error
		go func() {
			defer close(done)
			_, raceErr = store.Release(ctx, actor2, stock.DecisionRequest{
				ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
				Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-act-rev",
			})
		}()
		waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
		mu.Lock()
		revokeActor = true
		mu.Unlock()
		if err := postgres.Commit(ctx, tx); err != nil {
			t.Fatal(err)
		}
		<-done

		_, seqErr := store.Release(ctx, actor2, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-act-rev",
		})
		if !errors.Is(raceErr, stock.ErrForbidden) || !errors.Is(seqErr, stock.ErrForbidden) {
			t.Fatalf("action revoked mid-race: raceErr=%v seqErr=%v, want both ErrForbidden", raceErr, seqErr)
		}
		w.assertConservation(t, tenant, sku, 1, 1)
	})

	t.Run("concurrent_confirm_vs_release_deny_closed", func(t *testing.T) {
		sku := "RACE-X-DENY"
		w.seed(t, tenant, sku, 1)
		var (
			mu             sync.Mutex
			observedClosed []stock.Reservation
		)
		denyClosed := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
			if target.ID != uuid.Nil && target.State != stock.StateReserved {
				mu.Lock()
				observedClosed = append(observedClosed, target)
				mu.Unlock()
				return stock.ErrForbidden
			}
			return nil
		}
		store := stock.Store{DB: w.rrApp, Authorize: denyClosed}
		orderID := uuid.Must(uuid.NewV7())
		h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
		if err != nil {
			t.Fatal(err)
		}

		holder, err := w.rrApp.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Release()
		tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		if _, changed, err := stock.ConfirmTx(ctx, tx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-xdeny",
		}, allowAuthorizer); err != nil || !changed {
			t.Fatalf("holder ConfirmTx failed: changed=%v err=%v", changed, err)
		}

		relReq := stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-xdeny",
		}
		done := make(chan struct{})
		var raceErr error
		go func() {
			defer close(done)
			_, raceErr = store.Release(ctx, actor2, relReq)
		}()
		waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
		if err := postgres.Commit(ctx, tx); err != nil {
			t.Fatal(err)
		}
		<-done

		_, seqErr := store.Release(ctx, actor2, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-xdeny",
		})
		if !errors.Is(raceErr, stock.ErrNotFound) || !errors.Is(seqErr, stock.ErrNotFound) {
			t.Fatalf("cross-outcome deny-closed: raceErr=%v seqErr=%v, want both ErrNotFound", raceErr, seqErr)
		}
		mu.Lock()
		seenCount := len(observedClosed)
		mu.Unlock()
		if seenCount < 2 {
			t.Fatalf("expected closed reservation check on both race and sequential release, saw %d", seenCount)
		}
		w.assertConservation(t, tenant, sku, 1, 0)
	})

	t.Run("concurrent_release_rollback_lets_second_key_win", func(t *testing.T) {
		sku := "REL-RB-K2"
		w.seed(t, tenant, sku, 1)
		store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
		orderID := uuid.Must(uuid.NewV7())
		h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
		if err != nil {
			t.Fatal(err)
		}

		holder, err := w.rrApp.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Release()
		tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		if _, changed, err := stock.ReleaseTx(ctx, tx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-rb-1",
		}, allowAuthorizer); err != nil || !changed {
			t.Fatalf("holder ReleaseTx failed: changed=%v err=%v", changed, err)
		}

		done := make(chan struct{})
		var (
			dec2 stock.Decision
			err2 error
		)
		go func() {
			defer close(done)
			dec2, err2 = store.Release(ctx, actor2, stock.DecisionRequest{
				ReservationID: h1.ID, OrderID: orderID, Key: uuid.Must(uuid.NewV7()),
				Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-rb-2",
			})
		}()
		waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		<-done
		if err2 != nil || dec2.Replayed || dec2.Outcome != stock.OutcomeReleased || dec2.EvidenceRef != "pay-rb-2" {
			t.Fatalf("second key after rollback = (dec=%+v, err=%v), want fresh release", dec2, err2)
		}
		w.assertConservation(t, tenant, sku, 1, 1)
	})

	t.Run("confirm_k1_then_k2_on_h1_then_k2_on_h2", func(t *testing.T) {
		sku := "CFM-K1-K2"
		w.seed(t, tenant, sku, 2)
		store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
		order1, order2 := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
		h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order1, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
		if err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 2, 1)
		h2, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order2, SKU: sku, Quantity: 1, Key: uuid.Must(uuid.NewV7())})
		if err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 2, 0)

		k1 := uuid.Must(uuid.NewV7())
		k2 := uuid.Must(uuid.NewV7())
		dec1, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: order1, Key: k1,
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-c1",
		})
		if err != nil || dec1.Replayed || dec1.Outcome != stock.OutcomeConfirmed {
			t.Fatalf("Confirm(H1, K1) = (dec=%+v, err=%v)", dec1, err)
		}
		if _, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: order1, Key: k2,
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-c1",
		}); !errors.Is(err, stock.ErrAlreadyConfirmed) {
			t.Fatalf("Confirm(H1, K2) = %v, want ErrAlreadyConfirmed", err)
		}
		loadedH1, err := store.Get(ctx, actor1, h1.ID)
		if err != nil || loadedH1.State != stock.StateConfirmed || loadedH1.EvidenceRef != "pay-c1" || loadedH1.DecidedAt == nil {
			t.Fatalf("Get(H1) = (res=%+v, err=%v), want confirmed pay-c1", loadedH1, err)
		}
		loadedH2, err := store.Get(ctx, actor1, h2.ID)
		if err != nil || loadedH2.State != stock.StateReserved {
			t.Fatalf("Get(H2) before K2 = (res=%+v, err=%v), want reserved", loadedH2, err)
		}
		dec2, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
			ReservationID: h2.ID, OrderID: order2, Key: k2,
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-c2",
		})
		if err != nil || dec2.Replayed || dec2.ReservationID != h2.ID || dec2.Outcome != stock.OutcomeConfirmed {
			t.Fatalf("Confirm(H2, K2) = (dec=%+v, err=%v), want fresh confirm on H2", dec2, err)
		}
		replayH2, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
			ReservationID: h2.ID, OrderID: order2, Key: k2,
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-c2",
		})
		if err != nil || !replayH2.Replayed || replayH2.ReservationID != h2.ID {
			t.Fatalf("Confirm(H2, K2) replay = (dec=%+v, err=%v)", replayH2, err)
		}
		if _, err := store.Confirm(ctx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: order1, Key: k2,
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "pay-c1",
		}); !errors.Is(err, idempotency.ErrMismatch) {
			t.Fatalf("Confirm(H1, K2) after K2 bound to H2 = %v, want ErrMismatch", err)
		}
		w.assertConservation(t, tenant, sku, 2, 0)
	})

	t.Run("concurrent_same_key_release_cross_reservation_mismatch", func(t *testing.T) {
		w.seed(t, tenant, "XKEY-1", 1)
		w.seed(t, tenant, "XKEY-2", 1)
		store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
		order1, order2 := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
		h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order1, SKU: "XKEY-1", Quantity: 1, Key: uuid.Must(uuid.NewV7())})
		if err != nil {
			t.Fatal(err)
		}
		h2, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order2, SKU: "XKEY-2", Quantity: 1, Key: uuid.Must(uuid.NewV7())})
		if err != nil {
			t.Fatal(err)
		}

		holder, err := w.rrApp.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Release()
		tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()

		sharedKey := uuid.Must(uuid.NewV7())
		if _, changed, err := stock.ReleaseTx(ctx, tx, actor1, stock.DecisionRequest{
			ReservationID: h1.ID, OrderID: order1, Key: sharedKey,
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-x1",
		}, allowAuthorizer); err != nil || !changed {
			t.Fatalf("holder ReleaseTx failed: changed=%v err=%v", changed, err)
		}

		done := make(chan struct{})
		var err2 error
		go func() {
			defer close(done)
			_, err2 = store.Release(ctx, actor1, stock.DecisionRequest{
				ReservationID: h2.ID, OrderID: order2, Key: sharedKey,
				Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-x2",
			})
		}()
		waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
		if err := postgres.Commit(ctx, tx); err != nil {
			t.Fatal(err)
		}
		<-done
		if !errors.Is(err2, idempotency.ErrMismatch) {
			t.Fatalf("concurrent cross-reservation key reuse = %v, want ErrMismatch", err2)
		}
		w.assertConservation(t, tenant, "XKEY-1", 1, 1)
		w.assertConservation(t, tenant, "XKEY-2", 1, 0)
	})

	for _, tc := range []struct {
		name     string
		sku      string
		avail    int64
		req2Qty  int64
		rollback bool
		revoke   bool
		wantOut  idempotency.Outcome
		wantErr  error
	}{
		{"reserve_same_key_match", "RKEY-MATCH", 1, 1, false, false, idempotency.OutcomeReplayedRace, nil},
		{"reserve_same_key_rollback", "RKEY-ROLLBACK", 1, 1, true, false, idempotency.OutcomeCreated, nil},
		{"reserve_same_key_mismatch", "RKEY-MISMATCH", 2, 2, false, false, "", idempotency.ErrMismatch},
		{"reserve_same_key_revoked", "RKEY-REVOKED", 2, 2, false, true, "", stock.ErrForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w.seed(t, tenant, tc.sku, tc.avail)
			var mu sync.Mutex
			denySaved := false
			auth := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
				mu.Lock()
				defer mu.Unlock()
				if denySaved && target.ID != uuid.Nil {
					return stock.ErrForbidden
				}
				return nil
			}
			store := stock.Store{DB: w.rrApp, Authorize: auth}

			holder, err := w.rrApp.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Release()
			tx, err := holder.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = postgres.Rollback(ctx, tx) }()

			orderID := uuid.Must(uuid.NewV7())
			sharedKey := uuid.Must(uuid.NewV7())
			req1 := stock.ReserveRequest{OrderID: orderID, SKU: tc.sku, Quantity: 1, Key: sharedKey}
			h1, changed, err := stock.ReserveTx(ctx, tx, actor1, req1, allowAuthorizer)
			if err != nil || !changed {
				t.Fatalf("holder ReserveTx failed: changed=%v err=%v", changed, err)
			}

			if tc.revoke {
				mu.Lock()
				denySaved = true
				mu.Unlock()
			}
			req2 := stock.ReserveRequest{OrderID: orderID, SKU: tc.sku, Quantity: tc.req2Qty, Key: sharedKey}
			done := make(chan struct{})
			var (
				res2     stock.Reservation
				outcome2 idempotency.Outcome
				err2     error
			)
			go func() {
				defer close(done)
				res2, outcome2, err2 = store.Reserve(ctx, actor1, req2)
			}()
			waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
			if tc.rollback {
				if err := tx.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := postgres.Commit(ctx, tx); err != nil {
					t.Fatal(err)
				}
			}
			<-done

			if tc.wantErr != nil {
				if !errors.Is(err2, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err2, tc.wantErr)
				}
			} else {
				if err2 != nil || outcome2 != tc.wantOut {
					t.Fatalf("got (res=%+v, outcome=%q, err=%v), want outcome=%q", res2, outcome2, err2, tc.wantOut)
				}
				if !tc.rollback && res2.ID != h1.ID {
					t.Fatalf("replayed race ID = %s, want %s", res2.ID, h1.ID)
				}
			}
			w.assertConservation(t, tenant, tc.sku, tc.avail, tc.avail-1)
		})
	}
}

func TestInventoryAuthorizationAndExistenceConcealment(t *testing.T) {
	w := newWarehouse(t)
	ctx := t.Context()
	tenant := uuid.Must(uuid.NewV7())
	owner := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}
	peerInTenant := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}
	unprivileged := stock.Actor{TenantID: tenant, PrincipalID: uuid.Must(uuid.NewV7())}

	sku := "AUTH-1"
	w.seed(t, tenant, sku, 1)

	var (
		mu             sync.Mutex
		ownersByRes    = make(map[uuid.UUID]uuid.UUID)
		observedStates []stock.Reservation
		revokeOwnerRes = make(map[uuid.UUID]bool)
	)
	auth := func(_ context.Context, _ idempotency.RowQuerier, actor stock.Actor, _ stock.Action, target stock.Reservation) error {
		if actor.PrincipalID == unprivileged.PrincipalID {
			return stock.ErrForbidden
		}
		if target.ID == uuid.Nil {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		observedStates = append(observedStates, target)
		if revokeOwnerRes[target.ID] {
			return stock.ErrForbidden
		}
		if resOwner, ok := ownersByRes[target.ID]; ok && resOwner != actor.PrincipalID {
			return stock.ErrForbidden
		}
		return nil
	}

	store := stock.Store{DB: w.rrApp, Authorize: auth}
	server, err := rest.NewServer(rest.RestConf{})
	if err != nil {
		t.Fatal(err)
	}
	actors := map[string]stock.Actor{"owner": owner, "peer": peerInTenant, "unpriv": unprivileged}
	handler.Register(server, store, 4096, func(r *http.Request) (stock.Actor, bool) {
		a, ok := actors[r.Header.Get("X-Test-Actor")]
		return a, ok
	})
	router, err := rest.NewServerless(server)
	if err != nil {
		t.Fatal(err)
	}

	call := func(method, path, who, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("X-Test-Actor", who)
		if key != "" {
			req.Header.Set("Idempotency-Key", `"`+key+`"`)
		}
		rec := httptest.NewRecorder()
		router.Serve(rec, req)
		return rec
	}

	orderID := uuid.Must(uuid.NewV7())
	resKey := uuid.Must(uuid.NewV7())
	resW := call(http.MethodPost, "/v1/reservations", "owner", resKey.String(),
		`{"orderId":"`+orderID.String()+`","sku":"`+sku+`","quantity":1}`)
	if resW.Code != http.StatusCreated {
		t.Fatalf("owner reserve = %d body=%s", resW.Code, resW.Body.String())
	}
	var h1 stock.Reservation
	if err := json.Unmarshal(resW.Body.Bytes(), &h1); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	ownersByRes[h1.ID] = owner.PrincipalID
	mu.Unlock()

	missingID := uuid.Must(uuid.NewV7())
	for _, targetID := range []uuid.UUID{h1.ID, missingID} {
		for _, tc := range []struct {
			method, path, body string
		}{
			{http.MethodGet, "/v1/reservations/" + targetID.String(), ""},
			{
				http.MethodPost, "/v1/reservations/" + targetID.String() + "/confirm",
				`{"orderId":"` + uuid.Must(uuid.NewV7()).String() + `","reason":"payment_settled","evidenceRef":"probe"}`,
			},
			{
				http.MethodPost, "/v1/reservations/" + targetID.String() + "/release",
				`{"orderId":"` + uuid.Must(uuid.NewV7()).String() + `","reason":"payment_declined","evidenceRef":"probe"}`,
			},
		} {
			key := ""
			if tc.method == http.MethodPost {
				key = uuid.Must(uuid.NewV7()).String()
			}
			peerW := call(tc.method, tc.path, "peer", key, tc.body)
			if peerW.Code != http.StatusNotFound {
				t.Fatalf("peer %s %s = %d, want 404 (existence oracle!)", tc.method, tc.path, peerW.Code)
			}
			unprivKey := ""
			if tc.method == http.MethodPost {
				unprivKey = uuid.Must(uuid.NewV7()).String()
			}
			unprivW := call(tc.method, tc.path, "unpriv", unprivKey, tc.body)
			if unprivW.Code != http.StatusForbidden {
				t.Fatalf("unprivileged %s %s = %d, want 403", tc.method, tc.path, unprivW.Code)
			}
		}
	}

	wrongOrder := uuid.Must(uuid.NewV7())
	for _, action := range []struct {
		path, reason string
	}{
		{"/v1/reservations/" + h1.ID.String() + "/confirm", "payment_settled"},
		{"/v1/reservations/" + h1.ID.String() + "/release", "payment_declined"},
	} {
		wWrong := call(http.MethodPost, action.path, "owner", uuid.Must(uuid.NewV7()).String(),
			`{"orderId":"`+wrongOrder.String()+`","reason":"`+action.reason+`","evidenceRef":"wrong-order"}`)
		if wWrong.Code != http.StatusNotFound {
			t.Fatalf("wrong orderId on %s = %d, want 404", action.path, wWrong.Code)
		}
	}

	confirmKey := uuid.Must(uuid.NewV7())
	confirmW := call(http.MethodPost, "/v1/reservations/"+h1.ID.String()+"/confirm", "owner", confirmKey.String(),
		`{"orderId":"`+orderID.String()+`","reason":"payment_settled","evidenceRef":"pay-true"}`)
	if confirmW.Code != http.StatusOK {
		t.Fatalf("confirm = %d body=%s", confirmW.Code, confirmW.Body.String())
	}

	mu.Lock()
	observedStates = nil
	mu.Unlock()

	lateW := call(http.MethodPost, "/v1/reservations/"+h1.ID.String()+"/release", "owner", uuid.Must(uuid.NewV7()).String(),
		`{"orderId":"`+orderID.String()+`","reason":"payment_declined","evidenceRef":"pay-true"}`)
	if lateW.Code != http.StatusConflict {
		t.Fatalf("late release = %d, want 409", lateW.Code)
	}
	replayConfirmW := call(http.MethodPost, "/v1/reservations/"+h1.ID.String()+"/confirm", "owner", confirmKey.String(),
		`{"orderId":"`+orderID.String()+`","reason":"payment_settled","evidenceRef":"pay-true"}`)
	if replayConfirmW.Code != http.StatusOK {
		t.Fatalf("confirm key replay = %d, want 200", replayConfirmW.Code)
	}

	mu.Lock()
	seen := append([]stock.Reservation(nil), observedStates...)
	mu.Unlock()
	if len(seen) < 2 {
		t.Fatalf("expected Authorizer to inspect closed target on both calls, saw %d", len(seen))
	}
	for _, s := range seen {
		if s.State != stock.StateConfirmed || s.Reason != stock.ReasonPaymentSettled || s.EvidenceRef != "pay-true" || s.DecidedAt == nil {
			t.Fatalf("Authorizer received stale/incomplete state: %+v", s)
		}
	}

	mismatchW := call(http.MethodPost, "/v1/reservations", "owner", resKey.String(),
		`{"orderId":"`+orderID.String()+`","sku":"`+sku+`","quantity":2}`)
	if mismatchW.Code != http.StatusUnprocessableEntity {
		t.Fatalf("HTTP reserve mismatch = %d, want 422", mismatchW.Code)
	}

	mu.Lock()
	revokeOwnerRes[h1.ID] = true
	mu.Unlock()
	revokedW := call(http.MethodPost, "/v1/reservations", "owner", resKey.String(),
		`{"orderId":"`+orderID.String()+`","sku":"`+sku+`","quantity":2}`)
	if revokedW.Code != http.StatusForbidden {
		t.Fatalf("HTTP revoked replay = %d, want 403 before 422", revokedW.Code)
	}
	mu.Lock()
	delete(revokeOwnerRes, h1.ID)
	mu.Unlock()

	t.Run("hook_no_rows_maps_to_500_not_404", func(t *testing.T) {
		w.seed(t, tenant, "HOOK-500", 1)
		badHookStore := stock.Store{
			DB:        w.app,
			Authorize: allowAuthorizer,
			AfterReserve: func(context.Context, pgx.Tx, stock.Reservation) error {
				return pgx.ErrNoRows
			},
		}
		serveBad := mountStore(t, badHookStore, owner)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reservations",
			strings.NewReader(`{"orderId":"`+uuid.Must(uuid.NewV7()).String()+`","sku":"HOOK-500","quantity":1}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+uuid.Must(uuid.NewV7()).String()+`"`)
		rec := httptest.NewRecorder()
		serveBad(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("hook returning pgx.ErrNoRows gave HTTP %d body=%s, want 500", rec.Code, rec.Body.String())
		}
		w.assertConservation(t, tenant, "HOOK-500", 1, 1)
	})

	t.Run("timeout_maps_to_504_over_http", func(t *testing.T) {
		w.seed(t, tenant, "HTTP-504", 1)
		blocker, err := pgx.Connect(ctx, w.cluster.AdminDSN("inventory"))
		if err != nil {
			t.Fatal(err)
		}
		defer blocker.Close(context.Background())
		tx, err := blocker.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if _, err := tx.Exec(ctx, "SELECT FROM app.stock_item WHERE tenant_id = $1 AND sku = 'HTTP-504' FOR NO KEY UPDATE", tenant); err != nil {
			t.Fatal(err)
		}
		serve := mountStore(t, stock.Store{DB: w.app, Authorize: allowAuthorizer}, owner)
		reqCtx, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		defer cancel()
		req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, "/v1/reservations",
			strings.NewReader(`{"orderId":"`+uuid.Must(uuid.NewV7()).String()+`","sku":"HTTP-504","quantity":1}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+uuid.Must(uuid.NewV7()).String()+`"`)
		rec := httptest.NewRecorder()
		serve(rec, req)
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("blocked HTTP reserve = %d body=%s, want 504", rec.Code, rec.Body.String())
		}
	})

	t.Run("authorizer_panic_releases_single_slot_pool", func(t *testing.T) {
		poolCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		cfg := w.cluster.Config("inventory_app")
		cfg.MaxConns = 1
		oneSlot, err := postgres.NewPool(poolCtx, "inventory", cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer oneSlot.Close()

		w.seed(t, tenant, "PANIC-1", 1)
		shouldPanic := true
		panicStore := stock.Store{
			DB: oneSlot,
			Authorize: func(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
				if shouldPanic {
					panic("synthetic authorizer panic")
				}
				return nil
			},
		}
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic during Reserve lookup")
				}
			}()
			_, _, _ = panicStore.Reserve(ctx, owner, stock.ReserveRequest{
				OrderID: uuid.Must(uuid.NewV7()), SKU: "PANIC-1", Quantity: 1, Key: uuid.Must(uuid.NewV7()),
			})
		}()
		if oneSlot.Stat().AcquiredConns() != 0 {
			t.Fatalf("leaked connection after Reserve lookup panic: acquired=%d", oneSlot.Stat().AcquiredConns())
		}
		shouldPanic = false
		orderP := uuid.Must(uuid.NewV7())
		resP, _, err := panicStore.Reserve(ctx, owner, stock.ReserveRequest{
			OrderID: orderP, SKU: "PANIC-1", Quantity: 1, Key: uuid.Must(uuid.NewV7()),
		})
		if err != nil {
			t.Fatalf("pool unusable after Reserve panic: %v", err)
		}
		shouldPanic = true
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic during Release lookup")
				}
			}()
			_, _ = panicStore.Release(ctx, owner, stock.DecisionRequest{
				ReservationID: resP.ID, OrderID: orderP, Key: uuid.Must(uuid.NewV7()),
				Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-panic",
			})
		}()
		if oneSlot.Stat().AcquiredConns() != 0 {
			t.Fatalf("leaked connection after Release lookup panic: acquired=%d", oneSlot.Stat().AcquiredConns())
		}
		shouldPanic = false
		if _, err := panicStore.Release(ctx, owner, stock.DecisionRequest{
			ReservationID: resP.ID, OrderID: orderP, Key: uuid.Must(uuid.NewV7()),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-panic",
		}); err != nil {
			t.Fatalf("pool unusable after Release panic: %v", err)
		}
		w.assertConservation(t, tenant, "PANIC-1", 1, 1)
	})
}
