//go:build integration

package integration_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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

func TestInventoryHardening(t *testing.T) {
	w := newWarehouse(t)
	ctx := t.Context()

	t.Run("DecisionCommittedBetweenReads", func(t *testing.T) {
		actor := stock.Actor{TenantID: uuid.NewV7(), PrincipalID: uuid.NewV7()}
		writer := stock.Store{DB: w.app, Authorize: allowAuthorizer}
		for _, tc := range []struct {
			name                          string
			direct, confirm, deny, revoke bool
		}{
			{name: "store_release"},
			{name: "tx_confirm_denied", direct: true, confirm: true, deny: true},
			{name: "store_release_revoked", revoke: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w.seed(t, actor.TenantID, tc.name, 1)
				hold, _, err := writer.Reserve(ctx, actor, stock.ReserveRequest{
					OrderID: uuid.NewV7(), SKU: tc.name, Quantity: 1, Key: uuid.NewV7(),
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
				req := stock.DecisionRequest{ReservationID: hold.ID, OrderID: hold.OrderID, Key: uuid.NewV7(), Reason: reason, EvidenceRef: "payment-1"}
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
					if tc.revoke && winner.ReservationID != uuid.Nil() && r.ID == uuid.Nil() {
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
	})

	t.Run("ReserveTxCallerManagedTxOnUnavailable", func(t *testing.T) {
		tenant := uuid.NewV7()
		actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
		w.seed(t, tenant, "SKU-KEEP", 1)
		w.seed(t, tenant, "SKU-ZERO", 0)

		tx, err := w.rrApp.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()

		keepReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "SKU-KEEP", Quantity: 1, Key: uuid.NewV7()}
		kept, changed, err := stock.ReserveTx(ctx, tx, actor, keepReq, allowAuthorizer)
		if err != nil || !changed {
			t.Fatalf("keep ReserveTx failed: changed=%v err=%v", changed, err)
		}

		zeroReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "SKU-ZERO", Quantity: 1, Key: uuid.NewV7()}
		if _, ch, err := stock.ReserveTx(ctx, tx, actor, zeroReq, allowAuthorizer); !errors.Is(err, stock.ErrUnavailable) || ch {
			t.Fatalf("zero ReserveTx = (changed=%v, err=%v), want (false, ErrUnavailable)", ch, err)
		}
		missingReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: "SKU-MISSING", Quantity: 1, Key: uuid.NewV7()}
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
		if err != nil || outcome != idempotency.OutcomeCreated || created.ID == uuid.Nil() {
			t.Fatalf("retrying previously unavailable key after restock: res=%+v outcome=%q err=%v", created, outcome, err)
		}
		w.assertConservation(t, tenant, "SKU-ZERO", 1, 0)
	})

	runWhileBlocked := func(t *testing.T, hold func(pgx.Tx), contend func(), whileBlocked func(), rollback bool) {
		t.Helper()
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
		hold(tx)

		done := make(chan struct{})
		go func() {
			defer close(done)
			contend()
		}()
		waitBlocked(t, w.admin, holder.Conn().PgConn().PID(), "inventory_app", done)
		if whileBlocked != nil {
			whileBlocked()
		}
		if rollback {
			if err := tx.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
		} else if err := postgres.Commit(ctx, tx); err != nil {
			t.Fatal(err)
		}
		<-done
	}

	t.Run("ConcurrentSameKeyAndDoubleRelease", func(t *testing.T) {
		tenant := uuid.NewV7()
		actor1 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
		actor2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}

		for _, tc := range []struct {
			name          string
			sku           string
			holderOutcome stock.Outcome
			contenderOut  stock.Outcome
			sameKey       bool
			denyClosed    bool
		}{
			{"release_same_key_allow", "DBL-REL-SAME", stock.OutcomeReleased, stock.OutcomeReleased, true, false},
			{"release_same_key_deny_closed", "DBL-REL-SAME-DENY", stock.OutcomeReleased, stock.OutcomeReleased, true, true},
			{"confirm_distinct_keys_allow", "DBL-CFM-DIFF", stock.OutcomeConfirmed, stock.OutcomeConfirmed, false, false},
			{"confirm_vs_release_deny_closed", "RACE-X-DENY", stock.OutcomeConfirmed, stock.OutcomeReleased, false, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w.seed(t, tenant, tc.sku, 1)
				holderReason := stock.ReasonPaymentDeclined
				wantAvailable := int64(1)
				wantState := stock.StateReleased
				wantConflict := stock.ErrAlreadyReleased
				if tc.holderOutcome == stock.OutcomeConfirmed {
					holderReason = stock.ReasonPaymentSettled
					wantAvailable = 0
					wantState = stock.StateConfirmed
					wantConflict = stock.ErrAlreadyConfirmed
				}
				contenderReason := stock.ReasonPaymentDeclined
				if tc.contenderOut == stock.OutcomeConfirmed {
					contenderReason = stock.ReasonPaymentSettled
				}

				var (
					mu             sync.Mutex
					observedClosed []stock.Reservation
				)
				policy := func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
					if target.ID != uuid.Nil() && target.State != stock.StateReserved {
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
				orderID := uuid.NewV7()
				h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: tc.sku, Quantity: 1, Key: uuid.NewV7()})
				if err != nil {
					t.Fatal(err)
				}

				winnerKey := uuid.NewV7()
				holderReq := stock.DecisionRequest{
					ReservationID: h1.ID, OrderID: orderID, Key: winnerKey,
					Reason: holderReason, EvidenceRef: "pay-dbl",
				}
				contenderActor := actor2
				contenderKey := uuid.NewV7()
				if tc.sameKey {
					contenderActor = actor1
					contenderKey = winnerKey
				}
				contenderReq := stock.DecisionRequest{
					ReservationID: h1.ID, OrderID: orderID, Key: contenderKey,
					Reason: contenderReason, EvidenceRef: "pay-dbl",
				}
				invoke := func() (stock.Decision, error) {
					if tc.contenderOut == stock.OutcomeConfirmed {
						return store.Confirm(ctx, contenderActor, contenderReq)
					}
					return store.Release(ctx, contenderActor, contenderReq)
				}

				var (
					raceDec stock.Decision
					raceErr error
				)
				runWhileBlocked(t, func(tx pgx.Tx) {
					var changed bool
					if tc.holderOutcome == stock.OutcomeConfirmed {
						_, changed, err = stock.ConfirmTx(ctx, tx, actor1, holderReq, allowAuthorizer)
					} else {
						_, changed, err = stock.ReleaseTx(ctx, tx, actor1, holderReq, allowAuthorizer)
					}
					if err != nil || !changed {
						t.Fatalf("holder decision tx failed: changed=%v err=%v", changed, err)
					}
				}, func() {
					raceDec, raceErr = invoke()
				}, nil, false)

				mu.Lock()
				raceSeen := slices.Clone(observedClosed)
				observedClosed = nil
				mu.Unlock()

				seqDec, seqErr := invoke()

				mu.Lock()
				seqSeen := slices.Clone(observedClosed)
				mu.Unlock()

				if len(raceSeen) == 0 || len(seqSeen) == 0 {
					t.Fatalf("Authorizer missed closed state: race=%d seq=%d (raceErr=%v seqErr=%v)", len(raceSeen), len(seqSeen), raceErr, seqErr)
				}
				for _, seen := range append(raceSeen, seqSeen...) {
					if seen.State != wantState || seen.Reason != holderReason || seen.EvidenceRef != "pay-dbl" || seen.DecidedAt == nil {
						t.Fatalf("Authorizer received incomplete closed state: %+v", seen)
					}
				}

				switch {
				case tc.sameKey && !tc.denyClosed:
					if raceErr != nil || !raceDec.Replayed || raceDec.Outcome != tc.contenderOut ||
						seqErr != nil || !seqDec.Replayed || !seqDec.DecidedAt.Equal(raceDec.DecidedAt) {
						t.Fatalf("same-key allow mismatch: race=(%+v,%v) seq=(%+v,%v)", raceDec, raceErr, seqDec, seqErr)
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

		t.Run("action_revoked_while_blocked_returns_forbidden", func(t *testing.T) {
			sku := "RACE-ACT-REVOKE"
			w.seed(t, tenant, sku, 1)
			var (
				mu          sync.Mutex
				revokeActor bool
			)
			store := stock.Store{DB: w.rrApp, Authorize: func(_ context.Context, _ idempotency.RowQuerier, actor stock.Actor, _ stock.Action, target stock.Reservation) error {
				mu.Lock()
				defer mu.Unlock()
				if revokeActor && actor.PrincipalID == actor2.PrincipalID && target.ID == uuid.Nil() {
					return stock.ErrForbidden
				}
				return nil
			}}
			orderID := uuid.NewV7()
			h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.NewV7()})
			if err != nil {
				t.Fatal(err)
			}

			var raceErr error
			runWhileBlocked(t, func(tx pgx.Tx) {
				if _, changed, err := stock.ReleaseTx(ctx, tx, actor1, stock.DecisionRequest{
					ReservationID: h1.ID, OrderID: orderID, Key: uuid.NewV7(),
					Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-act-rev",
				}, allowAuthorizer); err != nil || !changed {
					t.Fatalf("holder ReleaseTx failed: changed=%v err=%v", changed, err)
				}
			}, func() {
				_, raceErr = store.Release(ctx, actor2, stock.DecisionRequest{
					ReservationID: h1.ID, OrderID: orderID, Key: uuid.NewV7(),
					Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-act-rev",
				})
			}, func() {
				mu.Lock()
				revokeActor = true
				mu.Unlock()
			}, false)

			_, seqErr := store.Release(ctx, actor2, stock.DecisionRequest{
				ReservationID: h1.ID, OrderID: orderID, Key: uuid.NewV7(),
				Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-act-rev",
			})
			if !errors.Is(raceErr, stock.ErrForbidden) || !errors.Is(seqErr, stock.ErrForbidden) {
				t.Fatalf("action revoked mid-race: raceErr=%v seqErr=%v, want both ErrForbidden", raceErr, seqErr)
			}
			w.assertConservation(t, tenant, sku, 1, 1)
		})

		t.Run("same_key_release_cross_reservation_mismatch", func(t *testing.T) {
			w.seed(t, tenant, "XKEY-1", 1)
			w.seed(t, tenant, "XKEY-2", 1)
			store := stock.Store{DB: w.rrApp, Authorize: allowAuthorizer}
			order1, order2 := uuid.NewV7(), uuid.NewV7()
			h1, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order1, SKU: "XKEY-1", Quantity: 1, Key: uuid.NewV7()})
			if err != nil {
				t.Fatal(err)
			}
			h2, _, err := store.Reserve(ctx, actor1, stock.ReserveRequest{OrderID: order2, SKU: "XKEY-2", Quantity: 1, Key: uuid.NewV7()})
			if err != nil {
				t.Fatal(err)
			}

			sharedKey := uuid.NewV7()
			var err2 error
			runWhileBlocked(t, func(tx pgx.Tx) {
				if _, changed, err := stock.ReleaseTx(ctx, tx, actor1, stock.DecisionRequest{
					ReservationID: h1.ID, OrderID: order1, Key: sharedKey,
					Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-x1",
				}, allowAuthorizer); err != nil || !changed {
					t.Fatalf("holder ReleaseTx failed: changed=%v err=%v", changed, err)
				}
			}, func() {
				_, err2 = store.Release(ctx, actor1, stock.DecisionRequest{
					ReservationID: h2.ID, OrderID: order2, Key: sharedKey,
					Reason: stock.ReasonPaymentDeclined, EvidenceRef: "pay-x2",
				})
			}, nil, false)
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
				store := stock.Store{DB: w.rrApp, Authorize: func(_ context.Context, _ idempotency.RowQuerier, _ stock.Actor, _ stock.Action, target stock.Reservation) error {
					mu.Lock()
					defer mu.Unlock()
					if denySaved && target.ID != uuid.Nil() {
						return stock.ErrForbidden
					}
					return nil
				}}

				orderID := uuid.NewV7()
				sharedKey := uuid.NewV7()
				req1 := stock.ReserveRequest{OrderID: orderID, SKU: tc.sku, Quantity: 1, Key: sharedKey}
				req2 := stock.ReserveRequest{OrderID: orderID, SKU: tc.sku, Quantity: tc.req2Qty, Key: sharedKey}
				var (
					h1       stock.Reservation
					res2     stock.Reservation
					outcome2 idempotency.Outcome
					err2     error
				)
				runWhileBlocked(t, func(tx pgx.Tx) {
					var changed bool
					var err error
					h1, changed, err = stock.ReserveTx(ctx, tx, actor1, req1, allowAuthorizer)
					if err != nil || !changed {
						t.Fatalf("holder ReserveTx failed: changed=%v err=%v", changed, err)
					}
					if tc.revoke {
						mu.Lock()
						denySaved = true
						mu.Unlock()
					}
				}, func() {
					res2, outcome2, err2 = store.Reserve(ctx, actor1, req2)
				}, nil, tc.rollback)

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
	})
}
