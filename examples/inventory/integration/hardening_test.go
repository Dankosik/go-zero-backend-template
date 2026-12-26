//go:build integration

package integration_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/oteltest"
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

type decisionRaceCase struct {
	name          string
	sku           string
	holderOutcome stock.Outcome
	contenderOut  stock.Outcome
	sameKey       bool
	denyClosed    bool
}

type reserveKeyRaceCase struct {
	name     string
	sku      string
	avail    int64
	req2Qty  int64
	rollback bool
	revoke   bool
	wantOut  idempotency.Outcome
	wantErr  error
}

type rrDecisionCase struct {
	name        string
	sku         string
	winnerOut   stock.Outcome
	contenderOp stock.Outcome
	sameKey     bool
}

type afterDecisionHookCase struct {
	name    string
	sku     string
	outcome stock.Outcome
	reason  stock.Reason
}

func TestInventoryHardening(t *testing.T) {
	w := newWarehouse(t)
	t.Run("DecisionCommittedBetweenReads", w.testDecisionCommittedBetweenReads)
	t.Run("ReserveTxCallerManagedTxOnUnavailable", w.testReserveTxCallerManagedTxOnUnavailable)
	t.Run("ConcurrentSameKeyAndDoubleRelease", w.testConcurrentSameKeyAndDoubleRelease)
	t.Run("RepeatableReadUnresolvedAndSerialization", w.testRepeatableReadUnresolvedAndSerialization)
	t.Run("AfterHooksFireOnceNeverOnReplay", w.testAfterHooksFireOnceNeverOnReplay)
}

func (w *warehouse) testDecisionCommittedBetweenReads(t *testing.T) {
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
			ctx := t.Context()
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
			t.Cleanup(reader.Close)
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
}

func (w *warehouse) testReserveTxCallerManagedTxOnUnavailable(t *testing.T) {
	ctx := t.Context()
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
}

func (w *warehouse) testConcurrentSameKeyAndDoubleRelease(t *testing.T) {
	tenant := uuid.NewV7()
	actor1 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	actor2 := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}

	for _, tc := range []decisionRaceCase{
		{"release_same_key_allow", "DBL-REL-SAME", stock.OutcomeReleased, stock.OutcomeReleased, true, false},
		{"release_same_key_deny_closed", "DBL-REL-SAME-DENY", stock.OutcomeReleased, stock.OutcomeReleased, true, true},
		{"confirm_distinct_keys_allow", "DBL-CFM-DIFF", stock.OutcomeConfirmed, stock.OutcomeConfirmed, false, false},
		{"confirm_vs_release_deny_closed", "RACE-X-DENY", stock.OutcomeConfirmed, stock.OutcomeReleased, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w.runDecisionRaceCase(t, tenant, actor1, actor2, tc)
		})
	}

	t.Run("action_revoked_while_blocked_returns_forbidden", func(t *testing.T) {
		w.testActionRevokedWhileBlocked(t, tenant, actor1, actor2)
	})

	t.Run("same_key_release_cross_reservation_mismatch", func(t *testing.T) {
		w.testSameKeyReleaseCrossReservationMismatch(t, tenant, actor1)
	})

	for _, tc := range []reserveKeyRaceCase{
		{"reserve_same_key_match", "RKEY-MATCH", 1, 1, false, false, idempotency.OutcomeReplayedRace, nil},
		{"reserve_same_key_rollback", "RKEY-ROLLBACK", 1, 1, true, false, idempotency.OutcomeCreated, nil},
		{"reserve_same_key_mismatch", "RKEY-MISMATCH", 2, 2, false, false, "", idempotency.ErrMismatch},
		{"reserve_same_key_revoked", "RKEY-REVOKED", 2, 2, false, true, "", stock.ErrForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w.runReserveKeyRaceCase(t, tenant, actor1, tc)
		})
	}
}

func (w *warehouse) runDecisionRaceCase(t *testing.T, tenant uuid.UUID, actor1, actor2 stock.Actor, tc decisionRaceCase) {
	ctx := t.Context()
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
	w.runWhileBlocked(t, func(tx pgx.Tx) {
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
}

func (w *warehouse) testActionRevokedWhileBlocked(t *testing.T, tenant uuid.UUID, actor1, actor2 stock.Actor) {
	ctx := t.Context()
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
	w.runWhileBlocked(t, func(tx pgx.Tx) {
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
}

func (w *warehouse) testSameKeyReleaseCrossReservationMismatch(t *testing.T, tenant uuid.UUID, actor1 stock.Actor) {
	ctx := t.Context()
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
	w.runWhileBlocked(t, func(tx pgx.Tx) {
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
}

func (w *warehouse) runReserveKeyRaceCase(t *testing.T, tenant uuid.UUID, actor1 stock.Actor, tc reserveKeyRaceCase) {
	ctx := t.Context()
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
	w.runWhileBlocked(t, func(tx pgx.Tx) {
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
}

func (w *warehouse) testRepeatableReadUnresolvedAndSerialization(t *testing.T) {
	tenant := uuid.NewV7()
	actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}
	store := stock.Store{DB: w.app, Authorize: allowAuthorizer}

	for _, tc := range []rrDecisionCase{
		{"confirm_tx_same_key_after_confirm", "RR-CFM-SAME", stock.OutcomeConfirmed, stock.OutcomeConfirmed, true},
		{"confirm_tx_distinct_key_after_confirm", "RR-CFM-DIFF", stock.OutcomeConfirmed, stock.OutcomeConfirmed, false},
		{"release_tx_same_key_after_release", "RR-REL-SAME", stock.OutcomeReleased, stock.OutcomeReleased, true},
		{"release_tx_distinct_key_after_release", "RR-REL-DIFF", stock.OutcomeReleased, stock.OutcomeReleased, false},
		{"release_tx_after_confirm", "RR-REL-CFM", stock.OutcomeConfirmed, stock.OutcomeReleased, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w.runRRDecisionCase(t, tenant, actor, store, tc)
		})
	}

	t.Run("release_tx_concurrent_stock_item_update_serialization_failure", func(t *testing.T) {
		ctx := t.Context()
		sku := "RR-REL-SERIAL"
		w.seed(t, tenant, sku, 2)
		order1 := uuid.NewV7()
		hold1, _, err := store.Reserve(ctx, actor, stock.ReserveRequest{
			OrderID: order1, SKU: sku, Quantity: 1, Key: uuid.NewV7(),
		})
		if err != nil {
			t.Fatal(err)
		}

		tx, err := w.app.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		var one int
		if err := tx.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
			t.Fatal(err)
		}

		if _, _, err := store.Reserve(ctx, actor, stock.ReserveRequest{
			OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7(),
		}); err != nil {
			t.Fatal(err)
		}

		_, changed, err := stock.ReleaseTx(ctx, tx, actor, stock.DecisionRequest{
			ReservationID: hold1.ID, OrderID: order1, Key: uuid.NewV7(),
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "rr-serial",
		}, allowAuthorizer)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.SerializationFailure || changed {
			t.Fatalf("RepeatableRead ReleaseTx concurrent stock_item update = (changed=%v, err=%v), want SQLSTATE 40001", changed, err)
		}
		if err := postgres.Rollback(ctx, tx); err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 2, 0)
	})

	t.Run("reserve_tx_same_key_repeatable_read_serialization_failure", func(t *testing.T) {
		ctx := t.Context()
		sku := "RR-RES-SAME"
		w.seed(t, tenant, sku, 2)
		req := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7()}

		tx, err := w.app.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		var one int
		if err := tx.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.Reserve(ctx, actor, req); err != nil {
			t.Fatal(err)
		}
		res, changed, err := stock.ReserveTx(ctx, tx, actor, req, allowAuthorizer)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.SerializationFailure || changed || res != (stock.Reservation{}) {
			t.Fatalf("RepeatableRead ReserveTx same key = (res=%+v, changed=%v, err=%v), want SQLSTATE 40001", res, changed, err)
		}
		if err := postgres.Rollback(ctx, tx); err != nil {
			t.Fatal(err)
		}
		w.assertConservation(t, tenant, sku, 2, 1)
	})

	t.Run("zero_row_decision_insert_returns_unresolved", func(t *testing.T) {
		ctx := t.Context()
		sku := "RR-ZERO-ROW"
		w.seed(t, tenant, sku, 1)
		orderID := uuid.NewV7()
		hold, _, err := store.Reserve(ctx, actor, stock.ReserveRequest{
			OrderID: orderID, SKU: sku, Quantity: 1, Key: uuid.NewV7(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.admin.Exec(ctx, `CREATE FUNCTION app.skip_decision_insert() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RETURN NULL; END $$;
			CREATE TRIGGER skip_decision_insert BEFORE INSERT ON app.stock_reservation_decision
			FOR EACH ROW EXECUTE FUNCTION app.skip_decision_insert()`); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = w.admin.Exec(cleanCtx, `DROP TRIGGER IF EXISTS skip_decision_insert ON app.stock_reservation_decision;
				DROP FUNCTION IF EXISTS app.skip_decision_insert()`)
		})

		for _, tc := range []struct {
			name    string
			confirm bool
			reason  stock.Reason
		}{
			{"confirm_tx", true, stock.ReasonPaymentSettled},
			{"release_tx", false, stock.ReasonPaymentDeclined},
		} {
			tx, err := w.app.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			req := stock.DecisionRequest{
				ReservationID: hold.ID, OrderID: orderID, Key: uuid.NewV7(),
				Reason: tc.reason, EvidenceRef: "zero-row",
			}
			var (
				dec     stock.Decision
				changed bool
			)
			if tc.confirm {
				dec, changed, err = stock.ConfirmTx(ctx, tx, actor, req, allowAuthorizer)
			} else {
				dec, changed, err = stock.ReleaseTx(ctx, tx, actor, req, allowAuthorizer)
			}
			_ = postgres.Rollback(ctx, tx)
			if !errors.Is(err, idempotency.ErrUnresolved) || changed || dec != (stock.Decision{}) {
				t.Fatalf("zero-row %s = (dec=%+v, changed=%v, err=%v), want (zero, false, ErrUnresolved)",
					tc.name, dec, changed, err)
			}
		}
		w.assertConservation(t, tenant, sku, 1, 0)
	})
}

func (w *warehouse) runRRDecisionCase(t *testing.T, tenant uuid.UUID, actor stock.Actor, store stock.Store, tc rrDecisionCase) {
	ctx := t.Context()
	w.seed(t, tenant, tc.sku, 1)
	orderID := uuid.NewV7()
	hold, _, err := store.Reserve(ctx, actor, stock.ReserveRequest{
		OrderID: orderID, SKU: tc.sku, Quantity: 1, Key: uuid.NewV7(),
	})
	if err != nil {
		t.Fatal(err)
	}

	tx, err := w.app.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	var one int
	if err := tx.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		t.Fatal(err)
	}

	winnerKey := uuid.NewV7()
	if tc.winnerOut == stock.OutcomeConfirmed {
		if _, err := store.Confirm(ctx, actor, stock.DecisionRequest{
			ReservationID: hold.ID, OrderID: orderID, Key: winnerKey,
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "rr-win",
		}); err != nil {
			t.Fatal(err)
		}
	} else {
		if _, err := store.Release(ctx, actor, stock.DecisionRequest{
			ReservationID: hold.ID, OrderID: orderID, Key: winnerKey,
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "rr-win",
		}); err != nil {
			t.Fatal(err)
		}
	}

	contenderKey := uuid.NewV7()
	if tc.sameKey {
		contenderKey = winnerKey
	}
	var (
		dec     stock.Decision
		changed bool
	)
	if tc.contenderOp == stock.OutcomeConfirmed {
		dec, changed, err = stock.ConfirmTx(ctx, tx, actor, stock.DecisionRequest{
			ReservationID: hold.ID, OrderID: orderID, Key: contenderKey,
			Reason: stock.ReasonPaymentSettled, EvidenceRef: "rr-win",
		}, allowAuthorizer)
	} else {
		dec, changed, err = stock.ReleaseTx(ctx, tx, actor, stock.DecisionRequest{
			ReservationID: hold.ID, OrderID: orderID, Key: contenderKey,
			Reason: stock.ReasonPaymentDeclined, EvidenceRef: "rr-win",
		}, allowAuthorizer)
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgerrcode.SerializationFailure || changed || dec != (stock.Decision{}) {
		t.Fatalf("RepeatableRead %s = (dec=%+v, changed=%v, err=%v), want (zero, false, SQLSTATE 40001)",
			tc.name, dec, changed, err)
	}
	if err := postgres.Rollback(ctx, tx); err != nil {
		t.Fatal(err)
	}
	wantAvail := int64(0)
	if tc.winnerOut == stock.OutcomeReleased {
		wantAvail = 1
	}
	w.assertConservation(t, tenant, tc.sku, 1, wantAvail)
}

func (w *warehouse) testAfterHooksFireOnceNeverOnReplay(t *testing.T) {
	tenant := uuid.NewV7()
	actor := stock.Actor{TenantID: tenant, PrincipalID: uuid.NewV7()}

	t.Run("after_reserve_sequential_and_race_replay", func(t *testing.T) {
		ctx := t.Context()
		sku := "HOOK-RES-REPLAY"
		w.seed(t, tenant, sku, 2)
		var calls atomic.Int32
		var hookResID uuid.UUID
		hookStore := stock.Store{
			DB:        w.rrApp,
			Authorize: allowAuthorizer,
			AfterReserve: func(hCtx context.Context, tx pgx.Tx, res stock.Reservation) error {
				var count int
				if err := tx.QueryRow(hCtx, `SELECT count(*) FROM app.stock_reservation WHERE tenant_id = $1 AND reservation_id = $2`,
					tenant, res.ID).Scan(&count); err != nil {
					return err
				}
				if count != 1 {
					return errors.New("reservation missing inside AfterReserve tx")
				}
				hookResID = res.ID
				calls.Add(1)
				return nil
			},
		}
		req := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7()}
		created, out, err := hookStore.Reserve(ctx, actor, req)
		if err != nil || out != idempotency.OutcomeCreated || calls.Load() != 1 || hookResID != created.ID {
			t.Fatalf("fresh Reserve hook: res=%+v out=%q err=%v calls=%d hookID=%s", created, out, err, calls.Load(), hookResID)
		}
		replayed, out, err := hookStore.Reserve(ctx, actor, req)
		if err != nil || out != idempotency.OutcomeReplayed || replayed.ID != created.ID || calls.Load() != 1 {
			t.Fatalf("sequential Reserve replay hook: res=%+v out=%q err=%v calls=%d", replayed, out, err, calls.Load())
		}

		var raceCalls atomic.Int32
		raceStore := stock.Store{
			DB:        w.rrApp,
			Authorize: allowAuthorizer,
			AfterReserve: func(context.Context, pgx.Tx, stock.Reservation) error {
				raceCalls.Add(1)
				return nil
			},
		}
		raceReq := stock.ReserveRequest{OrderID: uuid.NewV7(), SKU: sku, Quantity: 1, Key: uuid.NewV7()}
		var (
			holderRes stock.Reservation
			raceRes   stock.Reservation
			raceOut   idempotency.Outcome
			raceErr   error
		)
		w.runWhileBlocked(t, func(tx pgx.Tx) {
			var changed bool
			var err error
			holderRes, changed, err = stock.ReserveTx(ctx, tx, actor, raceReq, allowAuthorizer)
			if err != nil || !changed {
				t.Fatalf("holder ReserveTx failed: changed=%v err=%v", changed, err)
			}
		}, func() {
			raceRes, raceOut, raceErr = raceStore.Reserve(ctx, actor, raceReq)
		}, nil, false)
		if raceErr != nil || raceOut != idempotency.OutcomeReplayedRace || raceRes.ID != holderRes.ID || raceCalls.Load() != 0 {
			t.Fatalf("race Reserve replay hook: res=%+v out=%q err=%v raceCalls=%d", raceRes, raceOut, raceErr, raceCalls.Load())
		}
		w.assertConservation(t, tenant, sku, 2, 0)
	})

	t.Run("after_decision_sequential_and_race_replay", func(t *testing.T) {
		for _, tc := range []afterDecisionHookCase{
			{"confirm", "HOOK-DEC-CFM", stock.OutcomeConfirmed, stock.ReasonPaymentSettled},
			{"release", "HOOK-DEC-REL", stock.OutcomeReleased, stock.ReasonPaymentDeclined},
		} {
			t.Run(tc.name, func(t *testing.T) {
				w.runAfterDecisionHookCase(t, tenant, actor, tc)
			})
		}
	})
}

func (w *warehouse) runAfterDecisionHookCase(t *testing.T, tenant uuid.UUID, actor stock.Actor, tc afterDecisionHookCase) {
	ctx := t.Context()
	w.seed(t, tenant, tc.sku, 2)
	var calls atomic.Int32
	var hookDec stock.Decision
	hookStore := stock.Store{
		DB:        w.rrApp,
		Authorize: allowAuthorizer,
		AfterDecision: func(hCtx context.Context, tx pgx.Tx, dec stock.Decision) error {
			var count int
			if err := tx.QueryRow(hCtx, `SELECT count(*) FROM app.stock_reservation_decision
				WHERE tenant_id = $1 AND reservation_id = $2`, tenant, dec.ReservationID).Scan(&count); err != nil {
				return err
			}
			if count != 1 {
				return errors.New("decision missing inside AfterDecision tx")
			}
			hookDec = dec
			calls.Add(1)
			return nil
		},
	}
	order1 := uuid.NewV7()
	h1, _, err := hookStore.Reserve(ctx, actor, stock.ReserveRequest{
		OrderID: order1, SKU: tc.sku, Quantity: 1, Key: uuid.NewV7(),
	})
	if err != nil {
		t.Fatal(err)
	}
	req1 := stock.DecisionRequest{
		ReservationID: h1.ID, OrderID: order1, Key: uuid.NewV7(),
		Reason: tc.reason, EvidenceRef: "hook-dec-1",
	}
	invoke := func(s stock.Store, req stock.DecisionRequest) (stock.Decision, error) {
		if tc.outcome == stock.OutcomeConfirmed {
			return s.Confirm(ctx, actor, req)
		}
		return s.Release(ctx, actor, req)
	}
	reader := oteltest.RecordMetrics(t)
	dec1, err := invoke(hookStore, req1)
	if err != nil || dec1.Replayed || calls.Load() != 1 || hookDec != dec1 {
		t.Fatalf("fresh %s hook: dec=%+v hookDec=%+v err=%v calls=%d", tc.name, dec1, hookDec, err, calls.Load())
	}
	replay1, err := invoke(hookStore, req1)
	if err != nil || !replay1.Replayed || !replay1.DecidedAt.Equal(dec1.DecidedAt) || calls.Load() != 1 {
		t.Fatalf("sequential %s replay hook: dec=%+v err=%v calls=%d", tc.name, replay1, err, calls.Load())
	}

	order2 := uuid.NewV7()
	h2, _, err := hookStore.Reserve(ctx, actor, stock.ReserveRequest{
		OrderID: order2, SKU: tc.sku, Quantity: 1, Key: uuid.NewV7(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var raceCalls atomic.Int32
	raceStore := stock.Store{
		DB:        w.rrApp,
		Authorize: allowAuthorizer,
		AfterDecision: func(context.Context, pgx.Tx, stock.Decision) error {
			raceCalls.Add(1)
			return nil
		},
	}
	req2 := stock.DecisionRequest{
		ReservationID: h2.ID, OrderID: order2, Key: uuid.NewV7(),
		Reason: tc.reason, EvidenceRef: "hook-dec-2",
	}
	var (
		raceDec stock.Decision
		raceErr error
	)
	w.runWhileBlocked(t, func(tx pgx.Tx) {
		var changed bool
		var err error
		if tc.outcome == stock.OutcomeConfirmed {
			_, changed, err = stock.ConfirmTx(ctx, tx, actor, req2, allowAuthorizer)
		} else {
			_, changed, err = stock.ReleaseTx(ctx, tx, actor, req2, allowAuthorizer)
		}
		if err != nil || !changed {
			t.Fatalf("holder %s tx failed: changed=%v err=%v", tc.name, changed, err)
		}
	}, func() {
		raceDec, raceErr = invoke(raceStore, req2)
	}, nil, false)
	if raceErr != nil || !raceDec.Replayed || raceDec.ReservationID != h2.ID || raceCalls.Load() != 0 {
		t.Fatalf("race %s replay hook: dec=%+v err=%v raceCalls=%d", tc.name, raceDec, raceErr, raceCalls.Load())
	}
	outcomes := map[string]int64{}
	for _, point := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
		if op, _ := point.Attributes.Value("operation"); op.AsString() == "stock."+tc.name {
			outcome, _ := point.Attributes.Value("op_outcome")
			outcomes[outcome.AsString()] += point.Value
		}
	}
	if outcomes["created"] != 1 || outcomes["replayed"] != 1 || outcomes["replayed_race"] != 1 {
		t.Fatalf("%s outcomes = %v, want one creation, one replay and one race replay", tc.name, outcomes)
	}
}
