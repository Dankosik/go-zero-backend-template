//go:build integration

package integration_test

import (
	"errors"
	"sync"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/payments"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestPaymentReceipt(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "payments", "app,worker")
	opts := payments.MigrationOptions()
	opts.Config = cluster.Config("payments_migrator")
	_, err := migrate.Run(ctx, opts)
	check(t, err)
	admin := connectAdmin(t, ctx, cluster.AdminDSN("payments"))
	service, err := svc.New(openPool(t, "payments", cluster.Config("payments_app")))
	check(t, err)
	actor := svc.Actor{TenantID: uuid.New().String(), PrincipalID: uuid.New().String()}
	key := uuid.New().String()
	req := svc.StartRequest{
		ReservationID: uuid.New().String(), OrderID: uuid.New().String(),
		AmountMinor: 1250, Currency: "USD", PaymentToken: "tok_private_canary",
	}

	// Let both lookups miss, then release the two blocked inserts together.
	var wg sync.WaitGroup
	defer wg.Wait()
	lock, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, lock) }()
	_, err = lock.Exec(ctx, "LOCK TABLE app.request_receipt IN SHARE MODE")
	check(t, err)
	var attempts [2]struct {
		result  svc.AcceptedPayment
		outcome idempotency.Outcome
		err     error
	}
	for i := range attempts {
		wg.Go(func() {
			a := &attempts[i]
			a.result, a.outcome, a.err = service.StartPayment(ctx, actor, key, req)
		})
	}
	pgtest.AwaitSQL(t, admin, 2*time.Second, 5*time.Millisecond, `SELECT count(*)=2 FROM pg_locks
		WHERE relation='app.request_receipt'::regclass AND mode='RowExclusiveLock' AND NOT granted`)
	check(t, lock.Rollback(ctx))
	wg.Wait()
	a, b := attempts[0], attempts[1]
	check(t, a.err)
	check(t, b.err)
	if a.outcome == idempotency.OutcomeReplayedRace {
		a, b = b, a
	}
	if a.result != b.result || a.outcome != idempotency.OutcomeCreated || b.outcome != idempotency.OutcomeReplayedRace {
		t.Fatalf("concurrent payment outcomes = %+v", attempts)
	}
	var safe bool
	check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*)=1 FROM app.payments)
		AND (SELECT count(*)=1 FROM app.river_job WHERE kind='payment_settle_v1' AND args->>'payment_id'=$1)
		AND count(*)=1 AND bool_and(response->>'payment_id'=$1 AND strpos(to_jsonb(r)::text,$2)=0)
		FROM app.request_receipt r`, a.result.PaymentID, req.PaymentToken).Scan(&safe))
	if !safe {
		t.Fatal("expected one payment, its settlement job and one token-free receipt")
	}

	legacy := req
	legacy.OrderID = ""
	if _, _, err := service.StartPayment(ctx, actor, uuid.New().String(), legacy); !errors.Is(err, svc.ErrInvalid) {
		t.Fatalf("new payment without order = %v", err)
	}
	_, err = admin.Exec(ctx, `UPDATE app.request_receipt SET response=response-'order_id', intent=intent-'order_id'`)
	check(t, err)
	got, outcome, err := service.StartPayment(ctx, actor, key, legacy)
	check(t, err)
	want := a.result
	want.OrderID = ""
	if got != want || outcome != idempotency.OutcomeReplayed {
		t.Fatalf("legacy replay = %+v %q", got, outcome)
	}
	refuse := func(want error) {
		t.Helper()
		got, outcome, err := service.StartPayment(ctx, actor, key, req)
		if !errors.Is(err, want) || got != (svc.AcceptedPayment{}) || outcome != "" {
			t.Fatalf("replay = %+v %q %v, want only %v", got, outcome, err, want)
		}
	}
	refuse(idempotency.ErrMismatch)
	_, err = admin.Exec(ctx, `UPDATE app.payments SET principal_id=gen_random_uuid()`)
	check(t, err)
	refuse(svc.ErrForbidden)
	_, err = admin.Exec(ctx, `UPDATE app.request_receipt SET intent='{}'`)
	check(t, err)
	refuse(svc.ErrForbidden)
	_, err = admin.Exec(ctx, `UPDATE app.payments SET principal_id=$1`, actor.PrincipalID)
	check(t, err)
	refuse(idempotency.ErrUnresolved)
}
