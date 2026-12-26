//go:build integration

package integration_test

import (
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/payments"
	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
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
	var logs probe.SyncBuffer
	prev := slog.Default()
	slog.SetDefault(local.NewLogger(&logs))
	t.Cleanup(func() { slog.SetDefault(prev) })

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

	srv, err := app.Mount(local.Config{
		Profile: "local", ListenOn: freePort(t), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 16,
	}, service, actor)
	check(t, err)
	api := httptest.NewServer(srv)
	defer api.Close()
	const replacement = "tok_replacement_canary"
	payload := map[string]any{
		"reservation_id": req.ReservationID, "order_id": req.OrderID,
		"amount_minor": req.AmountMinor, "currency": req.Currency,
		"payment_token": replacement, "pay_by_seconds": 30,
	}
	var deadline time.Time
	check(t, admin.QueryRow(ctx, "SELECT pay_by FROM app.payments").Scan(&deadline))
	status, body, location := postPayment(t, api.URL, key, payload)
	var accepted svc.AcceptedPayment
	check(t, json.Unmarshal(body, &accepted))
	if status != http.StatusAccepted || location != "/v1/payments/"+a.result.PaymentID || accepted != a.result {
		t.Fatalf("replayed payment = %d %q %+v", status, location, accepted)
	}
	check(t, admin.QueryRow(ctx, "SELECT payment_token=$1 AND pay_by=$2 FROM app.payments", req.PaymentToken, deadline).Scan(&safe))
	if !safe {
		t.Fatal("replay changed the payment token or dispatch deadline")
	}
	for _, tc := range []struct {
		field  string
		value  any
		status int
	}{
		{"reservation_id", uuid.New().String(), 422},
		{"order_id", uuid.New().String(), 422},
		{"order_id", nil, 422},
		{"amount_minor", 1251, 422},
		{"currency", "EUR", 422},
		{"payment_token", nil, 400},
		{"payment_token", " ", 400},
		{"pay_by_seconds", 86401, 400},
	} {
		modified := maps.Clone(payload)
		if tc.value == nil {
			delete(modified, tc.field)
		} else {
			modified[tc.field] = tc.value
		}
		if status, _, location := postPayment(t, api.URL, key, modified); status != tc.status || location != "" {
			t.Fatalf("replay with %s=%v returned %d %q, want %d", tc.field, tc.value, status, location, tc.status)
		}
	}
	delete(payload, "order_id")
	if status, _, _ := postPayment(t, api.URL, uuid.New().String(), payload); status != http.StatusBadRequest {
		t.Fatalf("new payment without order returned %d", status)
	}

	legacy := req
	legacy.OrderID = ""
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
	_, err = admin.Exec(ctx, "UPDATE app.request_receipt SET response_version=2")
	check(t, err)
	refuse(idempotency.ErrUnresolved)
	_, err = admin.Exec(ctx, `UPDATE app.request_receipt SET response_version=1, intent='{}'`)
	check(t, err)
	refuse(svc.ErrForbidden)
	_, err = admin.Exec(ctx, `UPDATE app.payments SET principal_id=$1`, actor.PrincipalID)
	check(t, err)
	refuse(idempotency.ErrUnresolved)
	signals := logs.String()
	for _, private := range []string{key, req.PaymentToken, replacement} {
		if strings.Contains(signals, private) {
			t.Fatal("payment logs contain a raw key or token")
		}
	}
	if !strings.Contains(signals, `"op_ref":"`+actor.StartPaymentScope(key).Ref()+`"`) ||
		strings.Count(signals, `"op_outcome":"created"`) != 1 ||
		strings.Count(signals, `"op_outcome":"replayed_race"`) != 1 ||
		strings.Count(signals, `"op_outcome":"replayed"`) != 2 ||
		strings.Count(signals, `"op_outcome":"unknown"`) != 2 {
		t.Fatal("expected correlated payment outcomes exactly once per creation, replay and corrupt receipt")
	}
}
