//go:build integration

package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestReceiptReplay(t *testing.T) {
	t.Parallel()
	pg := pgtest.Start(t)
	pg.Prepare(t, "calc", "app")
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	observer, err := pgx.Connect(ctx, pg.AdminDSN("calc"))
	check(t, err)
	defer observer.Close(ctx)
	schema, err := os.ReadFile("../../internal/platform/idempotency/schema.sql")
	check(t, err)
	execSQL(t, observer, strings.ReplaceAll(string(schema), "__OWNER__", "calc"))
	execSQL(t, observer, `CREATE TABLE app.effects (quantity integer NOT NULL);
		GRANT INSERT ON app.effects TO calc_app`)
	gate := pg.Gate(t, "calc_app")
	writer, err := postgres.NewPool(ctx, "calc", gate.Config)
	check(t, err)
	t.Cleanup(writer.Close)
	defer gate.Drop()
	peer, err := pgxpool.New(ctx, pg.DSN("calc_app"))
	check(t, err)
	t.Cleanup(peer.Close)
	check(t, idempotency.CheckReplay(ctx, peer))
	execSQL(t, observer, `REVOKE SELECT ON app.request_receipt FROM calc_app;
		GRANT SELECT (tenant_id, principal_id, idempotency_key, comparison_version,
			intent, response_version, http_status, response, accepted_at) ON app.request_receipt TO calc_app`)
	check(t, peer.Ping(ctx))
	if idempotency.CheckReplay(ctx, peer) == nil {
		t.Fatal("replay admitted without access to the operation column")
	}
	execSQL(t, observer, "GRANT SELECT ON app.request_receipt TO calc_app")
	check(t, idempotency.CheckReplay(ctx, peer))

	scope := idempotency.Scope{TenantID: uuid.NewString(), PrincipalID: uuid.NewString(), Operation: "reserve", Key: key}
	match := func(quantity int) idempotency.Match {
		return func(version int, raw json.RawMessage) (bool, error) {
			if version != 2 {
				return false, errors.New("unknown comparison version")
			}
			var intent struct{ Quantity int }
			err := json.Unmarshal(raw, &intent)
			return intent.Quantity == quantity, err
		}
	}
	candidate := idempotency.Receipt{
		ComparisonVersion: 2, Intent: json.RawMessage(`{"quantity":1}`),
		ResponseVersion: 3, HTTPStatus: 201, Response: json.RawMessage(`"accepted"`),
	}
	begin := func() pgx.Tx {
		tx, err := writer.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		check(t, err)
		t.Cleanup(func() { _ = postgres.Rollback(ctx, tx) })
		_, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate)
		check(t, err)
		if !inserted {
			t.Fatal("fresh reservation lost the election")
		}
		_, err = tx.Exec(ctx, "INSERT INTO app.effects VALUES (1)")
		check(t, err)
		return tx
	}
	check(t, postgres.Rollback(ctx, begin()))
	assertSQL(t, observer, "SELECT NOT EXISTS(TABLE app.effects) AND NOT EXISTS(TABLE app.request_receipt)")
	winner := begin()
	if _, err := idempotency.Lookup(ctx, peer, scope); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("uncommitted receipt visible to another replica")
	}
	type result struct {
		saved    idempotency.Receipt
		inserted bool
		err      error
	}
	compete := func(ctx context.Context, quantity int) <-chan result {
		done := make(chan result, 1)
		go func() {
			tx, err := peer.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				done <- result{err: err}
				return
			}
			defer func() { _ = postgres.Rollback(ctx, tx) }()
			attempt := candidate
			if quantity == 2 {
				attempt.Intent = json.RawMessage(`{"quantity":2}`)
			}
			attempt.Response = json.RawMessage(`"other"`)
			saved, inserted, err := idempotency.SaveTx(ctx, tx, scope, attempt)
			if err == nil && !inserted {
				saved, err = saved.Match(match(quantity))
			}
			done <- result{saved, inserted, err}
		}()
		return done
	}
	wait, cancel := context.WithCancel(ctx)
	defer cancel()
	equal, changed, canceled := compete(ctx, 1), compete(ctx, 2), compete(wait, 1)
	await(t, "three waits for the uncommitted receipt", func() bool {
		return verified(t, observer, `SELECT count(*)=3 FROM pg_locks WHERE NOT granted AND locktype='transactionid'`)
	})
	cancel()
	if got := <-canceled; !errors.Is(got.err, context.Canceled) || got.inserted || got.saved.Response != nil {
		t.Fatalf("canceled waiter got %+v", got)
	}
	gate.Hold()
	commit := make(chan error, 1)
	go func() { commit <- postgres.Commit(ctx, winner) }()
	gate.Wait(t)
	const once = `SELECT (SELECT count(*)=1 AND sum(quantity)=1 FROM app.effects)
		AND (SELECT count(*)=1 FROM app.request_receipt)`
	assertSQL(t, observer, once)
	gate.Drop()
	if err := <-commit; !errors.Is(err, postgres.ErrCommitUnknown) {
		t.Fatalf("lost COMMIT reply got %v", err)
	}
	accepted := func(got idempotency.Receipt) bool {
		return got.HTTPStatus == 201 && got.ResponseVersion == 3 && string(got.Response) == `"accepted"`
	}
	if got := <-equal; got.err != nil || got.inserted || !accepted(got.saved) {
		t.Fatalf("replay got %+v", got)
	}
	if got := <-changed; !errors.Is(got.err, idempotency.ErrMismatch) || got.inserted || got.saved.Response != nil {
		t.Fatalf("conflicting retry got %+v", got)
	}
	restarted, err := postgres.NewPool(ctx, "calc", pg.Config("calc_app"))
	check(t, err)
	defer restarted.Close()
	got, err := idempotency.Lookup(ctx, restarted, scope)
	check(t, err)
	got, err = got.Match(match(1))
	check(t, err)
	if !accepted(got) {
		t.Fatal("independent replica did not recover the stored result")
	}
	for _, other := range []idempotency.Scope{
		{TenantID: uuid.NewString(), PrincipalID: scope.PrincipalID, Operation: scope.Operation, Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: uuid.NewString(), Operation: scope.Operation, Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID, Operation: "release", Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID, Operation: scope.Operation, Key: nextKey},
	} {
		if _, err := idempotency.Lookup(ctx, restarted, other); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal("receipt escaped its authorized scope")
		}
	}
	assertSQL(t, observer, once)
}
