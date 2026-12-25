//go:build integration

package e2e_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"os"
	"testing"
	"time"
	"uuid"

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
	execSQL(t, observer, string(schema))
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

	scope := idempotency.Scope{TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Operation: "reserve", Key: key}
	match := func(quantity int) idempotency.Match {
		return func(version int, raw jsontext.Value) (bool, error) {
			if version != 2 {
				return false, errors.New("unknown comparison version")
			}
			var intent struct {
				Quantity int `json:"quantity"`
			}
			err := json.Unmarshal(raw, &intent)
			return intent.Quantity == quantity, err
		}
	}
	candidate := idempotency.Receipt{
		ComparisonVersion: 2, Intent: jsontext.Value(`{"quantity":1}`),
		ResponseVersion: 3, HTTPStatus: 201, Response: jsontext.Value(`"accepted"`),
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
				attempt.Intent = jsontext.Value(`{"quantity":2}`)
			}
			attempt.Response = jsontext.Value(`"other"`)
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
		{TenantID: uuid.New().String(), PrincipalID: scope.PrincipalID, Operation: scope.Operation, Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: uuid.New().String(), Operation: scope.Operation, Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID, Operation: "release", Key: scope.Key},
		{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID, Operation: scope.Operation, Key: nextKey},
	} {
		if _, err := idempotency.Lookup(ctx, restarted, other); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal("receipt escaped its authorized scope")
		}
	}
	assertSQL(t, observer, once)

	for _, tc := range []struct {
		name string
		mode pgx.QueryExecMode
	}{
		{"exec", pgx.QueryExecModeExec},
		{"simple_protocol", pgx.QueryExecModeSimpleProtocol},
	} {
		t.Run("query_exec_mode/"+tc.name, func(t *testing.T) {
			t.Parallel()
			subCtx, subStop := context.WithTimeout(t.Context(), 15*time.Second)
			defer subStop()
			cfg, err := pgx.ParseConfig(pg.DSN("calc_app"))
			check(t, err)
			cfg.DefaultQueryExecMode = tc.mode
			conn, err := pgx.ConnectConfig(subCtx, cfg)
			check(t, err)
			defer conn.Close(subCtx)

			modeScope := idempotency.Scope{
				TenantID:    uuid.New().String(),
				PrincipalID: uuid.New().String(),
				Operation:   "reserve",
				Key:         uuid.New().String(),
			}
			want := idempotency.Receipt{
				ComparisonVersion: 2,
				Intent:            jsontext.Value(`{"quantity":7}`),
				ResponseVersion:   3,
				HTTPStatus:        201,
				Response:          jsontext.Value(`{"status":"accepted"}`),
			}
			tx, err := conn.BeginTx(subCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			check(t, err)
			defer func() { _ = postgres.Rollback(subCtx, tx) }()
			saved, inserted, err := idempotency.SaveTx(subCtx, tx, modeScope, want)
			check(t, err)
			if !inserted || saved.HTTPStatus != 201 {
				t.Fatalf("SaveTx got inserted=%t receipt=%+v", inserted, saved)
			}
			check(t, postgres.Commit(subCtx, tx))

			got, err := idempotency.Lookup(subCtx, conn, modeScope)
			check(t, err)
			got, err = got.Match(match(7))
			check(t, err)
			var resp struct {
				Status string `json:"status"`
			}
			check(t, json.Unmarshal(got.Response, &resp))
			if got.ResponseVersion != 3 || got.HTTPStatus != 201 || resp.Status != "accepted" {
				t.Fatalf("Lookup returned %+v (status=%q)", got, resp.Status)
			}

			tx2, err := conn.BeginTx(subCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			check(t, err)
			defer func() { _ = postgres.Rollback(subCtx, tx2) }()
			attempt := want
			attempt.Response = jsontext.Value(`{"status":"other"}`)
			replayed, inserted, err := idempotency.SaveTx(subCtx, tx2, modeScope, attempt)
			check(t, err)
			if inserted {
				t.Fatal("duplicate SaveTx unexpectedly inserted")
			}
			replayed, err = replayed.Match(match(7))
			check(t, err)
			var replayedResp struct {
				Status string `json:"status"`
			}
			check(t, json.Unmarshal(replayed.Response, &replayedResp))
			if replayedResp.Status != "accepted" {
				t.Fatalf("replay returned %q, want accepted", replayedResp.Status)
			}
		})
	}
}
