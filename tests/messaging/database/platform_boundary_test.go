//go:build integration

package database_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs"
	jobenqueue "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

type followUp struct{ EventID string }

func (followUp) Kind() string { return "follow_up_v1" }

func TestPublicationDecisions(t *testing.T) {
	pg := pgtest.Start(t)
	schema := platformSchema(t, "outbox", "record", "schema.sql")
	pg.Provision(t, fixture+"/orders", "orders", "app,worker")
	pg.Provision(t, fixture+"/projection", "projection", "worker")

	for _, tc := range []struct {
		owner, writer, stream string
		subjects              []string
	}{
		{"orders", "orders_app", "ORDERS", []string{"orders.drafted.v1", "orders.amended.v1"}},
		{"projection", "projection_worker", "PROJECTIONS", []string{"projection.applied.v1"}},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			admin := connect(t, pg.AdminDSN(tc.owner))
			sql(t, admin, strings.NewReplacer("__APP__", tc.writer, "__OWNER__", tc.owner).Replace(schema))
			sql(t, admin, "CREATE TABLE app.accepted (id int PRIMARY KEY); GRANT SELECT, INSERT ON app.accepted TO "+tc.writer)
			writer := connect(t, pg.DSN(tc.writer))
			pool := openPool(t, pg, tc.owner+"_worker")
			inserter, err := jobenqueue.NewInserter()
			check(t, err)
			routes := outbox.Routes{}
			if routes.CheckAccess(ctx, pool) == nil {
				t.Fatal("empty routes admitted")
			}
			for _, subject := range tc.subjects {
				routes[event.Binding{Subject: subject, Source: "urn:" + tc.owner, Type: subject, Schema: "urn:test:v1"}] = tc.stream
			}
			check(t, routes.CheckAccess(ctx, pool))
			save := func(ctx context.Context, tx pgx.Tx) error {
				tag, err := tx.Exec(ctx, "INSERT INTO app.accepted VALUES (1) ON CONFLICT DO NOTHING")
				if err != nil || tag.RowsAffected() == 0 {
					return err
				}
				for binding := range routes {
					msg, err := binding.Encode(uuid.NewV7().String(), "1", 1, time.Now(), []byte{10, 1, 65})
					if err != nil {
						return err
					}
					if _, err := routes.Record(ctx, tx, inserter, msg); err != nil {
						return err
					}
				}
				return nil
			}
			record := func() error {
				return pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error { return save(ctx, tx) })
			}
			if tc.owner == "projection" {
				var samples map[string]event.Message
				check(t, json.Unmarshal(read(t, "../../compatibility/events/drafted.json"), &samples))
				d := inbox.Delivery{Message: samples["current"], LogicalConsumer: "project", Stream: "ORDERS", Generation: "g1", Sequence: 1}
				record = func() error {
					return inbox.Process(ctx, pool, d, func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
						id, err := event.Parse(d.Message)
						if err != nil {
							return err
						}
						return inbox.ApplyTx(work, tx, d, id, func(work context.Context, tx pgx.Tx) error {
							if _, err := inserter.InsertTx(work, tx, followUp{EventID: id.ID}, nil); err != nil {
								return err
							}
							return save(work, tx)
						})
					})
				}
			}
			func() {
				sql(t, admin, "REVOKE INSERT (binding) ON app.outbox_publication FROM "+tc.writer)
				defer sqlCleanup(t, admin, "GRANT INSERT (binding) ON app.outbox_publication TO "+tc.writer)
				if record() == nil {
					t.Fatal("publication without permission committed")
				}
				assertSQL(t, ctx, admin, "SELECT NOT EXISTS(TABLE app.accepted) AND NOT EXISTS(TABLE app.river_job) AND NOT EXISTS(TABLE app.outbox_publication)")
			}()
			check(t, record())
			check(t, record())
			if tc.owner == "projection" {
				assertSQL(t, ctx, admin, "SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.river_job WHERE kind='follow_up_v1')")
			}
			assertSQL(t, ctx, admin, `SELECT (SELECT count(*)=1 FROM app.accepted) AND
				(SELECT count(*)=$1 FROM app.outbox_publication) AND
				(SELECT count(*)=$1 FROM app.river_job WHERE queue='publish')`, len(routes))
			verifyPublicationAuthorization(t, ctx, admin, pool, routes)
			func() {
				sql(t, admin, "REVOKE SELECT (binding) ON app.outbox_publication FROM "+tc.owner+"_worker")
				defer sqlCleanup(t, admin, "GRANT SELECT (binding) ON app.outbox_publication TO "+tc.owner+"_worker")
				if routes.CheckAccess(ctx, pool) == nil {
					t.Fatal("missing authorization grant accepted")
				}
			}()
			check(t, routes.CheckAccess(ctx, pool))

			type published struct {
				stream, subject string
				data            []byte
				seq             uint64
			}
			var mu sync.Mutex
			var nextSeq uint64
			sent := map[string]published{}
			registry := jobs.NewRegistry()
			if tc.owner == "projection" {
				jobs.RegisterMaintenance[followUp](registry)
			}
			jobs.Register(registry, outbox.Queue, 1, &relay.Worker{
				Authorize: func(ctx context.Context, id int64, pub outbox.PublishEventV1) error {
					return routes.Authorize(ctx, pool, id, pub)
				},
				Publish: func(_ context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
					mu.Lock()
					defer mu.Unlock()
					nextSeq++
					sent[msg.Header.Get("ce-id")] = published{stream, msg.Subject, bytes.Clone(msg.Data), nextSeq}
					return &js.PubAck{Stream: stream, Sequence: nextSeq}, nil
				},
			})
			run, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- jobs.Run(run, pool, registry) }()
			stopWorker := sync.OnceFunc(func() {
				stop()
				check(t, <-done)
			})
			defer stopWorker()
			pgtest.AwaitSQL(t, admin, 15*time.Second, 25*time.Millisecond,
				"SELECT count(*)=$1 FROM app.river_job WHERE queue='publish' AND state='completed'", len(routes))
			stopWorker()

			rows, err := admin.Query(ctx, `SELECT args,(metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE queue='publish'`)
			check(t, err)
			type confirmation struct {
				Publication outbox.PublishEventV1
				Sequence    uint64
			}
			confirmations, err := pgx.CollectRows(rows, pgx.RowToStructByPos[confirmation])
			check(t, err)
			if len(confirmations) != len(routes) {
				t.Fatalf("got %d publication confirmations for %d routes", len(confirmations), len(routes))
			}
			for _, c := range confirmations {
				msg, err := c.Publication.Message()
				check(t, err)
				got, ok := sent[c.Publication.EventID]
				if !ok || c.Sequence == 0 || c.Sequence != got.seq || got.stream != tc.stream ||
					got.subject != msg.Subject || !bytes.Equal(got.data, msg.Data) {
					t.Fatalf("job confirmation %+v differs from published record %+v", c, got)
				}
			}
		})
	}
}

func verifyPublicationAuthorization(t *testing.T, ctx context.Context, db *pgx.Conn, pool *pgxpool.Pool, routes outbox.Routes) {
	t.Helper()
	var id int64
	var pub outbox.PublishEventV1
	check(t, db.QueryRow(ctx, "SELECT id,args FROM app.river_job WHERE queue='publish' ORDER BY id LIMIT 1").Scan(&id, &pub))
	check(t, routes.Authorize(ctx, pool, id, pub))
	denyAuth := func(job int64) {
		t.Helper()
		if !errors.Is(routes.Authorize(ctx, pool, job, pub), outbox.ErrInvalid) {
			t.Fatal("unbound publication accepted")
		}
	}
	denyAuth(id + 100)
	msg, err := pub.Message()
	check(t, err)
	identity, err := event.Parse(msg)
	check(t, err)
	key := event.Binding{Subject: identity.Subject, Source: identity.Source, Type: identity.Type, Schema: identity.Schema}
	routes[key] = "OTHER"
	denyAuth(id)
	routes[key] = pub.Destination
	tag, err := db.Exec(ctx, "DELETE FROM app.outbox_publication WHERE job_id=$1", id)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("missing publication")
	}
	denyAuth(id)
	hash := pub.Binding()
	_, err = db.Exec(ctx, "INSERT INTO app.outbox_publication VALUES ($1,gen_random_uuid(),$2)", id, hash[:])
	check(t, err)
	denyAuth(id)
	_, err = db.Exec(ctx, "UPDATE app.outbox_publication SET event_id=$2,binding=$3 WHERE job_id=$1", id, pub.EventID, make([]byte, 32))
	check(t, err)
	denyAuth(id)
	_, err = db.Exec(ctx, "UPDATE app.outbox_publication SET binding=$2 WHERE job_id=$1", id, hash[:])
	check(t, err)
	check(t, routes.Authorize(ctx, pool, id, pub))
}

func TestReceiptReplay(t *testing.T) {
	pg := pgtest.Start(t)
	pg.Prepare(t, "calc", "app")
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	observer := connect(t, pg.AdminDSN("calc"))
	sql(t, observer, platformSchema(t, "idempotency", "schema.sql"))
	sql(t, observer, `CREATE TABLE app.effects (quantity integer NOT NULL); GRANT INSERT ON app.effects TO calc_app`)
	gate := pg.Gate(t, "calc_app")
	defer gate.Drop()
	writer, err := postgres.NewPool(ctx, "calc", gate.Config)
	check(t, err)
	t.Cleanup(writer.Close)
	peer, err := pgxpool.New(ctx, pg.DSN("calc_app"))
	check(t, err)
	t.Cleanup(peer.Close)
	check(t, idempotency.CheckReplay(ctx, peer))
	func() {
		sql(t, observer, `REVOKE SELECT ON app.request_receipt FROM calc_app;
			GRANT SELECT (tenant_id, principal_id, idempotency_key, comparison_version,
				intent, response_version, http_status, response, accepted_at) ON app.request_receipt TO calc_app`)
		defer sqlCleanup(t, observer, "GRANT SELECT ON app.request_receipt TO calc_app")
		check(t, peer.Ping(ctx))
		if idempotency.CheckReplay(ctx, peer) == nil {
			t.Fatal("replay admitted without access to the operation column")
		}
	}()
	check(t, idempotency.CheckReplay(ctx, peer))

	scope := idempotency.Scope{TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Operation: "reserve", Key: uuid.New().String()}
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
		committed := false
		defer func() {
			if !committed {
				_ = postgres.Rollback(ctx, tx)
			}
		}()
		_, inserted, err := idempotency.SaveTx(ctx, tx, scope, candidate)
		check(t, err)
		if !inserted {
			t.Fatal("fresh reservation lost the election")
		}
		_, err = tx.Exec(ctx, "INSERT INTO app.effects VALUES (1)")
		check(t, err)
		committed = true
		return tx
	}
	check(t, postgres.Rollback(ctx, begin()))
	assertSQL(t, ctx, observer, "SELECT NOT EXISTS(TABLE app.effects) AND NOT EXISTS(TABLE app.request_receipt)")
	winner := begin()
	defer func() { _ = postgres.Rollback(ctx, winner) }()
	if _, err := idempotency.Lookup(ctx, peer, scope); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatal("uncommitted receipt visible to another replica")
	}
	type result struct {
		saved    idempotency.Receipt
		inserted bool
		err      error
	}
	competeCtx, cancelCompete := context.WithCancel(ctx)
	var competeWG sync.WaitGroup
	defer func() {
		cancelCompete()
		competeWG.Wait()
	}()
	compete := func(runCtx context.Context, quantity int) <-chan result {
		done := make(chan result, 1)
		competeWG.Go(func() {
			tx, err := peer.BeginTx(runCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
			if err != nil {
				done <- result{err: err}
				return
			}
			defer func() { _ = postgres.Rollback(runCtx, tx) }()
			attempt := candidate
			if quantity == 2 {
				attempt.Intent = jsontext.Value(`{"quantity":2}`)
			}
			attempt.Response = jsontext.Value(`"other"`)
			saved, inserted, err := idempotency.SaveTx(runCtx, tx, scope, attempt)
			if err == nil && !inserted {
				saved, err = saved.Match(match(quantity))
			}
			done <- result{saved, inserted, err}
		})
		return done
	}
	wait, cancel := context.WithCancel(competeCtx)
	defer cancel()
	equal, changed, canceled := compete(competeCtx, 1), compete(competeCtx, 2), compete(wait, 1)
	pgtest.AwaitSQL(t, observer, 10*time.Second, 10*time.Millisecond,
		`SELECT count(*)=3 FROM pg_locks WHERE NOT granted AND locktype='transactionid'`)
	cancel()
	if got := <-canceled; !errors.Is(got.err, context.Canceled) || got.inserted || got.saved.Response != nil {
		t.Fatalf("canceled waiter got %+v", got)
	}
	gate.Hold()
	commitCtx, cancelCommit := context.WithCancel(ctx)
	commit := make(chan error, 1)
	var commitWG sync.WaitGroup
	commitWG.Go(func() { commit <- postgres.Commit(commitCtx, winner) })
	defer func() {
		cancelCommit()
		gate.Drop()
		commitWG.Wait()
	}()
	gate.Wait(t)
	const once = `SELECT (SELECT count(*)=1 AND sum(quantity)=1 FROM app.effects)
		AND (SELECT count(*)=1 FROM app.request_receipt)`
	assertSQL(t, ctx, observer, once)
	gate.Drop()
	if err := <-commit; !errors.Is(err, postgres.ErrCommitUnknown) {
		t.Fatalf("lost COMMIT reply got %v", err)
	}
	commitWG.Wait()
	accepted := func(got idempotency.Receipt) bool {
		return got.HTTPStatus == 201 && got.ResponseVersion == 3 && string(got.Response) == `"accepted"`
	}
	if got := <-equal; got.err != nil || got.inserted || !accepted(got.saved) {
		t.Fatalf("replay got %+v", got)
	}
	if got := <-changed; !errors.Is(got.err, idempotency.ErrMismatch) || got.inserted || got.saved.Response != nil {
		t.Fatalf("conflicting retry got %+v", got)
	}
	restarted := openPool(t, pg, "calc_app")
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
		{TenantID: scope.TenantID, PrincipalID: scope.PrincipalID, Operation: scope.Operation, Key: uuid.New().String()},
	} {
		if _, err := idempotency.Lookup(ctx, restarted, other); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal("receipt escaped its authorized scope")
		}
	}
	assertSQL(t, ctx, observer, once)

	for _, tc := range []struct {
		name string
		mode pgx.QueryExecMode
	}{
		{"exec", pgx.QueryExecModeExec},
		{"simple_protocol", pgx.QueryExecModeSimpleProtocol},
	} {
		t.Run("query_exec_mode/"+tc.name, func(t *testing.T) {
			subCtx, subStop := context.WithTimeout(t.Context(), 15*time.Second)
			defer subStop()
			cfg, err := pgx.ParseConfig(pg.DSN("calc_app"))
			check(t, err)
			cfg.DefaultQueryExecMode = tc.mode
			conn, err := pgx.ConnectConfig(subCtx, cfg)
			check(t, err)
			defer func() {
				cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(subCtx), 5*time.Second)
				defer cleanCancel()
				_ = conn.Close(cleanCtx)
			}()

			modeScope := idempotency.Scope{TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Operation: "reserve", Key: uuid.New().String()}
			want := idempotency.Receipt{
				ComparisonVersion: 2, Intent: jsontext.Value(`{"quantity":7}`),
				ResponseVersion: 3, HTTPStatus: 201, Response: jsontext.Value(`{"status":"accepted"}`),
			}
			var saved idempotency.Receipt
			var inserted bool
			check(t, pgx.BeginFunc(subCtx, conn, func(tx pgx.Tx) error {
				var err error
				saved, inserted, err = idempotency.SaveTx(subCtx, tx, modeScope, want)
				return err
			}))
			if !inserted || saved.HTTPStatus != 201 {
				t.Fatalf("SaveTx got inserted=%t receipt=%+v", inserted, saved)
			}
			expectAccepted := func(r idempotency.Receipt) {
				t.Helper()
				matched, err := r.Match(match(7))
				check(t, err)
				var resp struct {
					Status string `json:"status"`
				}
				check(t, json.Unmarshal(matched.Response, &resp))
				if matched.ResponseVersion != 3 || matched.HTTPStatus != 201 || resp.Status != "accepted" {
					t.Fatalf("receipt returned %+v (status=%q)", matched, resp.Status)
				}
			}
			found, err := idempotency.Lookup(subCtx, conn, modeScope)
			check(t, err)
			expectAccepted(found)

			attempt := want
			attempt.Response = jsontext.Value(`{"status":"other"}`)
			var replayed idempotency.Receipt
			check(t, pgx.BeginFunc(subCtx, conn, func(tx pgx.Tx) error {
				var err error
				replayed, inserted, err = idempotency.SaveTx(subCtx, tx, modeScope, attempt)
				return err
			}))
			if inserted {
				t.Fatal("duplicate SaveTx unexpectedly inserted")
			}
			expectAccepted(replayed)
		})
	}
}
