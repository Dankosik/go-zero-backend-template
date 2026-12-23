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

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/outbox/repair"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

type followUp struct{ EventID string }

func (followUp) Kind() string { return "follow_up_v1" }

func TestPublicationDecisions(t *testing.T) {
	l := &lab{pg: pgtest.Start(t)}
	schema, err := os.ReadFile("../../internal/platform/outbox/record/schema.sql")
	check(t, err)
	l.pg.Provision(t, shopRoot+"/orders", "orders", "app,worker")
	l.pg.Provision(t, shopRoot+"/projection", "projection", "worker")

	for _, tc := range []struct {
		owner, writer, stream, sender, reader string
		subjects                              []string
	}{
		{"orders", "orders_app", "ORDERS", broker.Publisher, broker.Recovery, []string{"orders.drafted.v1", "orders.amended.v1"}},
		{"projection", "projection_worker", "PROJECTIONS", broker.ProjectionPublisher, broker.ProjectionRecovery, []string{"projection.applied.v1"}},
	} {
		t.Run(tc.owner, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			admin := l.admin(t, tc.owner)
			execSQL(t, admin, strings.NewReplacer("__APP__", tc.writer, "__OWNER__", tc.owner).Replace(string(schema)))
			execSQL(t, admin, "CREATE TABLE app.accepted (id int PRIMARY KEY); GRANT SELECT, INSERT ON app.accepted TO "+tc.writer)
			writer, err := pgx.Connect(ctx, l.pg.DSN(tc.writer))
			check(t, err)
			defer writer.Close(ctx)
			pool, err := postgres.NewWorkerPool(ctx, tc.owner, l.pg.Config(tc.owner+"_worker"))
			check(t, err)
			defer pool.Close()
			inserter, err := enqueue.NewInserter()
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
					id, err := uuid.NewV7()
					if err != nil {
						return err
					}
					msg, err := binding.Encode(id.String(), "1", 1, time.Now(), []byte{10, 1, 65})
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
				raw, err := os.ReadFile("../compatibility/events/drafted.json")
				check(t, err)
				var samples map[string]event.Message
				check(t, json.Unmarshal(raw, &samples))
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
			execSQL(t, admin, "REVOKE INSERT (binding) ON app.outbox_publication FROM "+tc.writer)
			if record() == nil {
				t.Fatal("publication without permission committed")
			}
			assertSQL(t, admin, "SELECT NOT EXISTS(TABLE app.accepted) AND NOT EXISTS(TABLE app.river_job) AND NOT EXISTS(TABLE app.outbox_publication)")
			execSQL(t, admin, "GRANT INSERT (binding) ON app.outbox_publication TO "+tc.writer)
			check(t, record())
			check(t, record())
			if tc.owner == "projection" {
				assertSQL(t, admin, "SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.river_job WHERE kind='follow_up_v1')")
			}
			assertSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.accepted) AND
				(SELECT count(*)=$1 FROM app.outbox_publication) AND
				(SELECT count(*)=$1 FROM app.river_job WHERE queue='publish')`, len(routes))
			verifyPublicationAuthorization(t, admin, pool, routes)
			execSQL(t, admin, "REVOKE SELECT (binding) ON app.outbox_publication FROM "+tc.owner+"_worker")
			if routes.CheckAccess(ctx, pool) == nil {
				t.Fatal("missing authorization grant accepted")
			}
			execSQL(t, admin, "GRANT SELECT (binding) ON app.outbox_publication TO "+tc.owner+"_worker")
			check(t, routes.CheckAccess(ctx, pool))

			l.broker = broker.StartProjection(t)
			publisher := l.connect(t, tc.sender)
			reader := l.connect(t, tc.reader)
			registry := jobs.NewRegistry()
			if tc.owner == "projection" {
				jobs.RegisterMaintenance[followUp](registry)
			}
			jobs.Register(registry, outbox.Queue, 1, &relay.Worker{
				Authorize: func(ctx context.Context, id int64, pub outbox.PublishEventV1) error {
					return routes.Authorize(ctx, pool, id, pub)
				},
				Publish: publisher.Publish,
			})
			run, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- jobs.Run(run, pool, registry) }()
			defer func() { stop(); check(t, <-done) }()
			await(t, "all publication confirmations", func() bool {
				return verified(t, admin, "SELECT count(*)=$1 FROM app.river_job WHERE queue='publish' AND state='completed'", len(routes))
			})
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
				evidence, err := repair.Inspect(ctx, reader.JS, c.Publication)
				check(t, err)
				if c.Sequence == 0 || c.Sequence != evidence.Accepted {
					t.Fatal("job confirmation differs from retained event")
				}
			}
		})
	}
}

func verifyPublicationAuthorization(t *testing.T, db *pgx.Conn, pool *pgxpool.Pool, routes outbox.Routes) {
	t.Helper()
	ctx := t.Context()
	var id int64
	var pub outbox.PublishEventV1
	check(t, db.QueryRow(ctx, "SELECT id,args FROM app.river_job WHERE queue='publish' ORDER BY id LIMIT 1").Scan(&id, &pub))
	check(t, routes.Authorize(ctx, pool, id, pub))
	deny := func(job int64) {
		t.Helper()
		if !errors.Is(routes.Authorize(ctx, pool, job, pub), outbox.ErrInvalid) {
			t.Fatal("unbound publication accepted")
		}
	}
	deny(id + 100)
	msg, err := pub.Message()
	check(t, err)
	identity, err := event.Parse(msg)
	check(t, err)
	key := event.Binding{Subject: identity.Subject, Source: identity.Source, Type: identity.Type, Schema: identity.Schema}
	routes[key] = "OTHER"
	deny(id)
	routes[key] = pub.Destination
	tx, err := db.Exec(ctx, "DELETE FROM app.outbox_publication WHERE job_id=$1", id)
	check(t, err)
	if tx.RowsAffected() != 1 {
		t.Fatal("missing publication")
	}
	deny(id)
	hash := pub.Binding()
	_, err = db.Exec(ctx, "INSERT INTO app.outbox_publication VALUES ($1,gen_random_uuid(),$2)", id, hash[:])
	check(t, err)
	deny(id)
	_, err = db.Exec(ctx, "UPDATE app.outbox_publication SET event_id=$2,binding=$3 WHERE job_id=$1", id, pub.EventID, make([]byte, 32))
	check(t, err)
	deny(id)
	_, err = db.Exec(ctx, "UPDATE app.outbox_publication SET binding=$2 WHERE job_id=$1", id, hash[:])
	check(t, err)
	check(t, routes.Authorize(ctx, pool, id, pub))
}
