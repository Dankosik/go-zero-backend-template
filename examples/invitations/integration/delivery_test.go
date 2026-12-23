//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/invitations/events/audit"
	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/examples/invitations/events/worker"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func expect(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("expected %s", sql)
	}
}

func connect(t *testing.T, server *broker.Server, role string) *jetstream.Client {
	t.Helper()
	client, err := jetstream.Open(t.Context(), server.Config(role))
	check(t, err)
	t.Cleanup(client.Conn.Close)
	return client
}

const invitation = "019ff8c0-7248-795e-8260-53bec31e66a1"

func TestInvitationDelivery(t *testing.T) {
	db := pgtest.Start(t)
	provisionDelivery(t, db, "../events")
	dir := t.TempDir()
	const auditRoot = "../../messaging/audit"
	check(t, os.CopyFS(dir, os.DirFS(auditRoot+"/migrations")))
	const extra = "/00004_invitations.sql"
	migration, err := os.ReadFile("../events/audit" + extra)
	check(t, err)
	check(t, os.WriteFile(dir+extra, migration, 0o600))
	db.Prepare(t, "audit", "worker")
	_, err = migrate.Run(t.Context(), migrate.Options{
		Owner: "audit", Roles: []string{"worker"}, Dir: dir,
		VerifyFile: auditRoot + "/verify.sql", Config: db.Config("audit_migrator"),
	})
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, db.AdminDSN("invitations"))
	check(t, err)
	defer admin.Close(ctx)
	verify, err := os.ReadFile("../events/verify.sql")
	check(t, err)
	expect(t, admin, string(verify))
	writer, err := pgx.Connect(ctx, db.DSN("invitations_app"))
	check(t, err)
	defer writer.Close(ctx)
	record, err := producer.New()
	check(t, err)
	check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error { return record(ctx, tx, invitation) }))
	var pub outbox.PublishEventV1
	check(t, admin.QueryRow(ctx, "SELECT args FROM app.river_job WHERE queue='publish' AND state='available'").Scan(&pub))
	msg, err := pub.Message()
	check(t, err)
	if !bytes.Equal(msg.Data, append([]byte{10, 36}, invitation...)) || pub.Destination != "INVITATIONS" || msg.Subject != "invitations.created.v1" {
		t.Fatal("expected only the invitation ID on the agreed route")
	}

	pool, err := postgres.NewWorkerPool(ctx, "invitations", db.Config("invitations_worker"))
	check(t, err)
	defer pool.Close()
	server := broker.StartInvitations(t)
	publisher := connect(t, server, broker.Publisher)
	stream, err := connect(t, server, broker.Recovery).JS.Stream(ctx, "INVITATIONS")
	check(t, err)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := admin.Exec(ctx, sql, args...)
		check(t, err)
	}
	exec("REVOKE SELECT (binding) ON app.outbox_publication FROM invitations_worker")
	var valid bool
	check(t, admin.QueryRow(ctx, string(verify)).Scan(&valid))
	if valid {
		t.Fatal("schema verification accepted missing grant")
	}
	if err := worker.Run(ctx, pool, publisher.Publish); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("worker startup on missing grant: %v", err)
	}
	exec("GRANT SELECT (binding) ON app.outbox_publication TO invitations_worker")
	var binding []byte
	check(t, admin.QueryRow(ctx, "SELECT binding FROM app.outbox_publication WHERE event_id=$1", pub.EventID).Scan(&binding))
	exec("UPDATE app.outbox_publication SET binding=$1", make([]byte, 32))
	runUntil := func(state string) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- worker.Run(run, pool, func(work context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
				if dst != pub.Destination || m.Subject != msg.Subject || m.Header.Get("ce-id") != pub.EventID || m.Header.Get("Nats-Msg-Id") != pub.EventID || !bytes.Equal(m.Data, msg.Data) {
					t.Error("relay changed the publication before sending")
				}
				return publisher.Publish(work, dst, m)
			})
		}()
		defer func() { stop(); check(t, <-done) }()
		for {
			var ready bool
			check(t, admin.QueryRow(ctx, "SELECT state=$1 FROM app.river_job", state).Scan(&ready))
			if ready {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	runUntil("retryable")
	var denied int
	check(t, admin.QueryRow(ctx, "SELECT attempt FROM app.river_job").Scan(&denied))
	expect(t, admin, "SELECT errors[1]->>'error'='publication_not_authorized' FROM app.river_job")
	info, err := stream.Info(ctx)
	check(t, err)
	if info.State.Msgs != 0 {
		t.Fatal("relay sent an unauthorized event")
	}
	exec("UPDATE app.outbox_publication SET binding=$1", binding)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now()")

	run, interrupt := context.WithCancel(ctx)
	defer interrupt()
	check(t, worker.Run(run, pool, func(work context.Context, dst string, m *nats.Msg) (*js.PubAck, error) {
		ack, err := publisher.Publish(work, dst, m)
		if err != nil {
			return nil, err
		}
		if ack.Stream != "INVITATIONS" || ack.Sequence != 1 {
			t.Errorf("unexpected confirmation %+v", ack)
		}
		interrupt()
		<-work.Done()
		return nil, work.Err()
	}))
	expect(t, admin, "SELECT attempt=$1 AND state IN ('available','retryable','scheduled') AND finalized_at IS NULL AND NOT metadata ? 'publication' FROM app.river_job", denied+1)
	exec("UPDATE app.river_job SET state='available', scheduled_at=now()")
	runUntil("completed")
	var seq uint64
	check(t, admin.QueryRow(ctx, "SELECT (metadata->'publication'->>'sequence')::bigint FROM app.river_job WHERE attempt=$1 AND metadata->'publication'->>'stream'='INVITATIONS'", denied+2).Scan(&seq))
	for _, n := range []uint64{1, seq} {
		saved, err := stream.GetMsg(ctx, n)
		check(t, err)
		if saved.Subject != msg.Subject || saved.Header.Get("ce-id") != pub.EventID || !bytes.Equal(saved.Data, msg.Data) {
			t.Fatal("replacement changed the publication")
		}
	}
	verifyAudit(t, ctx, db, server, publisher, pub.EventID, seq)
}

func verifyAudit(t *testing.T, ctx context.Context, db *pgtest.Cluster, server *broker.Server, publisher *jetstream.Client, id string, last uint64) {
	admin, err := pgx.Connect(ctx, db.AdminDSN("audit"))
	check(t, err)
	defer admin.Close(ctx)
	pool, err := postgres.NewWorkerPool(ctx, "audit", db.Config("audit_worker"))
	check(t, err)
	defer pool.Close()
	runner, err := inbox.NewSubscriber(ctx, pool)
	check(t, err)
	bind := func() (*jetstream.Client, js.Consumer) {
		client := connect(t, server, broker.Subscriber)
		sub, err := client.Bind(ctx, jetstream.ConsumerSpec{Stream: "INVITATIONS", Durable: "AUDIT_INVITATION_CREATED", Subject: "invitations.created.v1", HandlerBudget: inbox.HandlerBudget})
		check(t, err)
		return client, sub
	}
	client, sub := bind()
	batch, err := sub.Fetch(1, js.FetchMaxBytes(sub.CachedInfo().Config.MaxRequestMaxBytes), js.FetchMaxWait(time.Second))
	check(t, err)
	first := <-batch.Messages()
	if first == nil {
		t.Fatalf("missing first delivery: %v", batch.Error())
	}
	md, err := first.Metadata()
	check(t, err)
	d := inbox.Delivery{
		LogicalConsumer: "audit", Generation: "g1", Stream: md.Stream, Sequence: md.Sequence.Stream,
		Message: event.Message{Subject: first.Subject(), Header: first.Headers(), Data: first.Data()},
	}
	_, err = admin.Exec(ctx, "REVOKE INSERT ON app.invitation_created FROM audit_worker")
	check(t, err)
	if inbox.Process(ctx, pool, d, audit.Apply) == nil {
		t.Fatal("missing audit effect committed")
	}
	expect(t, admin, "SELECT NOT EXISTS(TABLE app.inbox) AND NOT EXISTS(TABLE app.invitation_created)")
	_, err = admin.Exec(ctx, "GRANT INSERT ON app.invitation_created TO audit_worker")
	check(t, err)
	check(t, inbox.Process(ctx, pool, d, audit.Apply))
	client.Conn.Close()
	const oneEffect = "SELECT (SELECT count(*)=1 FROM app.inbox) AND count(*)=1 AND bool_and(event_id=$1 AND invitation_id=$2) FROM app.invitation_created"
	expect(t, admin, oneEffect, id, invitation)

	_, sub = bind()
	info, err := sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 1 || info.AckFloor.Stream != 0 {
		t.Fatal("missing unacknowledged delivery")
	}
	consume := func(seq uint64) {
		t.Helper()
		run, stop := context.WithTimeout(ctx, 8*time.Second)
		defer stop()
		check(t, runner.Run(run, sub, "audit", "g1", func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
			if d.Sequence == seq {
				stop()
			}
			return audit.Apply(work, tx, d)
		}))
	}
	consume(d.Sequence)
	info, err = sub.Info(ctx)
	check(t, err)
	if info.NumAckPending != 0 || info.NumPending != 0 || info.AckFloor.Stream != last || info.Delivered.Consumer != last+1 {
		t.Fatalf("redelivery not acknowledged: %+v", info)
	}
	expect(t, admin, oneEffect, id, invitation)
	expect(t, admin, "SELECT NOT EXISTS(TABLE app.inbox_quarantine)")

	const other = "019ff8c0-7248-795e-8260-53bec31e66a2"
	data := append([]byte{10, 36}, other...)
	d.Message.Header["ce-subject"] = []string{other}
	ack, err := publisher.Publish(ctx, "INVITATIONS", &nats.Msg{Subject: d.Message.Subject, Header: d.Message.Header, Data: data})
	check(t, err)
	if ack.Duplicate {
		t.Fatal("conflict suppressed by broker")
	}
	consume(ack.Sequence)
	expect(t, admin, "SELECT count(*)=1 FROM app.inbox_quarantine WHERE event_id=$1 AND failure_code='conflict' AND stream_sequence=$2 AND original_payload=$3", id, ack.Sequence, data)
	expect(t, admin, oneEffect, id, invitation)

	unsupportedID, err := uuid.NewV7()
	check(t, err)
	v2 := contract.Created
	v2.Type = "example.invitations.created.v2"
	v2Msg, err := v2.Encode(unsupportedID.String(), other, 1, time.Now(), data)
	check(t, err)
	v2Ack, err := publisher.Publish(ctx, contract.Stream, &nats.Msg{Subject: v2Msg.Subject, Header: v2Msg.Header, Data: v2Msg.Data})
	check(t, err)
	consume(v2Ack.Sequence)
	expect(t, admin, "SELECT count(*)=1 FROM app.inbox_quarantine WHERE event_id=$1 AND failure_code='incompatible' AND stream_sequence=$2", unsupportedID.String(), v2Ack.Sequence)
	expect(t, admin, oneEffect, id, invitation)
}
