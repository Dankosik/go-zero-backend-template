//go:build messaging

package resilience_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox"
	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/internal/platform/inbox/redrive"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/outbox"
	audit "example.com/backend/tests/adoption/testdata/messaging/services/audit/rehearsal"
	"example.com/backend/tests/fixtures/pgtest"
)

const messagingOwners = "../adoption/testdata/messaging"

func recoveryPool(t *testing.T, db *pgtest.Cluster, login string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), db.DSN(login))
	restoreCheck(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func subscription(generation string) reconcile.Subscription {
	return reconcile.Subscription{LogicalConsumer: auditSubscriber, Stream: draftStream, Generation: generation, Filter: draftSubject, Durable: auditDurable}
}

func delivery(msg event.Message, generation string, sequence uint64) inbox.Delivery {
	return inbox.Delivery{LogicalConsumer: auditSubscriber, Stream: draftStream, Generation: generation, Sequence: sequence, Message: msg}
}

func replay(t *testing.T, pool *pgxpool.Pool, consumer js.Consumer, generation string, sequence uint64) {
	t.Helper()
	msg := pullAt(t, consumer, sequence, 1)
	d := delivery(event.Message{Subject: msg.Subject(), Header: msg.Headers(), Data: msg.Data()}, generation, sequence)
	restoreCheck(t, inbox.Process(t.Context(), pool, d, audit.Apply))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	restoreCheck(t, msg.DoubleAck(ctx))
}

func applied(t *testing.T, pool *pgxpool.Pool, publication outbox.PublishEventV1) bool {
	t.Helper()
	msg, err := publication.Message()
	restoreCheck(t, err)
	var match bool
	restoreCheck(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		var err error
		match, err = audit.Match(t.Context(), tx, inbox.Delivery{LogicalConsumer: auditSubscriber, Message: msg})
		return err
	}))
	return match
}

func captureAndRepair(t *testing.T, b *isolatedBroker, pool *pgxpool.Pool, pub outbox.PublishEventV1) {
	t.Helper()
	ctx := t.Context()
	report, err := subscription("original").Scan(ctx, pool, b, 0)
	restoreCheck(t, err)
	if report.Captured != 1 || report.Advisories != 0 || report.OpenRanges != 0 || applied(t, pool, pub) {
		t.Fatalf("unexpected recovery evidence before redrive: %+v", report)
	}
	var caseID string
	restoreCheck(t, pool.QueryRow(ctx, `SELECT quarantine_id::text FROM app.inbox_quarantine
        WHERE logical_consumer=$1 AND event_id=$2 AND payload_sha256=$3 AND stream_generation='original'
          AND stream_sequence=1 AND resolution_state='investigating'`, auditSubscriber, pub.EventID, pub.PayloadSHA256).Scan(&caseID))
	approval := redrive.Approval{ID: uuid.NewString(), CaseID: caseID, Consumer: auditSubscriber, Actor: "audit-owner",
		Action: "redrive", Reason: "Recovered missing delivery from retained history", Budget: 1}
	repaired, err := redrive.Run(ctx, pool, approval, redrive.Handler{Apply: audit.Apply, Match: audit.Match})
	restoreCheck(t, err)
	if repaired.State != "resolved_redriven" || !applied(t, pool, pub) {
		t.Fatal("missing audit outcome after redrive")
	}
}

func republish(t *testing.T, b *isolatedBroker, pub outbox.PublishEventV1, want uint64) {
	t.Helper()
	msg, err := pub.Message()
	restoreCheck(t, err)
	client := jetstream.Client{JS: b}
	ack, err := client.Publish(t.Context(), pub.Destination, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
	restoreCheck(t, err)
	if ack.Duplicate || ack.Sequence != want {
		t.Fatalf("wanted distinct publication at %d, received %+v", want, ack)
	}
	assertOriginal(t, b, pub, want)
}

func assertOriginal(t *testing.T, b *isolatedBroker, pub outbox.PublishEventV1, sequence uint64) {
	t.Helper()
	stream, err := b.Stream(t.Context(), pub.Destination)
	restoreCheck(t, err)
	raw, err := stream.GetMsg(t.Context(), sequence)
	restoreCheck(t, err)
	msg, err := pub.Message()
	restoreCheck(t, err)
	expected, err := event.Parse(msg)
	restoreCheck(t, err)
	got, err := event.Parse(event.Message{Subject: raw.Subject, Header: raw.Header, Data: raw.Data})
	restoreCheck(t, err)
	if got != expected || !bytes.Equal(raw.Data, msg.Data) {
		t.Fatalf("different message at sequence %d", sequence)
	}
}

func TestReplicatedDelivery(t *testing.T) {
	db := pgtest.Start(t)
	db.Provision(t, messagingOwners, "audit", "worker")
	pool := recoveryPool(t, db, "audit_worker")
	original, err := os.ReadFile("../compatibility/jobs/publish_event_v1.json")
	restoreCheck(t, err)
	var pub outbox.PublishEventV1
	restoreCheck(t, json.Unmarshal(original, &pub))
	b := startIsolatedBroker(t, 3)
	stream := b.provision(t, draftStream, draftSubject)
	advisories := b.provision(t, "JS_ADVISORIES", "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES."+draftStream+"."+auditDurable)
	consumer := auditPull(t, stream, auditDurable, 1, 750*time.Millisecond)
	restoreCheck(t, subscription("original").Register(t.Context(), pool, b, 1, 0))
	republish(t, b, pub, 1)
	pullAt(t, consumer, 1, 1)
	cluster := replicated(t, stream, consumer)
	leader := b.nodes[cluster.Leader]
	began := time.Now()
	leader.kill(t)
	awaitRecovery(t, "successor stream and consumer leaders", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		si, err := stream.Info(ctx)
		if err != nil || si.Cluster.Leader == "" || si.Cluster.Leader == cluster.Leader {
			return false
		}
		ci, err := consumer.Info(ctx)
		return err == nil && ci.Cluster.Leader != "" && ci.Cluster.Leader != cluster.Leader
	})
	assertOriginal(t, b, pub, 1)
	pullAt(t, consumer, 1, 2)
	t.Logf("delivery resumed after stream leader loss in %s", time.Since(began))
	leader.start(t)
	cluster = replicated(t, stream, consumer)
	awaitRecovery(t, "exhausted second delivery", func() bool {
		info, err := consumer.Info(t.Context())
		return err == nil && info.NumAckPending == 0 && info.NumPending == 0 && info.Delivered.Consumer == 2
	})
	replicated(t, advisories, consumer)
	restoreCheck(t, advisories.Purge(t.Context()))
	info, err := advisories.Info(t.Context())
	restoreCheck(t, err)
	if info.State.Msgs != 0 {
		t.Fatal("advisory survived the fault")
	}
	captureAndRepair(t, b, pool, pub)
	follower := b.nodes[cluster.Replicas[0].Name]
	follower.kill(t)
	awaitRecovery(t, "quorum after follower loss and duplicate window expiry", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		info, err := stream.Info(ctx)
		if err != nil || time.Since(info.State.LastTime) <= info.Config.Duplicates {
			return false
		}
		_, err = consumer.Info(ctx)
		return err == nil
	})
	republish(t, b, pub, 2)
	replay(t, pool, consumer, "original", 2)
	follower.start(t)
	replicated(t, stream, consumer)
	assertOriginal(t, b, pub, 1)
	if !applied(t, recoveryPool(t, db, "audit_worker"), pub) || consumer.CachedInfo().AckFloor.Stream != 2 {
		t.Fatal("confirmed delivery or matching audit outcome missing after node return")
	}
}
