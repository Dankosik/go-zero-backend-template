//go:build integration

package projection_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/nats-io/nats.go"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type subscriber struct {
	Database   postgres.Config  `json:"database"`
	Broker     jetstream.Config `json:"broker"`
	Generation string           `json:"generation"`
}

func connect(t *testing.T, cfg jetstream.Config) *jetstream.Client {
	t.Helper()
	c, err := jetstream.Open(t.Context(), cfg)
	check(t, err)
	t.Cleanup(c.Conn.Close)
	return c
}

func (s subscriber) start(t *testing.T) func() {
	t.Helper()
	cfg, err := json.Marshal(s)
	check(t, err)
	proc := probe.StartProcess(t, probe.ProcessConfig{
		Env:    []string{"PROJECTION_SUBSCRIBER=" + string(cfg)},
		Stdout: os.Stdout,
		Stderr: os.Stderr,
	}, os.Args[0], "-test.run=^TestProjectionRepairAfterRestart$")
	kill := sync.OnceFunc(func() {
		_ = proc.Kill()
		err := proc.Wait()
		exitErr, ok := errors.AsType[*exec.ExitError](err)
		if !ok {
			t.Errorf("projection exited before termination: %v", err)
			return
		}
		if status, ok := exitErr.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGKILL {
			t.Errorf("projection did not exit on SIGKILL: %v", err)
		}
	})
	t.Cleanup(kill)
	return kill
}

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pending := errors.New("condition is still false")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		if condition() {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatal("condition did not hold within 10 seconds")
	}
}

func TestProjectionRepairAfterRestart(t *testing.T) {
	ctx := t.Context()
	if config := os.Getenv("PROJECTION_SUBSCRIBER"); config != "" {
		var s subscriber
		check(t, json.Unmarshal([]byte(config), &s))
		_, store := worker(t, s.Database)
		c, err := connect(t, s.Broker).Bind(ctx, jetstream.ConsumerSpec{Stream: "ORDERS", Durable: "PROJECTION_ORDERS", Subject: "orders.*.v1", HandlerBudget: inbox.HandlerBudget})
		check(t, err)
		check(t, store.Run(ctx, c, logical, s.Generation))
		return
	}
	cluster := db(t)
	server := broker.StartProjection(t)
	producer := connect(t, server.Config(broker.Publisher))
	stream, err := connect(t, server.Config(broker.Recovery)).JS.Stream(ctx, "ORDERS")
	check(t, err)
	s := subscriber{
		cluster.Config("projection_worker"), server.Config(broker.ProjectionSubscriber),
		stream.CachedInfo().Created.UTC().Format(time.RFC3339Nano),
	}
	progress, err := connect(t, s.Broker).JS.Consumer(ctx, "ORDERS", "PROJECTION_ORDERS")
	check(t, err)
	waitACK := func(seq uint64) {
		t.Helper()
		eventually(t, func() bool {
			info, err := progress.Info(ctx)
			check(t, err)
			return info.AckFloor.Stream == seq && info.NumAckPending == 0
		})
	}
	send := func(m event.Message) uint64 {
		t.Helper()
		ack, err := producer.Publish(ctx, "ORDERS", &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
		check(t, err)
		return ack.Sequence
	}
	one := message(t, entity, 1, 1)
	two := message(t, entity, 2, 7)
	neighbor := message(t, other, 1, 6)
	kill := s.start(t)
	parked := send(two)
	waitACK(parked)
	inspect(t, cluster, `SELECT (SELECT event_id=$1 AND expected_predecessor=1 AND cause='missing_predecessor'
		FROM app.pending_event) AND NOT EXISTS (SELECT FROM app.inbox)
		AND NOT EXISTS (SELECT FROM app.river_job) AND NOT EXISTS (SELECT FROM app.projection)`, event.ExtractID(two))
	waitACK(send(neighbor))
	inspect(t, cluster, `SELECT (SELECT entity=$1 AND quantity=6 FROM app.projection)
		AND (SELECT count(*) FROM app.inbox)=1 AND (SELECT count(*) FROM app.river_job)=1`, other)
	kill()

	predecessor := send(one)
	kill = s.start(t)
	waitACK(predecessor)
	observer := connectAdmin(t, cluster)
	pgtest.AwaitSQL(t, observer, 10*time.Second, 25*time.Millisecond,
		`SELECT EXISTS (SELECT FROM app.projection WHERE entity=$1 AND revision=2 AND quantity=7)`, entity)
	var duplicate uint64
	eventually(t, func() bool {
		duplicate = send(two)
		return duplicate > predecessor
	})
	waitACK(duplicate)
	kill()
	inspect(t, cluster, `SELECT NOT EXISTS (SELECT FROM app.pending_event)
		AND NOT EXISTS (SELECT FROM app.inbox_quarantine)
		AND (SELECT count(*) FROM app.inbox)=3
		AND (SELECT stream_sequence=$1 FROM app.inbox WHERE event_id=$2)
		AND (SELECT count(*) FROM app.projection_changes WHERE status='applied')=3
		AND (SELECT count(*) FROM app.river_job)=3`, parked, event.ExtractID(two))
	verifyPublications(t, cluster, server, one, two, neighbor)
}

func verifyPublications(t *testing.T, cluster *pgtest.Cluster, server *broker.Server, source ...event.Message) {
	t.Helper()
	ctx := t.Context()
	pool, store := worker(t, cluster.Config("projection_worker"))
	publisher := connect(t, server.Config(broker.ProjectionPublisher))
	registry := jobs.NewRegistry()
	jobs.Register(registry, outbox.Queue, 2, &relay.Worker{Authorize: store.Authorize, Publish: publisher.Publish})
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- jobs.Run(run, pool, registry) }()
	defer func() {
		cancel()
		check(t, <-done)
	}()
	expected := make(map[string]event.Message)
	for _, m := range source {
		expected[event.ExtractID(m)] = m
	}
	admin := connectAdmin(t, cluster)
	pgtest.AwaitSQL(t, admin, 10*time.Second, 25*time.Millisecond,
		`SELECT count(*) = $1 FROM app.river_job WHERE state='completed'`, len(source))
	stream, err := connect(t, server.Config(broker.ProjectionRecovery)).JS.Stream(ctx, "PROJECTIONS")
	check(t, err)
	if stream.CachedInfo().State.Msgs != uint64(len(source)) {
		t.Fatal("wrong number of follow-ups")
	}
	for seq := uint64(1); seq <= uint64(len(source)); seq++ {
		msg, err := stream.GetMsg(ctx, seq)
		check(t, err)
		id, err := event.Parse(event.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
		check(t, err)
		origin, ok := expected[id.CausationID]
		if !ok || id.Subject != "projection.applied.v1" || id.Source != "urn:example:projection" ||
			id.Type != "example.projection.applied.v1" || !bytes.Equal(msg.Data, origin.Data) {
			t.Fatalf("unexpected continuation at sequence %d", seq)
		}
		inspect(t, cluster, `SELECT EXISTS (SELECT FROM app.projection_changes
			WHERE continuation_id=$1 AND event_id=$2 AND entity=$3 AND revision=$4)`,
			id.ID, id.CausationID, id.Entity, id.Revision)
		delete(expected, id.CausationID)
	}
}
