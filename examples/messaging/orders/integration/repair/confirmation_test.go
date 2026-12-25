//go:build integration

package repair_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/messaging/orders/integration"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestLostPublishConfirmation(t *testing.T) {
	c := pgtest.Start(t)
	c.Provision(t, "../..", "orders", "app,worker")
	s := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	setup, err := jetstream.Open(ctx, s.Config(broker.Provisioner))
	check(t, err)
	defer setup.Conn.Close()
	stream, err := setup.JS.Stream(ctx, "ORDERS")
	check(t, err)
	cfg := stream.CachedInfo().Config
	cfg.Duplicates = 30 * time.Second
	_, err = setup.JS.UpdateStream(ctx, cfg)
	check(t, err)
	reader, err := jetstream.Open(ctx, s.Config(broker.Recovery))
	check(t, err)
	defer reader.Conn.Close()
	stream, err = reader.JS.Stream(ctx, "ORDERS")
	check(t, err)
	publisher, err := jetstream.Open(ctx, s.Config(broker.Publisher))
	check(t, err)
	defer publisher.Conn.Close()
	worker, err := postgres.NewWorkerPool(ctx, "orders", c.Config("orders_worker"))
	check(t, err)
	defer worker.Close()
	app, err := postgres.NewPool(ctx, "orders", c.Config("orders_app"))
	check(t, err)
	defer app.Close()
	check(t, rehearsal.Save(ctx, app, uuid.New().String()))
	db, err := pgx.Connect(ctx, c.DSN("orders_worker"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = db.Close(cleanCtx)
	})
	var original outbox.PublishEventV1
	check(t, db.QueryRow(ctx, "SELECT args FROM app.river_job WHERE kind=$1", outbox.Kind).Scan(&original))
	want, err := original.Message()
	check(t, err)
	log := &probe.SyncBuffer{}
	prevLog := slog.Default()
	slog.SetDefault(local.NewLogger(log))
	t.Cleanup(func() { slog.SetDefault(prevLog) })
	first := jobs.NewRegistry()
	rehearsal.RegisterExpiry(first, worker)
	entered := make(chan struct{})
	signalEntered := sync.OnceFunc(func() { close(entered) })
	jobs.Register(first, outbox.Queue, 1, &relay.Worker{
		Authorize: func(ctx context.Context, _ int64, _ outbox.PublishEventV1) error {
			signalEntered()
			<-ctx.Done()
			return fmt.Errorf("private-marker: %w", ctx.Err())
		},
		Publish: func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			t.Error("publisher entered on interrupted authorization")
			return nil, jetstream.ErrUnconfirmed
		},
	})
	before, interrupt := context.WithCancel(ctx)
	firstDone := make(chan struct{})
	var firstErr error
	go func() {
		firstErr = jobs.Run(before, worker, first)
		close(firstDone)
	}()
	stopFirst := sync.OnceValue(func() error {
		interrupt()
		<-firstDone
		return firstErr
	})
	defer func() { _ = stopFirst() }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("authorization not reached")
	case <-firstDone:
		t.Fatalf("first worker exited before authorization: %v", firstErr)
	}
	check(t, stopFirst())
	waitFor(t, db, `SELECT state='available' AND attempt=0 AND coalesce(cardinality(errors),0)=0
		FROM app.river_job WHERE kind=$1`, outbox.Kind)
	firstLog := log.String()
	if !strings.Contains(firstLog, `"outcome":"interrupted"`) || strings.Contains(firstLog, "private-marker") {
		t.Fatal("interrupted authorization missing or exposed private data")
	}
	beforeRetry := firstLog
	var sends atomic.Int32
	r := jobs.NewRegistry()
	rehearsal.RegisterExpiry(r, worker)
	jobs.Register(r, outbox.Queue, 1, &relay.Worker{
		Authorize: func(ctx context.Context, id int64, p outbox.PublishEventV1) error {
			return rehearsal.Check(ctx, worker, id, p)
		},
		Publish: func(ctx context.Context, dest string, m *nats.Msg) (*js.PubAck, error) {
			if dest != original.Destination || m.Subject != want.Subject || m.Header.Get(js.MsgIDHeader) != original.EventID ||
				!bytes.Equal(m.Data, want.Data) {
				t.Error("attempt changed the retained obligation")
				return nil, outbox.ErrInvalid
			}
			if sends.Add(1) > 1 {
				return publisher.Publish(ctx, dest, m)
			}
			m.Reply = publisher.Conn.NewInbox()
			m.Header.Set(js.ExpectedStreamHeader, dest)
			if err := publisher.Conn.PublishMsg(m); err != nil {
				return nil, err
			}
			if err := publisher.Conn.FlushWithContext(ctx); err != nil {
				return nil, err
			}
			return nil, fmt.Errorf("private-marker: %w", jetstream.ErrUnconfirmed)
		},
	})
	workerCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- jobs.Run(workerCtx, worker, r) }()
	defer func() {
		stop()
		check(t, <-done)
		retryLog := strings.TrimPrefix(log.String(), beforeRetry)
		if !strings.Contains(retryLog, `"reason":"publication_unconfirmed"`) || strings.Contains(retryLog, "private-marker") {
			t.Fatal("lost confirmation missing or disclosed the raw error in the log")
		}
	}()
	waitFor(t, db, `SELECT state='completed' AND attempt=2 AND cardinality(errors)=1
		AND errors[1]->>'error'='publication_unconfirmed' AND errors::text NOT LIKE '%private-marker%'
		AND metadata->'publication' @> '{"stream":"ORDERS","sequence":1,"duplicate":true}'
		FROM app.river_job WHERE kind=$1`, outbox.Kind)
	raw, err := stream.GetMsg(ctx, 1)
	check(t, err)
	info, err := stream.Info(ctx)
	check(t, err)
	if sends.Load() != 2 || info.State.Msgs != 1 || raw.Header.Get("ce-id") != original.EventID || !bytes.Equal(raw.Data, want.Data) {
		t.Fatal("retry inside the duplicate window changed the broker record")
	}
}
