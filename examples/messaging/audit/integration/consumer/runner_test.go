//go:build integration

package consumer_test

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/examples/messaging/internal/drafted"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

type publication struct {
	id              string
	sequence        uint64
	deliveredBefore uint64
}

type runnerEnv struct {
	cluster    *pgtest.Cluster
	admin      *pgx.Conn
	pub        *jetstream.Client
	obsCons    js.Consumer
	brokerHost string
	natsProxy  *probe.CountingProxy
	baseCfg    runner.Config
	baseSpec   runner.Subscriber
}

func newRunnerEnv(t *testing.T) *runnerEnv {
	t.Helper()
	cluster, _, admin := database(t)
	b := broker.Start(t)
	ctx := t.Context()

	pub, err := jetstream.Open(ctx, b.Config(broker.Publisher))
	check(t, err)
	t.Cleanup(pub.Conn.Close)
	prov, err := jetstream.Open(ctx, b.Config(broker.Provisioner))
	check(t, err)
	t.Cleanup(prov.Conn.Close)

	obsCons, err := prov.JS.Consumer(ctx, drafted.Destination, "AUDIT_ORDER_DRAFTED")
	check(t, err)

	rawSubCfg := b.Config(broker.Subscriber)
	parsedBrokerURL, err := url.Parse(rawSubCfg.URL)
	check(t, err)
	natsProxy := probe.StartCountingProxy(t, parsedBrokerURL.Host)

	proxiedSubJS := rawSubCfg
	proxiedSubJS.URL = "tls://" + natsProxy.Addr()
	baseCfg := runner.Config{
		Postgres:        cluster.Config("audit_worker"),
		JetStream:       proxiedSubJS,
		LogicalConsumer: logical,
		Durable:         "AUDIT_ORDER_DRAFTED",
		Generation:      "g1",
	}
	baseSpec := runner.Subscriber{
		Owner:       "audit",
		ServiceName: "audit",
		Stream:      drafted.Destination,
		Subject:     drafted.Subject,
		CheckAccess: consumer.CheckAccess,
		Apply:       func(string) (inbox.Apply, error) { return consumer.Apply, nil },
	}
	return &runnerEnv{
		cluster:    cluster,
		admin:      admin,
		pub:        pub,
		obsCons:    obsCons,
		brokerHost: parsedBrokerURL.Host,
		natsProxy:  natsProxy,
		baseCfg:    baseCfg,
		baseSpec:   baseSpec,
	}
}

func (e *runnerEnv) publish(t *testing.T) publication {
	t.Helper()
	ctx := t.Context()
	before, err := e.obsCons.Info(ctx)
	check(t, err)
	msg := delivery(t, 0).Message
	ack, err := e.pub.Publish(ctx, drafted.Destination, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
	check(t, err)
	waitCtx, stopWait := context.WithTimeout(ctx, 2*time.Second)
	defer stopWait()
	pending := errors.New("not pending")
	if info, err := backoff.Retry(waitCtx, func() (*js.ConsumerInfo, error) {
		info, infoErr := e.obsCons.Info(waitCtx)
		if infoErr != nil {
			return info, backoff.Permanent(infoErr)
		}
		if info.NumPending >= before.NumPending+1 {
			return info, nil
		}
		return info, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		if errors.Is(err, backoff.ErrPermanent) {
			t.Fatal(err)
		}
		t.Fatalf("published sequence %d did not appear pending on consumer: %+v", ack.Sequence, info)
	}
	return publication{id: msg.Header["ce-id"][0], sequence: ack.Sequence, deliveredBefore: before.Delivered.Consumer}
}

func (e *runnerEnv) pgSessions(t *testing.T, ctx context.Context) (int, int64) {
	t.Helper()
	var open int
	var total int64
	check(t, e.admin.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM pg_stat_activity WHERE datname = 'audit' AND usename = 'audit_worker'),
		sessions FROM pg_stat_database WHERE datname = 'audit'`).Scan(&open, &total))
	return open, total
}

func (e *runnerEnv) awaitReleased(t *testing.T, minPGTotal int64, wantNATSTotalFn func(int64) bool) {
	t.Helper()
	type snapshot struct {
		pgOpen            int
		pgTotal, natsOpen int64
		natsTotal         int64
	}
	waitCtx, stopWait := context.WithTimeout(t.Context(), 3*time.Second)
	defer stopWait()
	pending := errors.New("resources still open")
	if got, err := backoff.Retry(waitCtx, func() (snapshot, error) {
		pgOpen, pgTotal := e.pgSessions(t, waitCtx)
		natsOpen, natsTotal := e.natsProxy.Stats()
		s := snapshot{pgOpen: pgOpen, pgTotal: pgTotal, natsOpen: natsOpen, natsTotal: natsTotal}
		if pgOpen == 0 && natsOpen == 0 && pgTotal >= minPGTotal && wantNATSTotalFn(natsTotal) {
			return s, nil
		}
		return s, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(15*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("resources not released: pgOpen=%d pgTotal=%d (min %d) natsOpen=%d natsTotal=%d",
			got.pgOpen, got.pgTotal, minPGTotal, got.natsOpen, got.natsTotal)
	}
}

func (e *runnerEnv) expectPending(t *testing.T, p publication) {
	t.Helper()
	info, err := e.obsCons.Info(t.Context())
	check(t, err)
	if info.Delivered.Consumer != p.deliveredBefore || info.NumPending != 1 || info.NumAckPending != 0 || info.NumWaiting != 0 {
		t.Fatalf("expected event %s to remain unpulled after %d deliveries, got %+v", p.id, p.deliveredBefore, info)
	}
	expectSQL(t, e.admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)
		AND NOT EXISTS(SELECT FROM app.audit_entry WHERE event_id=$1)`, p.id)
}

func (e *runnerEnv) expectApplied(t *testing.T, p publication) {
	t.Helper()
	expectSQL(t, e.admin, `SELECT (SELECT count(*)=1 AND bool_and(logical_consumer=$2 AND stream_sequence=$3)
		FROM app.inbox WHERE event_id=$1)
		AND (SELECT count(*)=1 AND bool_and(logical_consumer=$2) FROM app.audit_entry WHERE event_id=$1)`,
		p.id, logical, p.sequence)
}

func (e *runnerEnv) awaitAck(t *testing.T, p publication, deliveries uint64) {
	t.Helper()
	waitCtx, stopWait := context.WithTimeout(t.Context(), 10*time.Second)
	defer stopWait()
	pending := errors.New("ack pending")
	if info, err := backoff.Retry(waitCtx, func() (*js.ConsumerInfo, error) {
		info, infoErr := e.obsCons.Info(waitCtx)
		if infoErr != nil {
			return info, backoff.Permanent(infoErr)
		}
		if info.Delivered.Consumer == p.deliveredBefore+deliveries && info.NumPending == 0 &&
			info.NumAckPending == 0 && info.AckFloor.Stream == p.sequence {
			return info, nil
		}
		return info, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(20*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		if errors.Is(err, backoff.ErrPermanent) {
			t.Fatal(err)
		}
		t.Fatalf("waiting for ACK of sequence %d after %d deliveries, last=%+v", p.sequence, p.deliveredBefore+deliveries, info)
	}
}

func (e *runnerEnv) recoverDelivery(t *testing.T, p publication, deliveries uint64) {
	t.Helper()
	runCtx, stopRun := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.baseSpec.Run(runCtx, e.baseCfg) }()
	defer func() {
		stopRun()
		check(t, <-done)
		e.awaitReleased(t, 0, func(int64) bool { return true })
	}()
	e.awaitAck(t, p, deliveries)
	e.expectApplied(t, p)
}

func TestSubscriberRunnerLifecycle(t *testing.T) {
	env := newRunnerEnv(t)
	t.Run("revoked_db_grants_no_pull_releases_pool_and_recovers", env.testRevokedDBGrants)
	t.Run("consumer_bind_error_no_pull_releases_pg_and_nats_and_recovers", env.testConsumerBindError)
	t.Run("cancel_during_partial_startup_distinct_from_stop_and_releases_resources", env.testCancelDuringPartialStartup)
	t.Run("stop_during_active_handler_waits_before_releasing_resources", env.testStopDuringActiveHandler)
	t.Run("lost_ack_after_commit_distinct_and_single_effect_on_redelivery", env.testLostAckAfterCommit)
	t.Run("handler_panic_redacts_rolls_back_and_recovers", env.testHandlerPanic)
	t.Run("inbox_check_access_branches", env.testInboxCheckAccessBranches)
}

func (e *runnerEnv) testRevokedDBGrants(t *testing.T) {
	p := e.publish(t)
	e.expectPending(t, p)

	for _, tc := range []struct {
		name   string
		revoke string
		grant  string
	}{
		{"service_table", "REVOKE INSERT ON app.audit_entry FROM audit_worker", "GRANT INSERT ON app.audit_entry TO audit_worker"},
		{"inbox_quarantine", "REVOKE UPDATE (attempt_count) ON app.inbox_quarantine FROM audit_worker", "GRANT UPDATE (attempt_count) ON app.inbox_quarantine TO audit_worker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			_, err := e.admin.Exec(ctx, tc.revoke)
			check(t, err)
			t.Cleanup(func() {
				cleanCtx, stop := cleanupContext(t)
				defer stop()
				if _, err := e.admin.Exec(cleanCtx, tc.grant); err != nil {
					t.Errorf("restore test database: %v", err)
				}
			})
			_, pgBefore := e.pgSessions(t, ctx)
			_, natsBefore := e.natsProxy.Stats()
			if err := e.baseSpec.Run(ctx, e.baseCfg); !errors.Is(err, runner.ErrAccess) {
				t.Fatalf("Run with %s revoked = %v, want runner.ErrAccess", tc.name, err)
			}
			e.awaitReleased(t, pgBefore+1, func(total int64) bool { return total == natsBefore })
			e.expectPending(t, p)
		})
	}

	e.recoverDelivery(t, p, 1)
}

func (e *runnerEnv) testConsumerBindError(t *testing.T) {
	ctx := t.Context()
	p := e.publish(t)
	_, pgBefore := e.pgSessions(t, ctx)
	_, natsBefore := e.natsProxy.Stats()

	missingCfg := e.baseCfg
	missingCfg.Durable = "MISSING_DURABLE"
	if err := e.baseSpec.Run(ctx, missingCfg); !errors.Is(err, jetstream.ErrUnavailable) {
		t.Fatalf("missing durable Run = %v, want jetstream.ErrUnavailable", err)
	}
	e.awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
	e.expectPending(t, p)

	mismatched := e.baseSpec
	mismatched.Subject = drafted.Subject + ".other"
	_, pgBefore = e.pgSessions(t, ctx)
	_, natsBefore = e.natsProxy.Stats()
	if err := mismatched.Run(ctx, e.baseCfg); !errors.Is(err, jetstream.ErrConsumer) {
		t.Fatalf("mismatched subject Run = %v, want jetstream.ErrConsumer", err)
	}
	e.awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
	e.expectPending(t, p)
	e.recoverDelivery(t, p, 1)
}

func (e *runnerEnv) testCancelDuringPartialStartup(t *testing.T) {
	p := e.publish(t)

	t.Run("during_db_access_check", func(t *testing.T) {
		ctx := t.Context()
		_, pgBefore := e.pgSessions(t, ctx)
		_, natsBefore := e.natsProxy.Stats()
		entered := make(chan struct{})
		spec := e.baseSpec
		spec.CheckAccess = func(checkCtx context.Context, _ *pgxpool.Pool) error {
			close(entered)
			<-checkCtx.Done()
			return runner.ErrAccess
		}
		runCtx, stopRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		var wg sync.WaitGroup
		defer func() {
			stopRun()
			wg.Wait()
		}()
		wg.Go(func() { done <- spec.Run(runCtx, e.baseCfg) })
		select {
		case <-entered:
		case err := <-done:
			t.Fatalf("subscriber exited before access check: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("subscriber did not start access check")
		}
		stopRun()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel during CheckAccess = %v, want context.Canceled", err)
		}
		wg.Wait()
		e.awaitReleased(t, pgBefore+1, func(total int64) bool { return total == natsBefore })
		e.expectPending(t, p)
	})

	t.Run("during_jetstream_dial_after_pg_init", func(t *testing.T) {
		ctx := t.Context()
		var acceptWG sync.WaitGroup
		defer acceptWG.Wait()
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		check(t, err)
		defer ln.Close()
		subCtx, subCancel := context.WithCancel(ctx)
		defer subCancel()
		accepted := make(chan struct{})
		acceptWG.Go(func() {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
			close(accepted)
			<-subCtx.Done()
		})
		_, pgBefore := e.pgSessions(t, ctx)
		stalledCfg := e.baseCfg
		stalledCfg.JetStream.URL = "tls://" + ln.Addr().String()
		runCtx, stopRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		var runWG sync.WaitGroup
		defer func() {
			stopRun()
			subCancel()
			runWG.Wait()
		}()
		runWG.Go(func() { done <- e.baseSpec.Run(runCtx, stalledCfg) })
		select {
		case <-accepted:
		case err := <-done:
			t.Fatalf("Run finished before dial accept: %v", err)
		}
		stopRun()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel during JetStream dial = %v, want context.Canceled", err)
		}
		subCancel()
		runWG.Wait()
		e.awaitReleased(t, pgBefore+1, func(int64) bool { return true })
		e.expectPending(t, p)
	})

	t.Run("during_jetstream_bind_after_pg_and_nats_open", func(t *testing.T) {
		ctx := t.Context()
		_, pgBefore := e.pgSessions(t, ctx)
		_, natsBefore := e.natsProxy.Stats()
		missingCfg := e.baseCfg
		missingCfg.Durable = "MISSING_DURABLE"
		runCtx, stopRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		var runWG sync.WaitGroup
		defer func() {
			stopRun()
			runWG.Wait()
		}()
		runWG.Go(func() { done <- e.baseSpec.Run(runCtx, missingCfg) })
		type openSnapshot struct {
			pgOpen              int
			natsOpen, natsTotal int64
		}
		waitCtx, stopWait := context.WithTimeout(ctx, 3*time.Second)
		defer stopWait()
		pending := errors.New("waiting for pg and nats open")
		if got, err := backoff.Retry(waitCtx, func() (openSnapshot, error) {
			pgOpen, _ := e.pgSessions(t, waitCtx)
			natsOpen, natsTotal := e.natsProxy.Stats()
			s := openSnapshot{pgOpen: pgOpen, natsOpen: natsOpen, natsTotal: natsTotal}
			if pgOpen > 0 && natsOpen > 0 && natsTotal > natsBefore {
				return s, nil
			}
			return s, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(15*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatalf("timed out waiting for pg and nats open during bind: pgOpen=%d natsOpen=%d natsTotal=%d",
				got.pgOpen, got.natsOpen, got.natsTotal)
		}
		select {
		case err := <-done:
			t.Fatalf("Run finished before bind cancel: %v", err)
		case <-time.After(150 * time.Millisecond):
		}
		stopRun()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel during JetStream bind = %v, want context.Canceled", err)
		}
		runWG.Wait()
		e.awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
		e.expectPending(t, p)
	})
	e.recoverDelivery(t, p, 1)
}

func (e *runnerEnv) testStopDuringActiveHandler(t *testing.T) {
	ctx := t.Context()
	p := e.publish(t)
	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseHandler) })
	spec := e.baseSpec
	spec.Apply = func(string) (inbox.Apply, error) {
		return func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
			close(inHandler)
			<-releaseHandler
			return consumer.Apply(work, tx, d)
		}, nil
	}
	runCtx, stopRun := context.WithCancel(ctx)
	done := make(chan error, 1)
	var runWG sync.WaitGroup
	defer func() {
		stopRun()
		release()
		runWG.Wait()
	}()
	runWG.Go(func() { done <- spec.Run(runCtx, e.baseCfg) })
	select {
	case <-inHandler:
	case err := <-done:
		t.Fatalf("Run returned before entering handler: %v", err)
	}
	stopRun()
	select {
	case err := <-done:
		t.Fatalf("Run returned before active handler finished: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	pgOpen, _ := e.pgSessions(t, ctx)
	natsOpen, _ := e.natsProxy.Stats()
	if pgOpen == 0 || natsOpen == 0 {
		t.Fatalf("resources released while handler active: pgOpen=%d natsOpen=%d", pgOpen, natsOpen)
	}
	release()
	check(t, <-done)
	runWG.Wait()
	e.awaitReleased(t, 0, func(int64) bool { return true })
	e.awaitAck(t, p, 1)
	e.expectApplied(t, p)
}

func (e *runnerEnv) testLostAckAfterCommit(t *testing.T) {
	ctx := t.Context()
	p := e.publish(t)
	_, err := e.admin.Exec(ctx, `CREATE OR REPLACE FUNCTION app.hold_runner_commit() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN PERFORM pg_advisory_xact_lock(932); RETURN NEW; END $$;
	CREATE CONSTRAINT TRIGGER hold_runner_commit AFTER INSERT ON app.audit_entry
	DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.hold_runner_commit();
	SELECT pg_advisory_lock(932)`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		if _, err := e.admin.Exec(cleanCtx, `SELECT pg_advisory_unlock_all();
			DROP TRIGGER IF EXISTS hold_runner_commit ON app.audit_entry;
			DROP FUNCTION IF EXISTS app.hold_runner_commit()`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})

	dropProxy := probe.StartCountingProxy(t, e.brokerHost)
	proxyCfg := e.baseCfg
	proxyCfg.JetStream.URL = "tls://" + dropProxy.Addr()

	runCtx, stopRun := context.WithCancel(ctx)
	done := make(chan error, 1)
	var runWG sync.WaitGroup
	defer func() {
		dropProxy.Close()
		stopRun()
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		if _, err := e.admin.Exec(cleanCtx, "SELECT pg_advisory_unlock_all()"); err != nil {
			t.Errorf("restore test database: %v", err)
		}
		runWG.Wait()
	}()
	runWG.Go(func() { done <- e.baseSpec.Run(runCtx, proxyCfg) })
	awaitWaiter(t, e.admin, "advisory", 5*time.Second)

	dropProxy.Close()
	stopRun()
	expectSQL(t, e.admin, `SELECT pg_advisory_unlock(932)`)

	runErr := <-done
	runWG.Wait()
	if !errors.Is(runErr, jetstream.ErrDrain) {
		t.Fatalf("lost ACK + broken broker drain = %v, want jetstream.ErrDrain", runErr)
	}
	e.awaitReleased(t, 0, func(int64) bool { return true })
	e.expectApplied(t, p)

	info, err := e.obsCons.Info(ctx)
	check(t, err)
	if info.Delivered.Consumer != p.deliveredBefore+1 || info.NumAckPending != 1 || info.AckFloor.Stream >= p.sequence {
		t.Fatalf("delivery acknowledged despite lost ACK: %+v", info)
	}

	_, err = e.admin.Exec(ctx, `DROP TRIGGER hold_runner_commit ON app.audit_entry; DROP FUNCTION app.hold_runner_commit()`)
	check(t, err)

	e.recoverDelivery(t, p, 2)
	expectSQL(t, e.admin, `SELECT NOT EXISTS(TABLE app.inbox_quarantine)`)
}

func (e *runnerEnv) testHandlerPanic(t *testing.T) {
	ctx := t.Context()
	p := e.publish(t)
	const marker = "sensitive-handler-marker"
	spec := e.baseSpec
	spec.Apply = func(string) (inbox.Apply, error) {
		return func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
			if err := consumer.Apply(work, tx, d); err != nil {
				return err
			}
			panic(marker)
		}, nil
	}
	err := spec.Run(ctx, e.baseCfg)
	if err == nil || strings.Contains(err.Error(), marker) {
		t.Fatalf("expected classified error after handler panic, got %v", err)
	}
	e.awaitReleased(t, 0, func(int64) bool { return true })
	expectSQL(t, e.admin, `SELECT NOT EXISTS(SELECT FROM app.inbox WHERE event_id=$1)
		AND NOT EXISTS(SELECT FROM app.audit_entry WHERE event_id=$1)`, p.id)
	info, err := e.obsCons.Info(ctx)
	check(t, err)
	if info.NumAckPending != 1 {
		t.Fatalf("handler panic lost the delivery: %+v", info)
	}
	e.recoverDelivery(t, p, 2)
}

func (e *runnerEnv) testInboxCheckAccessBranches(t *testing.T) {
	pool, err := pgxpool.New(t.Context(), e.cluster.DSN("audit_worker"))
	check(t, err)
	t.Cleanup(pool.Close)

	t.Run("mid_query_cancel", func(t *testing.T) {
		qCtx, qCancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		var wg sync.WaitGroup
		defer func() {
			qCancel()
			wg.Wait()
		}()
		wg.Go(func() {
			done <- inbox.CheckAccess(qCtx, pool, "SELECT pg_sleep(5) IS NOT NULL")
		})
		pgtest.AwaitSQL(t, e.admin, 3*time.Second, 10*time.Millisecond, `SELECT EXISTS(
			SELECT FROM pg_stat_activity
			WHERE datname = 'audit' AND usename = 'audit_worker' AND state = 'active' AND query LIKE '%pg_sleep(5)%'
		)`)
		qCancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-query canceled CheckAccess = %v, want context.Canceled", err)
		}
	})

	t.Run("sqlstate_42501", func(t *testing.T) {
		ctx := t.Context()
		_, err := e.admin.Exec(ctx, "REVOKE SELECT ON app.audit_entry FROM audit_worker")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			if _, err := e.admin.Exec(cleanCtx, "GRANT SELECT ON app.audit_entry TO audit_worker"); err != nil {
				t.Errorf("restore test database: %v", err)
			}
		})
		if err := inbox.CheckAccess(ctx, pool, "SELECT EXISTS(SELECT FROM app.audit_entry)"); !errors.Is(err, inbox.ErrAccess) {
			t.Fatalf("42501 CheckAccess = %v, want inbox.ErrAccess", err)
		}
	})

	t.Run("non_privilege_db_error", func(t *testing.T) {
		if err := inbox.CheckAccess(t.Context(), pool, "SELECT has_table_privilege('app.does_not_exist', 'SELECT')"); err == nil || errors.Is(err, inbox.ErrAccess) {
			t.Fatalf("missing-table CheckAccess = %v, want non-ErrAccess error", err)
		}
	})
}
