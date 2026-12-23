//go:build integration

package consumer_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
)

type countingTCPProxy struct {
	ln     net.Listener
	cancel context.CancelFunc
	wg     sync.WaitGroup
	active atomic.Int64
	total  atomic.Int64
	mu     sync.Mutex
	closed bool
	conns  []net.Conn
}

func startCountingTCPProxy(t *testing.T, target string) *countingTCPProxy {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	pCtx, pCancel := context.WithCancel(context.Background())
	p := &countingTCPProxy{ln: ln, cancel: pCancel}
	p.wg.Go(func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(pCtx, "tcp4", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				_ = client.Close()
				_ = upstream.Close()
				return
			}
			p.conns = append(p.conns, client, upstream)
			p.total.Add(1)
			p.active.Add(1)
			p.mu.Unlock()
			p.wg.Go(func() {
				var done sync.WaitGroup
				done.Add(2)
				go func() {
					defer done.Done()
					_, _ = io.Copy(upstream, client)
					_ = upstream.Close()
					_ = client.Close()
				}()
				go func() {
					defer done.Done()
					_, _ = io.Copy(client, upstream)
					_ = client.Close()
					_ = upstream.Close()
				}()
				done.Wait()
				p.active.Add(-1)
			})
		}
	})
	t.Cleanup(p.Close)
	return p
}

func (p *countingTCPProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *countingTCPProxy) Stats() (int64, int64) {
	return p.active.Load(), p.total.Load()
}

func (p *countingTCPProxy) Close() {
	p.cancel()
	_ = p.ln.Close()
	p.mu.Lock()
	p.closed = true
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	p.wg.Wait()
}

func TestSubscriberRunnerLifecycle(t *testing.T) {
	cluster, _, admin := database(t)
	b := broker.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	pub, err := jetstream.Open(ctx, b.Config(broker.Publisher))
	check(t, err)
	defer pub.Conn.Close()
	prov, err := jetstream.Open(ctx, b.Config(broker.Provisioner))
	check(t, err)
	defer prov.Conn.Close()

	obsCons, err := prov.JS.Consumer(ctx, drafted.Destination, "AUDIT_ORDER_DRAFTED")
	check(t, err)

	rawSubCfg := b.Config(broker.Subscriber)
	parsedBrokerURL, err := url.Parse(rawSubCfg.URL)
	check(t, err)
	natsProxy := startCountingTCPProxy(t, parsedBrokerURL.Host)

	publish := func(t *testing.T, seq uint64) uint64 {
		t.Helper()
		msg := delivery(t, seq).Message
		ack, err := pub.Publish(ctx, drafted.Destination, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
		check(t, err)
		return ack.Sequence
	}
	pgSessions := func(t *testing.T) (int, int64) {
		t.Helper()
		var open int
		var total int64
		check(t, admin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM pg_stat_activity WHERE datname = 'audit' AND usename = 'audit_worker'),
			sessions FROM pg_stat_database WHERE datname = 'audit'`).Scan(&open, &total))
		return open, total
	}
	awaitReleased := func(t *testing.T, minPGTotal int64, wantNATSTotalFn func(int64) bool) {
		t.Helper()
		for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(15 * time.Millisecond) {
			pgOpen, pgTotal := pgSessions(t)
			natsOpen, natsTotal := natsProxy.Stats()
			if pgOpen == 0 && natsOpen == 0 && pgTotal >= minPGTotal && wantNATSTotalFn(natsTotal) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("resources not released: pgOpen=%d pgTotal=%d (min %d) natsOpen=%d natsTotal=%d",
					pgOpen, pgTotal, minPGTotal, natsOpen, natsTotal)
			}
		}
	}
	awaitConsumer := func(t *testing.T, cond func(*js.ConsumerInfo) bool) *js.ConsumerInfo {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			info, err := obsCons.Info(ctx)
			check(t, err)
			if cond(info) {
				return info
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for consumer state, last=%+v", info)
			}
		}
	}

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

	t.Run("revoked_db_grants_no_pull_releases_pool_and_recovers", func(t *testing.T) {
		seq := publish(t, 1)
		info, err := obsCons.Info(ctx)
		check(t, err)
		if info.Delivered.Consumer != 0 || info.NumPending != 1 || info.NumAckPending != 0 {
			t.Fatalf("unexpected initial consumer state: %+v", info)
		}

		for _, tc := range []struct {
			name   string
			revoke string
			grant  string
		}{
			{"service_table", "REVOKE INSERT ON app.audit_entry FROM audit_worker", "GRANT INSERT ON app.audit_entry TO audit_worker"},
			{"inbox_quarantine", "REVOKE UPDATE (attempt_count) ON app.inbox_quarantine FROM audit_worker", "GRANT UPDATE (attempt_count) ON app.inbox_quarantine TO audit_worker"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := admin.Exec(ctx, tc.revoke)
				check(t, err)
				defer func() {
					_, _ = admin.Exec(context.Background(), tc.grant)
				}()
				_, pgBefore := pgSessions(t)
				_, natsBefore := natsProxy.Stats()
				if err := baseSpec.Run(ctx, baseCfg); !errors.Is(err, runner.ErrAccess) {
					t.Fatalf("Run with %s revoked = %v, want runner.ErrAccess", tc.name, err)
				}
				awaitReleased(t, pgBefore+1, func(total int64) bool { return total == natsBefore })
				info, err := obsCons.Info(ctx)
				check(t, err)
				if info.Delivered.Consumer != 0 || info.NumPending != 1 || info.NumAckPending != 0 || info.NumWaiting != 0 {
					t.Fatalf("revoked %s caused consumer activity: %+v", tc.name, info)
				}
				expectSQL(t, admin, `SELECT NOT EXISTS(TABLE app.inbox) AND NOT EXISTS(TABLE app.audit_entry)`)
			})
		}

		runCtx, stopRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- baseSpec.Run(runCtx, baseCfg) }()
		info = awaitConsumer(t, func(ci *js.ConsumerInfo) bool {
			return ci.Delivered.Consumer == 1 && ci.NumPending == 0 && ci.NumAckPending == 0 && ci.AckFloor.Stream == seq
		})
		stopRun()
		check(t, <-done)
		awaitReleased(t, 0, func(int64) bool { return true })
		if info.Delivered.Consumer != 1 {
			t.Fatalf("expected 1 delivery after grant restore, got %+v", info)
		}
		expectSQL(t, admin, `SELECT (SELECT count(*)=1 FROM app.inbox) AND (SELECT count(*)=1 FROM app.audit_entry)`)
	})

	t.Run("consumer_bind_error_no_pull_releases_pg_and_nats_and_recovers", func(t *testing.T) {
		seq := publish(t, 2)
		_, pgBefore := pgSessions(t)
		_, natsBefore := natsProxy.Stats()

		missingCfg := baseCfg
		missingCfg.Durable = "MISSING_DURABLE"
		if err := baseSpec.Run(ctx, missingCfg); !errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("missing durable Run = %v, want jetstream.ErrUnavailable", err)
		}
		awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
		info, err := obsCons.Info(ctx)
		check(t, err)
		if info.Delivered.Consumer != 1 || info.NumPending != 1 || info.NumAckPending != 0 || info.NumWaiting != 0 {
			t.Fatalf("missing durable caused pull on real consumer: %+v", info)
		}

		origCfg := info.Config
		driftedCfg := origCfg
		driftedCfg.MaxAckPending = 5
		_, err = prov.JS.UpdateConsumer(ctx, drafted.Destination, driftedCfg)
		check(t, err)
		defer func() {
			_, _ = prov.JS.UpdateConsumer(context.Background(), drafted.Destination, origCfg)
		}()

		_, pgBefore = pgSessions(t)
		_, natsBefore = natsProxy.Stats()
		if err := baseSpec.Run(ctx, baseCfg); !errors.Is(err, jetstream.ErrConsumer) {
			t.Fatalf("drifted consumer Run = %v, want jetstream.ErrConsumer", err)
		}
		awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
		info, err = obsCons.Info(ctx)
		check(t, err)
		if info.Delivered.Consumer != 1 || info.NumPending != 1 || info.NumAckPending != 0 || info.NumWaiting != 0 {
			t.Fatalf("drifted consumer bind caused pull: %+v", info)
		}

		_, err = prov.JS.UpdateConsumer(ctx, drafted.Destination, origCfg)
		check(t, err)
		runCtx, stopRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- baseSpec.Run(runCtx, baseCfg) }()
		awaitConsumer(t, func(ci *js.ConsumerInfo) bool {
			return ci.Delivered.Consumer == 2 && ci.NumPending == 0 && ci.NumAckPending == 0 && ci.AckFloor.Stream == seq
		})
		stopRun()
		check(t, <-done)
		awaitReleased(t, 0, func(int64) bool { return true })
		expectSQL(t, admin, `SELECT (SELECT count(*)=2 FROM app.inbox) AND (SELECT count(*)=2 FROM app.audit_entry)`)
	})

	t.Run("cancel_during_partial_startup_distinct_from_stop_and_releases_resources", func(t *testing.T) {
		_ = publish(t, 3)

		t.Run("during_db_access_check", func(t *testing.T) {
			_, pgBefore := pgSessions(t)
			_, natsBefore := natsProxy.Stats()
			entered := make(chan struct{})
			spec := baseSpec
			spec.CheckAccess = func(checkCtx context.Context, _ *pgxpool.Pool) error {
				close(entered)
				<-checkCtx.Done()
				return runner.ErrAccess
			}
			runCtx, stopRun := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- spec.Run(runCtx, baseCfg) }()
			<-entered
			stopRun()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel during CheckAccess = %v, want context.Canceled", err)
			}
			awaitReleased(t, pgBefore+1, func(total int64) bool { return total == natsBefore })
			info, err := obsCons.Info(ctx)
			check(t, err)
			if info.Delivered.Consumer != 2 || info.NumPending != 1 {
				t.Fatalf("canceled DB startup pulled delivery: %+v", info)
			}
		})

		t.Run("during_jetstream_dial_after_pg_init", func(t *testing.T) {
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
			_, pgBefore := pgSessions(t)
			stalledCfg := baseCfg
			stalledCfg.JetStream.URL = "tls://" + ln.Addr().String()
			runCtx, stopRun := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- baseSpec.Run(runCtx, stalledCfg) }()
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
			awaitReleased(t, pgBefore+1, func(int64) bool { return true })
			info, err := obsCons.Info(ctx)
			check(t, err)
			if info.Delivered.Consumer != 2 || info.NumPending != 1 {
				t.Fatalf("canceled JetStream startup pulled delivery: %+v", info)
			}
		})

		t.Run("during_jetstream_bind_after_pg_and_nats_open", func(t *testing.T) {
			_, pgBefore := pgSessions(t)
			_, natsBefore := natsProxy.Stats()
			missingCfg := baseCfg
			missingCfg.Durable = "MISSING_DURABLE"
			runCtx, stopRun := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- baseSpec.Run(runCtx, missingCfg) }()
			for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(15 * time.Millisecond) {
				pgOpen, _ := pgSessions(t)
				natsOpen, natsTotal := natsProxy.Stats()
				if pgOpen > 0 && natsOpen > 0 && natsTotal > natsBefore {
					break
				}
				if time.Now().After(deadline) {
					stopRun()
					t.Fatalf("timed out waiting for pg and nats open during bind: pgOpen=%d natsOpen=%d natsTotal=%d",
						pgOpen, natsOpen, natsTotal)
				}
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
			awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
			info, err := obsCons.Info(ctx)
			check(t, err)
			if info.Delivered.Consumer != 2 || info.NumPending != 1 || info.NumAckPending != 0 || info.NumWaiting != 0 {
				t.Fatalf("canceled JetStream bind pulled delivery: %+v", info)
			}
		})
	})

	t.Run("stop_during_active_handler_waits_before_releasing_resources", func(t *testing.T) {
		inHandler := make(chan struct{})
		releaseHandler := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseHandler) }) }
		defer release()
		spec := baseSpec
		spec.Apply = func(string) (inbox.Apply, error) {
			return func(work context.Context, tx pgx.Tx, d inbox.Delivery) error {
				close(inHandler)
				<-releaseHandler
				return consumer.Apply(work, tx, d)
			}, nil
		}
		runCtx, stopRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- spec.Run(runCtx, baseCfg) }()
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
		pgOpen, _ := pgSessions(t)
		natsOpen, _ := natsProxy.Stats()
		if pgOpen == 0 || natsOpen == 0 {
			t.Fatalf("resources released while handler active: pgOpen=%d natsOpen=%d", pgOpen, natsOpen)
		}
		release()
		check(t, <-done)
		awaitReleased(t, 0, func(int64) bool { return true })
		info := awaitConsumer(t, func(ci *js.ConsumerInfo) bool {
			return ci.Delivered.Consumer == 3 && ci.NumPending == 0 && ci.NumAckPending == 0 && ci.AckFloor.Stream == 3
		})
		if info.Delivered.Consumer != 3 {
			t.Fatalf("unexpected consumer state after active stop: %+v", info)
		}
		expectSQL(t, admin, `SELECT (SELECT count(*)=3 FROM app.inbox) AND (SELECT count(*)=3 FROM app.audit_entry)`)
	})

	t.Run("lost_ack_after_commit_distinct_and_single_effect_on_redelivery", func(t *testing.T) {
		seq := publish(t, 4)
		_, err := admin.Exec(ctx, `CREATE OR REPLACE FUNCTION app.hold_runner_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(932); RETURN NEW; END $$;
		CREATE CONSTRAINT TRIGGER hold_runner_commit AFTER INSERT ON app.audit_entry
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION app.hold_runner_commit();
		SELECT pg_advisory_lock(932)`)
		check(t, err)
		defer func() {
			_, _ = admin.Exec(context.Background(), `DROP TRIGGER IF EXISTS hold_runner_commit ON app.audit_entry;
				DROP FUNCTION IF EXISTS app.hold_runner_commit();
				SELECT pg_advisory_unlock_all()`)
		}()

		dropProxy := startCountingTCPProxy(t, parsedBrokerURL.Host)
		proxyCfg := baseCfg
		proxyCfg.JetStream.URL = "tls://" + dropProxy.Addr()

		runCtx, stopRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- baseSpec.Run(runCtx, proxyCfg) }()
		awaitWaiter(t, admin, "advisory", 5*time.Second)

		dropProxy.Close()
		stopRun()
		expectSQL(t, admin, `SELECT pg_advisory_unlock(932)`)

		runErr := <-done
		if !errors.Is(runErr, jetstream.ErrDrain) {
			t.Fatalf("lost ACK + broken broker drain = %v, want jetstream.ErrDrain", runErr)
		}
		awaitReleased(t, 0, func(int64) bool { return true })
		expectSQL(t, admin, `SELECT (SELECT count(*)=4 FROM app.inbox) AND (SELECT count(*)=4 FROM app.audit_entry)`)

		info, err := obsCons.Info(ctx)
		check(t, err)
		if info.Delivered.Consumer != 4 || info.NumAckPending != 1 || info.AckFloor.Stream >= seq {
			t.Fatalf("delivery acknowledged despite lost ACK: %+v", info)
		}

		_, err = admin.Exec(ctx, `DROP TRIGGER hold_runner_commit ON app.audit_entry; DROP FUNCTION app.hold_runner_commit()`)
		check(t, err)

		replCtx, stopRepl := context.WithCancel(ctx)
		replDone := make(chan error, 1)
		go func() { replDone <- baseSpec.Run(replCtx, baseCfg) }()
		info = awaitConsumer(t, func(ci *js.ConsumerInfo) bool {
			return ci.Delivered.Consumer == 5 && ci.NumPending == 0 && ci.NumAckPending == 0 && ci.AckFloor.Stream == seq
		})
		stopRepl()
		check(t, <-replDone)
		awaitReleased(t, 0, func(int64) bool { return true })
		if info.Delivered.Consumer != 5 {
			t.Fatalf("unexpected redelivery count: %+v", info)
		}
		expectSQL(t, admin, `SELECT (SELECT count(*)=4 FROM app.inbox)
			AND (SELECT count(*)=4 FROM app.audit_entry)
			AND NOT EXISTS(TABLE app.inbox_quarantine)`)
	})

	t.Run("inbox_check_access_branches", func(t *testing.T) {
		pool, err := pgxpool.New(ctx, cluster.DSN("audit_worker"))
		check(t, err)
		defer pool.Close()

		t.Run("mid_query_cancel", func(t *testing.T) {
			qCtx, qCancel := context.WithCancel(ctx)
			defer qCancel()
			done := make(chan error, 1)
			go func() {
				done <- inbox.CheckAccess(qCtx, pool, "SELECT pg_sleep(5) IS NOT NULL")
			}()
			for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				var running bool
				check(t, admin.QueryRow(ctx, `SELECT EXISTS(
					SELECT FROM pg_stat_activity
					WHERE datname = 'audit' AND usename = 'audit_worker' AND state = 'active' AND query LIKE '%pg_sleep(5)%'
				)`).Scan(&running))
				if running {
					break
				}
				if time.Now().After(deadline) {
					qCancel()
					t.Fatal("timed out waiting for pg_sleep query")
				}
			}
			qCancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("mid-query canceled CheckAccess = %v, want context.Canceled", err)
			}
		})

		t.Run("sqlstate_42501", func(t *testing.T) {
			_, err := admin.Exec(ctx, "REVOKE SELECT ON app.audit_entry FROM audit_worker")
			check(t, err)
			defer func() {
				_, _ = admin.Exec(context.Background(), "GRANT SELECT ON app.audit_entry TO audit_worker")
			}()
			if err := inbox.CheckAccess(ctx, pool, "SELECT EXISTS(SELECT FROM app.audit_entry)"); !errors.Is(err, inbox.ErrAccess) {
				t.Fatalf("42501 CheckAccess = %v, want inbox.ErrAccess", err)
			}
		})

		t.Run("non_privilege_db_error", func(t *testing.T) {
			if err := inbox.CheckAccess(ctx, pool, "SELECT has_table_privilege('app.does_not_exist', 'SELECT')"); err == nil || errors.Is(err, inbox.ErrAccess) {
				t.Fatalf("missing-table CheckAccess = %v, want non-ErrAccess error", err)
			}
		})
	})
}
