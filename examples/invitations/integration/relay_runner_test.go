//go:build integration

package integration_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	"example.com/backend/examples/invitations/events/audit"
	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/events/producer"
	relayworker "example.com/backend/examples/invitations/events/worker"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

type relayCountingProxy struct {
	ln     net.Listener
	cancel context.CancelFunc
	wg     sync.WaitGroup
	active atomic.Int64
	total  atomic.Int64
	mu     sync.Mutex
	closed bool
	conns  []net.Conn
}

func startRelayCountingProxy(t *testing.T, target string) *relayCountingProxy {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	pCtx, pCancel := context.WithCancel(context.Background())
	p := &relayCountingProxy{ln: ln, cancel: pCancel}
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

func (p *relayCountingProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *relayCountingProxy) Stats() (int64, int64) {
	return p.active.Load(), p.total.Load()
}

func (p *relayCountingProxy) Close() {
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

func TestInvitationRelayRunnerLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")

	auditMigDir := t.TempDir()
	const auditRoot = "../../messaging/audit"
	check(t, os.CopyFS(auditMigDir, os.DirFS(auditRoot+"/migrations")))
	auditInvSQL, err := os.ReadFile("../events/audit/00004_invitations.sql")
	check(t, err)
	check(t, os.WriteFile(filepath.Join(auditMigDir, "00004_invitations.sql"), auditInvSQL, 0o600))
	cluster.Prepare(t, "audit", "worker")
	_, err = migrate.Run(ctx, migrate.Options{
		Owner: "audit", Roles: []string{"worker"}, Dir: auditMigDir,
		VerifyFile: auditRoot + "/verify.sql", Config: cluster.Config("audit_migrator"),
	})
	check(t, err)

	invAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer invAdmin.Close(context.Background())
	auditAdmin, err := pgx.Connect(ctx, cluster.AdminDSN("audit"))
	check(t, err)
	defer auditAdmin.Close(context.Background())

	writer, err := pgx.Connect(ctx, cluster.DSN("invitations_app"))
	check(t, err)
	defer writer.Close(context.Background())
	recordInv, err := producer.New()
	check(t, err)

	brokerSrv := broker.StartInvitations(t)
	rawPubCfg := brokerSrv.Config(broker.Publisher)
	parsedBrokerURL, err := url.Parse(rawPubCfg.URL)
	check(t, err)
	natsProxy := startRelayCountingProxy(t, parsedBrokerURL.Host)

	proxiedJS := rawPubCfg
	proxiedJS.URL = "tls://" + natsProxy.Addr()
	baseCfg := relay.Config{
		Postgres:  cluster.Config("invitations_worker"),
		JetStream: proxiedJS,
	}

	enqueueInvitation := func(t *testing.T) (invID, eventID string, jobID int64) {
		t.Helper()
		invID = uuid.Must(uuid.NewV7()).String()
		check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error {
			return recordInv(ctx, tx, invID)
		}))
		check(t, invAdmin.QueryRow(ctx, `SELECT id, args->>'event_id' FROM app.river_job
			WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, invID).Scan(&jobID, &eventID))
		return invID, eventID, jobID
	}

	pgSessions := func(t *testing.T) (int, int64) {
		t.Helper()
		var open int
		var total int64
		check(t, invAdmin.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM pg_stat_activity WHERE datname = 'invitations' AND usename = 'invitations_worker'),
			sessions FROM pg_stat_database WHERE datname = 'invitations'`).Scan(&open, &total))
		return open, total
	}

	awaitReleased := func(t *testing.T, minPGTotal int64, wantNATSTotal func(int64) bool) {
		t.Helper()
		for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(15 * time.Millisecond) {
			pgOpen, pgTotal := pgSessions(t)
			natsOpen, natsTotal := natsProxy.Stats()
			if pgOpen == 0 && natsOpen == 0 && pgTotal >= minPGTotal && wantNATSTotal(natsTotal) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("resources not released: pgOpen=%d pgTotal=%d (min %d) natsOpen=%d natsTotal=%d",
					pgOpen, pgTotal, minPGTotal, natsOpen, natsTotal)
			}
		}
	}

	expectJobUntouched := func(t *testing.T, jobID int64) {
		t.Helper()
		expect(t, invAdmin, `SELECT state='available' AND attempt=0 AND finalized_at IS NULL
			AND NOT metadata ? 'publication' AND NOT EXISTS (SELECT FROM app.river_leader)
			FROM app.river_job WHERE id=$1`, jobID)
	}

	deliverAndStop := func(t *testing.T, cfg relay.Config, jobID int64) {
		t.Helper()
		runCtx, stopRun := context.WithCancel(ctx)
		defer stopRun()
		done := make(chan error, 1)
		go func() { done <- relayworker.Relay().Run(runCtx, cfg) }()
		awaitSQL(t, ctx, invAdmin, `SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
			AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE id=$1`, jobID)
		stopRun()
		check(t, <-done)
		awaitReleased(t, 0, func(int64) bool { return true })
	}

	t.Run("revoked_db_grant_skips_jetstream_releases_pool_and_recovers", func(t *testing.T) {
		_, _, jobID := enqueueInvitation(t)
		recovery := connect(t, brokerSrv, broker.Recovery)
		stream, err := recovery.JS.Stream(ctx, contract.Stream)
		check(t, err)
		for _, tc := range []struct{ name, grant string }{
			{"publication", "SELECT (binding) ON app.outbox_publication"},
			{"read_job", "SELECT ON app.river_job"},
			{"claim_job", "UPDATE (attempted_by) ON app.river_job"},
			{"complete_job", "UPDATE (metadata) ON app.river_job"},
			{"read_queue", "SELECT ON app.river_queue"},
			{"create_queue", "INSERT ON app.river_queue"},
			{"refresh_queue", "UPDATE (updated_at) ON app.river_queue"},
			{"expire_leader", "DELETE ON app.river_leader"},
			{"elect_leader", "INSERT (leader_id) ON app.river_leader"},
			{"renew_leader", "UPDATE (expires_at) ON app.river_leader"},
			{"read_leader", "SELECT ON app.river_leader"},
			{"schedule_jobs", "EXECUTE ON FUNCTION app.river_job_state_in_bitmask(bit, app.river_job_state)"},
		} {
			if !t.Run(tc.name, func(t *testing.T) {
				_, err := invAdmin.Exec(ctx, "REVOKE "+tc.grant+" FROM invitations_worker")
				check(t, err)
				defer func() {
					_, err := invAdmin.Exec(ctx, "GRANT "+tc.grant+" TO invitations_worker")
					check(t, err)
				}()

				_, pgBefore := pgSessions(t)
				_, natsBefore := natsProxy.Stats()
				probe, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				runErr := relayworker.Relay().Run(probe, baseCfg)
				info, err := stream.Info(ctx)
				check(t, err)
				if info.State.Msgs != 0 {
					t.Fatalf("revoked relay published %d messages, Run = %v", info.State.Msgs, runErr)
				}
				if !errors.Is(runErr, jobs.ErrAccess) {
					t.Fatalf("Run with revoked grant = %v, want jobs.ErrAccess", runErr)
				}
				awaitReleased(t, pgBefore+1, func(total int64) bool { return total == natsBefore })
				expectJobUntouched(t, jobID)
			}) {
				return
			}
		}
		_, err = invAdmin.Exec(ctx, "REVOKE UPDATE (kind, max_attempts) ON app.river_job FROM invitations_worker")
		check(t, err)
		defer func() {
			_, err := invAdmin.Exec(ctx, "GRANT UPDATE (kind, max_attempts) ON app.river_job TO invitations_worker")
			check(t, err)
		}()
		deliverAndStop(t, baseCfg, jobID)
		info, err := stream.Info(ctx)
		check(t, err)
		if info.State.Msgs != 1 {
			t.Fatalf("after restoring access got %d messages, want one", info.State.Msgs)
		}
	})

	t.Run("invalid_config_and_broker_outage_preserve_obligation_and_deliver_to_subscriber", func(t *testing.T) {
		brokerSrv.Stop(t)

		invID, eventID, jobID := enqueueInvitation(t)
		expectJobUntouched(t, jobID)

		badCfg := baseCfg
		badCfg.JetStream.URL = "http://invalid-scheme:4222"
		_, pgBefore := pgSessions(t)
		if err := relayworker.Relay().Run(ctx, badCfg); !errors.Is(err, jetstream.ErrConfig) {
			t.Fatalf("invalid JetStream config = %v, want jetstream.ErrConfig", err)
		}
		awaitReleased(t, pgBefore+1, func(int64) bool { return true })
		expectJobUntouched(t, jobID)

		_, pgBefore = pgSessions(t)
		downCfg := relay.Config{
			Postgres:  cluster.Config("invitations_worker"),
			JetStream: brokerSrv.Config(broker.Publisher),
		}
		err := relayworker.Relay().Run(ctx, downCfg)
		if !errors.Is(err, jetstream.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stopped broker Run = %v, want jetstream.ErrUnavailable", err)
		}
		awaitReleased(t, pgBefore+1, func(int64) bool { return true })
		expectJobUntouched(t, jobID)

		brokerSrv.Restart(t)
		deliverAndStop(t, baseCfg, jobID)

		auditSub := runner.Subscriber{
			Owner:       "audit",
			ServiceName: "audit",
			Stream:      contract.Stream,
			Subject:     contract.Created.Subject,
			CheckAccess: func(checkCtx context.Context, pool *pgxpool.Pool) error {
				_, err := pool.Exec(checkCtx, "SELECT event_id, invitation_id FROM app.invitation_created LIMIT 0")
				return err
			},
			Apply: func(string) (inbox.Apply, error) { return audit.Apply, nil },
		}
		subCtx, stopSub := context.WithCancel(ctx)
		defer stopSub()
		subDone := make(chan error, 1)
		go func() {
			subDone <- auditSub.Run(subCtx, runner.Config{
				Postgres:        cluster.Config("audit_worker"),
				JetStream:       brokerSrv.Config(broker.Subscriber),
				LogicalConsumer: "audit",
				Durable:         "AUDIT_INVITATION_CREATED",
				Generation:      "g1",
			})
		}()
		awaitSQL(t, ctx, auditAdmin, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND (SELECT count(*)=1 FROM app.invitation_created WHERE event_id=$1 AND invitation_id=$2)`, eventID, invID)
		stopSub()
		check(t, <-subDone)
	})

	t.Run("partial_startup_cancel_caller_deadline_and_unknown_kind", func(t *testing.T) {
		_, _, jobID := enqueueInvitation(t)

		t.Run("river_access_sql_error", func(t *testing.T) {
			_, err := invAdmin.Exec(ctx, "ALTER TABLE app.river_job RENAME TO unavailable_river_job")
			check(t, err)
			_, pgBefore := pgSessions(t)
			_, natsBefore := natsProxy.Stats()
			runErr := relayworker.Relay().Run(ctx, baseCfg)
			_, err = invAdmin.Exec(ctx, "ALTER TABLE app.unavailable_river_job RENAME TO river_job")
			check(t, err)
			pg, ok := errors.AsType[*pgconn.PgError](runErr)
			if !ok || pg.Code != pgerrcode.UndefinedTable || errors.Is(runErr, jobs.ErrAccess) || ctx.Err() != nil {
				t.Fatalf("missing River table returned %v, want the original undefined table error", runErr)
			}
			awaitReleased(t, pgBefore+1, func(total int64) bool { return total == natsBefore })
			expectJobUntouched(t, jobID)
		})

		t.Run("nil_registry_rejected", func(t *testing.T) {
			pool, err := pgxpool.New(ctx, cluster.DSN("invitations_worker"))
			check(t, err)
			defer pool.Close()
			r := relayworker.Relay()
			r.Register = func(*relay.Worker) *jobs.Registry { return nil }
			publish := func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
				return nil, errors.New("unexpected publish")
			}
			if err := r.RunWithPublisher(ctx, pool, publish); !errors.Is(err, jobs.ErrRegistry) {
				t.Fatalf("nil registry = %v, want jobs.ErrRegistry", err)
			}
			expectJobUntouched(t, jobID)
		})

		t.Run("cancel_during_check_access", func(t *testing.T) {
			_, pgBefore := pgSessions(t)
			_, natsBefore := natsProxy.Stats()
			entered := make(chan struct{})
			r := relay.Runner{
				Owner:       "invitations",
				ServiceName: "invitations-relay",
				CheckAccess: func(checkCtx context.Context, pool *pgxpool.Pool) error {
					if err := pool.Ping(checkCtx); err != nil {
						return err
					}
					close(entered)
					<-checkCtx.Done()
					return jobs.ErrAccess
				},
				Authorize: producer.Routes().Authorize,
				Register:  relay.SingleQueue(1),
			}
			runCtx, stopRun := context.WithCancel(ctx)
			defer stopRun()
			done := make(chan error, 1)
			go func() { done <- r.Run(runCtx, baseCfg) }()
			select {
			case <-entered:
			case err := <-done:
				t.Fatalf("Run exited before CheckAccess entered: %v", err)
			}
			stopRun()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel during CheckAccess = %v, want context.Canceled", err)
			}
			awaitReleased(t, pgBefore+1, func(total int64) bool { return total == natsBefore })
			expectJobUntouched(t, jobID)
		})

		t.Run("cancel_and_deadline_during_jetstream_dial", func(t *testing.T) {
			var wg sync.WaitGroup
			defer wg.Wait()
			ln, err := net.Listen("tcp4", "127.0.0.1:0")
			check(t, err)
			defer ln.Close()
			stalledCfg := baseCfg
			stalledCfg.JetStream.URL = "tls://" + ln.Addr().String()

			accepted := make(chan struct{}, 2)
			holdCtx, releaseHold := context.WithCancel(ctx)
			defer releaseHold()
			wg.Go(func() {
				for {
					conn, acceptErr := ln.Accept()
					if acceptErr != nil {
						return
					}
					accepted <- struct{}{}
					wg.Go(func() {
						defer conn.Close()
						<-holdCtx.Done()
					})
				}
			})

			_, pgBefore := pgSessions(t)
			runCtx, stopRun := context.WithCancel(ctx)
			defer stopRun()
			done := make(chan error, 1)
			go func() { done <- relayworker.Relay().Run(runCtx, stalledCfg) }()
			select {
			case <-accepted:
			case err := <-done:
				t.Fatalf("Run exited before stalled dial accept: %v", err)
			}
			stopRun()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel during stalled JetStream dial = %v, want context.Canceled", err)
			}
			awaitReleased(t, pgBefore+1, func(int64) bool { return true })
			expectJobUntouched(t, jobID)

			_, pgBefore = pgSessions(t)
			shortCtx, stopShort := context.WithTimeout(ctx, 250*time.Millisecond)
			defer stopShort()
			err = relayworker.Relay().Run(shortCtx, stalledCfg)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, jetstream.ErrUnavailable) {
				t.Fatalf("caller deadline during stalled JetStream dial = %v, want context.DeadlineExceeded", err)
			}
			awaitReleased(t, pgBefore+1, func(int64) bool { return true })
			expectJobUntouched(t, jobID)
			releaseHold()
		})

		t.Run("cancel_during_river_startup_unwinds_pg_and_nats", func(t *testing.T) {
			lockConn, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
			check(t, err)
			defer lockConn.Close(context.Background())
			lockTx, err := lockConn.Begin(ctx)
			check(t, err)
			_, err = lockTx.Exec(ctx, "LOCK TABLE app.river_job IN ACCESS EXCLUSIVE MODE")
			check(t, err)
			defer func() { _ = lockTx.Rollback(context.Background()) }()

			lockCfg := baseCfg
			lockCfg.Postgres.MaxConns = 1
			r := relay.Runner{
				Owner:       "invitations",
				ServiceName: "invitations-relay",
				CheckAccess: func(checkCtx context.Context, pool *pgxpool.Pool) error {
					if err := producer.Routes().CheckAccess(checkCtx, pool); err != nil {
						return err
					}
					_, err := pool.Exec(checkCtx, "SET lock_timeout = '10s'; SET statement_timeout = '10s'")
					return err
				},
				Authorize: producer.Routes().Authorize,
				Register:  relay.SingleQueue(1),
			}

			_, pgBefore := pgSessions(t)
			_, natsBefore := natsProxy.Stats()
			runCtx, stopRun := context.WithCancel(ctx)
			defer stopRun()
			done := make(chan error, 1)
			go func() { done <- r.Run(runCtx, lockCfg) }()

			deadline := time.Now().Add(5 * time.Second)
			for {
				select {
				case err := <-done:
					t.Fatalf("Run exited before retained-kind query blocked: %v", err)
				default:
				}
				var waiting bool
				check(t, invAdmin.QueryRow(ctx, `SELECT EXISTS(
					SELECT FROM pg_stat_activity
					WHERE datname = 'invitations' AND usename = 'invitations_worker'
					  AND wait_event_type = 'Lock' AND query LIKE '%app.river_job%'
				)`).Scan(&waiting))
				natsOpen, natsTotal := natsProxy.Stats()
				if waiting && natsOpen > 0 && natsTotal > natsBefore {
					break
				}
				if time.Now().After(deadline) {
					stopRun()
					t.Fatalf("timed out waiting for blocked River startup: waiting=%t natsOpen=%d natsTotal=%d", waiting, natsOpen, natsTotal)
				}
				time.Sleep(15 * time.Millisecond)
			}
			stopRun()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel during River retained-kind query = %v, want context.Canceled", err)
			}
			check(t, lockTx.Rollback(ctx))
			awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
			expectJobUntouched(t, jobID)
		})

		t.Run("unknown_retained_kind_unwinds_and_recovers", func(t *testing.T) {
			_, err := invAdmin.Exec(ctx, `INSERT INTO app.river_job (kind, queue, args, state, attempt, max_attempts)
				VALUES ('unknown_invitations_v9', 'other', '{}', 'available', 0, 5)`)
			check(t, err)
			_, pgBefore := pgSessions(t)
			_, natsBefore := natsProxy.Stats()
			if err := relayworker.Relay().Run(ctx, baseCfg); !errors.Is(err, jobs.ErrUnknownKind) {
				t.Fatalf("unknown retained kind Run = %v, want jobs.ErrUnknownKind", err)
			}
			awaitReleased(t, pgBefore+1, func(total int64) bool { return total > natsBefore })
			expectJobUntouched(t, jobID)

			_, err = invAdmin.Exec(ctx, `DELETE FROM app.river_job WHERE kind = 'unknown_invitations_v9'`)
			check(t, err)
			deliverAndStop(t, baseCfg, jobID)
		})
	})

	t.Run("real_binary_telemetry_and_paused_broker_drain_diagnostic", func(t *testing.T) {
		bin := filepath.Join(t.TempDir(), "invitations-relay")
		build := exec.CommandContext(ctx, "go", "build", "-mod=readonly", "-o", bin, "../events/cmd/worker")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build invitations relay: %v\n%s", err, out)
		}

		var sawTraces, sawMetrics, sawRiverSpan, sawPublishSpan, sawPoolMetric, sawAttemptMetric atomic.Bool
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			var reader io.Reader = req.Body
			if req.Header.Get("Content-Encoding") == "gzip" {
				gz, gzErr := gzip.NewReader(req.Body)
				if gzErr != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				defer gz.Close()
				reader = gz
			}
			body, readErr := io.ReadAll(reader)
			if readErr != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if bytes.Contains(body, []byte("invitations-relay")) {
				switch req.URL.Path {
				case "/v1/traces":
					sawTraces.Store(true)
					if bytes.Contains(body, []byte("river.attempt")) {
						sawRiverSpan.Store(true)
					}
					if bytes.Contains(body, []byte("outbox.publish")) {
						sawPublishSpan.Store(true)
					}
				case "/v1/metrics":
					sawMetrics.Store(true)
					if bytes.Contains(body, []byte("db_pool_connections")) {
						sawPoolMetric.Store(true)
					}
					if bytes.Contains(body, []byte("jobs_attempts_total")) {
						sawAttemptMetric.Store(true)
					}
				}
			}
			w.WriteHeader(http.StatusOK)
		}))
		srv.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
		srv.StartTLS()
		defer srv.Close()

		caPath := filepath.Join(t.TempDir(), "otel-ca.pem")
		check(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))

		_, _, jobID := enqueueInvitation(t)
		cfgBytes, err := json.Marshal(map[string]any{
			"Postgres":  cluster.Config("invitations_worker"),
			"JetStream": brokerSrv.Config(broker.Publisher),
			"Telemetry": map[string]any{
				"Enabled":          true,
				"Endpoint":         strings.TrimPrefix(srv.URL, "https://"),
				"CAFile":           caPath,
				"SampleRatio":      1,
				"ExportIntervalMs": 100,
			},
		})
		check(t, err)
		cfgPath := filepath.Join(t.TempDir(), "worker.yaml")
		check(t, os.WriteFile(cfgPath, cfgBytes, 0o600))

		var stdout, stderr bytes.Buffer
		cmd := exec.CommandContext(ctx, bin, "-f", cfgPath)
		cmd.Env = []string{}
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		check(t, cmd.Start())
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		awaitSQL(t, ctx, invAdmin, `SELECT state='completed' FROM app.river_job WHERE id=$1`, jobID)
		awaitCond(t, ctx, "pool metric exported before stop", sawPoolMetric.Load)
		check(t, cmd.Process.Signal(syscall.SIGTERM))
		if err := cmd.Wait(); err != nil {
			t.Fatalf("invitations relay clean stop failed: %v stderr=%q", err, stderr.String())
		}
		if stderr.Len() != 0 {
			t.Fatalf("unexpected stderr on clean stop: %q", stderr.String())
		}
		if !sawTraces.Load() || !sawMetrics.Load() || !sawRiverSpan.Load() || !sawPublishSpan.Load() ||
			!sawPoolMetric.Load() || !sawAttemptMetric.Load() {
			t.Fatalf("missing telemetry export: traces=%t metrics=%t river=%t publish=%t pool=%t attempts=%t",
				sawTraces.Load(), sawMetrics.Load(), sawRiverSpan.Load(), sawPublishSpan.Load(),
				sawPoolMetric.Load(), sawAttemptMetric.Load())
		}

		const flagCanary = "SECRET_INV_FLAG_CANARY"
		badFlagCmd := exec.CommandContext(ctx, bin, "--"+flagCanary+"=1")
		badFlagCmd.Env = []string{}
		badOut, badErr := badFlagCmd.CombinedOutput()
		if badErr == nil || string(badOut) != "invitations relay failed worker_config_invalid\n" || strings.Contains(string(badOut), flagCanary) {
			t.Fatalf("unknown flag got err=%v out=%q", badErr, badOut)
		}

		noTelBytes, err := json.Marshal(map[string]any{
			"Postgres":  cluster.Config("invitations_worker"),
			"JetStream": brokerSrv.Config(broker.Publisher),
		})
		check(t, err)
		noTelPath := filepath.Join(t.TempDir(), "worker-notel.yaml")
		check(t, os.WriteFile(noTelPath, noTelBytes, 0o600))

		_, _, drainJobID := enqueueInvitation(t)
		var drainErrBuf bytes.Buffer
		drainCmd := exec.CommandContext(ctx, bin, "-f", noTelPath)
		drainCmd.Env = []string{}
		drainCmd.Stderr = &drainErrBuf
		check(t, drainCmd.Start())
		t.Cleanup(func() {
			if drainCmd.ProcessState == nil {
				_ = drainCmd.Process.Kill()
				_ = drainCmd.Wait()
			}
		})
		awaitSQL(t, ctx, invAdmin, `SELECT state='completed' FROM app.river_job WHERE id=$1`, drainJobID)
		brokerSrv.Pause(t)
		check(t, drainCmd.Process.Signal(syscall.SIGTERM))
		waitErr := drainCmd.Wait()
		if waitErr == nil || drainCmd.ProcessState.ExitCode() != 1 || drainErrBuf.String() != "invitations relay failed jetstream_drain\n" {
			t.Fatalf("paused broker drain got err=%v code=%v stderr=%q", waitErr, drainCmd.ProcessState, drainErrBuf.String())
		}
	})

	t.Run("graceful_shutdown_and_drain_timeout_resource_ownership", func(t *testing.T) {
		freshBroker := broker.StartInvitations(t)
		freshRawCfg := freshBroker.Config(broker.Publisher)
		freshURL, err := url.Parse(freshRawCfg.URL)
		check(t, err)
		freshProxy := startRelayCountingProxy(t, freshURL.Host)
		freshJS := freshRawCfg
		freshJS.URL = "tls://" + freshProxy.Addr()
		freshCfg := relay.Config{
			Postgres:  cluster.Config("invitations_worker"),
			JetStream: freshJS,
		}

		t.Run("graceful_stop_waits_for_admitted_publish", func(t *testing.T) {
			_, _, jobID := enqueueInvitation(t)
			inPublish := make(chan struct{})
			releasePublish := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releasePublish) }) }
			defer release()

			r := relayworker.Relay()
			r.Register = func(w *relay.Worker) *jobs.Registry {
				orig := w.Publish
				w.Publish = func(workCtx context.Context, stream string, msg *nats.Msg) (*js.PubAck, error) {
					close(inPublish)
					<-releasePublish
					return orig(workCtx, stream, msg)
				}
				return relay.SingleQueue(1)(w)
			}
			runCtx, stopRun := context.WithCancel(ctx)
			defer stopRun()
			done := make(chan error, 1)
			go func() { done <- r.Run(runCtx, freshCfg) }()
			select {
			case <-inPublish:
			case err := <-done:
				t.Fatalf("Run exited before publish entered: %v", err)
			}
			stopRun()
			select {
			case err := <-done:
				t.Fatalf("Run exited before admitted publish finished: %v", err)
			case <-time.After(150 * time.Millisecond):
			}
			pgOpen, _ := pgSessions(t)
			natsOpen, _ := freshProxy.Stats()
			if pgOpen == 0 || natsOpen == 0 {
				t.Fatalf("resources closed while publish active: pgOpen=%d natsOpen=%d", pgOpen, natsOpen)
			}
			release()
			check(t, <-done)
			awaitSQL(t, ctx, invAdmin, `SELECT state='completed' FROM app.river_job WHERE id=$1`, jobID)
			awaitCond(t, ctx, "fresh proxy and pg released", func() bool {
				pgOpen, _ := pgSessions(t)
				natsOpen, _ := freshProxy.Stats()
				return pgOpen == 0 && natsOpen == 0
			})
		})

		t.Run("drain_timeout_leaves_resources_open_and_fails", func(t *testing.T) {
			exe, err := os.Executable()
			check(t, err)
			cfgBytes, err := json.Marshal(freshCfg)
			check(t, err)
			cfgPath := filepath.Join(t.TempDir(), "drain-timeout.yaml")
			check(t, os.WriteFile(cfgPath, cfgBytes, 0o600))

			baseEnv := make([]string, 0, len(os.Environ()))
			for _, entry := range os.Environ() {
				if !strings.HasPrefix(entry, "PG") {
					baseEnv = append(baseEnv, entry)
				}
			}

			_, _, runJobID := enqueueInvitation(t)
			enteredRun := filepath.Join(t.TempDir(), "entered-run")
			returnedRun := filepath.Join(t.TempDir(), "returned-run")
			runCmd := exec.CommandContext(ctx, exe, "-test.run=^TestInvitationRelayDrainTimeoutSubprocess$")
			runCmd.Env = append(append([]string(nil), baseEnv...),
				"INV_RELAY_DRAIN_MODE=run",
				"INV_RELAY_DRAIN_CFG="+cfgPath,
				"INV_RELAY_ENTERED_FILE="+enteredRun,
				"INV_RELAY_RETURNED_FILE="+returnedRun,
			)
			stdin, err := runCmd.StdinPipe()
			check(t, err)
			var runOut bytes.Buffer
			runCmd.Stdout = &runOut
			runCmd.Stderr = &runOut
			check(t, runCmd.Start())
			runDone := make(chan struct{})
			var runWaitErr error
			go func() {
				runWaitErr = runCmd.Wait()
				close(runDone)
			}()
			killRun := func() {
				_ = stdin.Close()
				_ = runCmd.Process.Kill()
			}
			t.Cleanup(func() {
				_ = stdin.Close()
				select {
				case <-runDone:
				default:
					_ = runCmd.Process.Kill()
					<-runDone
				}
			})

			awaitFileOrExit := func(path, desc string, done <-chan struct{}, waitErr *error, kill func(), out *bytes.Buffer) {
				t.Helper()
				deadline := time.Now().Add(15 * time.Second)
				for {
					if _, err := os.Stat(path); err == nil {
						return
					}
					select {
					case <-done:
						t.Fatalf("subprocess exited before %s: err=%v out=%q", desc, *waitErr, out.String())
					default:
					}
					if time.Now().After(deadline) {
						kill()
						<-done
						t.Fatalf("timed out waiting for %s; err=%v out=%q", desc, *waitErr, out.String())
					}
					time.Sleep(15 * time.Millisecond)
				}
			}

			awaitFileOrExit(enteredRun, "blocked publish entry", runDone, &runWaitErr, killRun, &runOut)
			_, err = io.WriteString(stdin, "stop\n")
			check(t, err)
			awaitFileOrExit(returnedRun, "ErrDrainTimeout return", runDone, &runWaitErr, killRun, &runOut)
			time.Sleep(150 * time.Millisecond)

			pgOpen, _ := pgSessions(t)
			natsOpen, _ := freshProxy.Stats()
			if pgOpen == 0 || natsOpen == 0 {
				t.Fatalf("resources closed under active handler on ErrDrainTimeout: pgOpen=%d natsOpen=%d", pgOpen, natsOpen)
			}
			check(t, stdin.Close())
			<-runDone
			if runWaitErr != nil {
				t.Fatalf("drain-timeout run subprocess failed: %v out=%q", runWaitErr, runOut.String())
			}
			_, err = invAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', finalized_at=now() WHERE id=$1`, runJobID)
			check(t, err)

			_, _, mainJobID := enqueueInvitation(t)
			enteredMain := filepath.Join(t.TempDir(), "entered-main")
			mainCmd := exec.CommandContext(ctx, exe, "-test.run=^TestInvitationRelayDrainTimeoutSubprocess$")
			mainCmd.Env = append(append([]string(nil), baseEnv...),
				"INV_RELAY_DRAIN_MODE=main",
				"INV_RELAY_DRAIN_CFG="+cfgPath,
				"INV_RELAY_ENTERED_FILE="+enteredMain,
			)
			var mainStderr bytes.Buffer
			mainCmd.Stderr = &mainStderr
			check(t, mainCmd.Start())
			mainDone := make(chan struct{})
			var mainWaitErr error
			go func() {
				mainWaitErr = mainCmd.Wait()
				close(mainDone)
			}()
			killMain := func() {
				_ = mainCmd.Process.Kill()
			}
			t.Cleanup(func() {
				select {
				case <-mainDone:
				default:
					_ = mainCmd.Process.Kill()
					<-mainDone
				}
			})

			awaitFileOrExit(enteredMain, "Main blocked publish entry", mainDone, &mainWaitErr, killMain, &mainStderr)
			check(t, mainCmd.Process.Signal(syscall.SIGTERM))
			<-mainDone
			if mainWaitErr == nil || mainCmd.ProcessState == nil || mainCmd.ProcessState.ExitCode() != 1 ||
				mainStderr.String() != "invitations relay failed job_drain_timeout\n" {
				t.Fatalf("Main drain timeout got err=%v state=%v stderr=%q", mainWaitErr, mainCmd.ProcessState, mainStderr.String())
			}
			_, err = invAdmin.Exec(ctx, `UPDATE app.river_job SET state='discarded', finalized_at=now() WHERE id=$1`, mainJobID)
			check(t, err)
		})
	})
}

func TestInvitationRelayDrainTimeoutSubprocess(t *testing.T) {
	mode := os.Getenv("INV_RELAY_DRAIN_MODE")
	if mode == "" {
		return
	}
	cfgPath := os.Getenv("INV_RELAY_DRAIN_CFG")
	enteredFile := os.Getenv("INV_RELAY_ENTERED_FILE")
	returnedFile := os.Getenv("INV_RELAY_RETURNED_FILE")

	r := relayworker.Relay()
	r.Register = func(w *relay.Worker) *jobs.Registry {
		w.Publish = func(context.Context, string, *nats.Msg) (*js.PubAck, error) {
			if err := os.WriteFile(enteredFile, []byte("entered\n"), 0o600); err != nil {
				return nil, err
			}
			select {}
		}
		reg := jobs.NewRegistry()
		reg.SetStopBudget(150*time.Millisecond, 350*time.Millisecond)
		jobs.Register(reg, outbox.Queue, 1, w)
		return reg
	}

	switch mode {
	case "main":
		origArgs := os.Args
		t.Cleanup(func() { os.Args = origArgs })
		os.Args = []string{"invitations-relay", "-f", cfgPath}
		r.Main(cfgPath)
	case "run":
		var cfg relay.Config
		if err := local.LoadWithOptional(cfgPath, &cfg); err != nil {
			t.Fatal(err)
		}
		runCtx, stopRun := context.WithCancel(t.Context())
		defer stopRun()
		allowExit := make(chan struct{})
		go func() {
			buf := make([]byte, 64)
			_, _ = os.Stdin.Read(buf)
			stopRun()
			_, _ = io.Copy(io.Discard, os.Stdin)
			close(allowExit)
		}()
		err := r.Run(runCtx, cfg)
		if !errors.Is(err, jobs.ErrDrainTimeout) {
			t.Fatalf("Run returned %v, want jobs.ErrDrainTimeout", err)
		}
		if err := os.WriteFile(returnedFile, []byte("returned\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		<-allowExit
	}
}
