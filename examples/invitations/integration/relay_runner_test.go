//go:build integration

package integration_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/events/audit"
	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/examples/invitations/events/producer"
	relayworker "example.com/backend/examples/invitations/events/worker"
	"example.com/backend/internal/platform/inbox/consume"
	"example.com/backend/internal/platform/inbox/runner"
	"example.com/backend/internal/platform/jobs"
	"example.com/backend/internal/platform/outbox/relay"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationRelayRunnerLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../events")

	auditMigDir := t.TempDir()
	const auditRoot = "../../messaging/audit"
	check(t, os.CopyFS(auditMigDir, os.DirFS(auditRoot+"/migrations")))
	auditInvSQL, err := os.ReadFile("../events/audit/00004_invitations.sql")
	check(t, err)
	check(t, os.WriteFile(filepath.Join(auditMigDir, "00004_invitations.sql"), auditInvSQL, 0o600))
	auditVerifySQL, err := os.ReadFile(auditRoot + "/verify.sql")
	check(t, err)
	cluster.Prepare(t, "audit", "worker")
	_, err = migrate.Run(ctx, migrate.Options{
		Owner: "audit", Roles: []string{"worker"}, Migrations: os.DirFS(auditMigDir),
		VerifySQL: string(auditVerifySQL), Config: cluster.Config("audit_migrator"),
	})
	check(t, err)

	invAdmin := connectConn(t, cluster.AdminDSN("invitations"))
	auditAdmin := connectConn(t, cluster.AdminDSN("audit"))
	writer := connectConn(t, cluster.DSN("invitations_app"))
	recordInv, err := producer.New()
	check(t, err)

	brokerSrv := broker.StartInvitations(t)
	baseCfg := relay.Config{
		Postgres:  cluster.Config("invitations_worker"),
		JetStream: brokerSrv.Config(broker.Publisher),
	}

	enqueueInvitation := func(t *testing.T) (invID, eventID string, jobID int64) {
		t.Helper()
		invID = uuid.NewV7().String()
		check(t, pgx.BeginFunc(ctx, writer, func(tx pgx.Tx) error {
			return recordInv(ctx, tx, invID)
		}))
		check(t, invAdmin.QueryRow(ctx, `SELECT id, args->>'event_id' FROM app.river_job
			WHERE queue='publish' AND args#>>'{immutable_attributes,ce-subject,0}'=$1`, invID).Scan(&jobID, &eventID))
		return invID, eventID, jobID
	}

	deliverAndStop := func(t *testing.T, cfg relay.Config, jobID int64) {
		t.Helper()
		done, errFn, stopRun := startBackground(t, ctx, func(runCtx context.Context) error {
			return relayworker.Relay().Run(runCtx, cfg)
		})
		awaitSQLOrDone(t, ctx, invAdmin, done, errFn, 15*time.Second, 25*time.Millisecond, `SELECT state='completed' AND metadata->'publication'->>'stream'='INVITATIONS'
			AND (metadata->'publication'->>'sequence')::bigint > 0 FROM app.river_job WHERE id=$1`, jobID)
		check(t, stopRun())
	}

	t.Run("revoked_binding_grant_tampered_binding_and_audit_delivery", func(t *testing.T) {
		invID, eventID, jobID := enqueueInvitation(t)
		recovery := connect(t, brokerSrv, broker.Recovery)
		stream, err := recovery.JS.Stream(ctx, contract.Stream)
		check(t, err)

		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		check(t, err)
		var dialed atomic.Bool
		var acceptWG sync.WaitGroup
		acceptWG.Go(func() {
			if c, err := ln.Accept(); err == nil {
				dialed.Store(true)
				_ = c.Close()
			}
		})
		defer func() {
			_ = ln.Close()
			acceptWG.Wait()
		}()

		_, err = invAdmin.Exec(ctx, "REVOKE SELECT (binding) ON app.outbox_publication FROM invitations_worker")
		check(t, err)
		defer func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_, _ = invAdmin.Exec(cleanCtx, "GRANT SELECT (binding) ON app.outbox_publication TO invitations_worker")
		}()
		deniedCfg := baseCfg
		deniedCfg.JetStream.URL = "tls://" + ln.Addr().String()
		if runErr := relayworker.Relay().Run(ctx, deniedCfg); !errors.Is(runErr, jobs.ErrAccess) {
			t.Fatalf("Run with revoked binding grant = %v, want jobs.ErrAccess", runErr)
		}
		if dialed.Load() {
			t.Fatal("revoked relay dialed JetStream")
		}
		_, err = invAdmin.Exec(ctx, "GRANT SELECT (binding) ON app.outbox_publication TO invitations_worker")
		check(t, err)

		var binding []byte
		check(t, invAdmin.QueryRow(ctx, "SELECT binding FROM app.outbox_publication WHERE event_id=$1", eventID).Scan(&binding))
		_, err = invAdmin.Exec(ctx, "UPDATE app.outbox_publication SET binding=$1 WHERE event_id=$2", make([]byte, 32), eventID)
		check(t, err)

		vetoDone, vetoErrFn, stopVeto := startBackground(t, ctx, func(vetoCtx context.Context) error {
			return relayworker.Relay().Run(vetoCtx, baseCfg)
		})
		awaitSQLOrDone(t, ctx, invAdmin, vetoDone, vetoErrFn, 15*time.Second, 25*time.Millisecond, `SELECT state='retryable' AND errors[1]->>'error'='publication_not_authorized'
			FROM app.river_job WHERE id=$1`, jobID)
		check(t, stopVeto())
		info, err := stream.Info(ctx)
		check(t, err)
		if info.State.Msgs != 0 {
			t.Fatalf("tampered binding published %d messages, want 0", info.State.Msgs)
		}

		_, err = invAdmin.Exec(ctx, "UPDATE app.outbox_publication SET binding=$1 WHERE event_id=$2", binding, eventID)
		check(t, err)
		_, err = invAdmin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE id=$1", jobID)
		check(t, err)
		_, err = invAdmin.Exec(ctx, "REVOKE UPDATE (kind, max_attempts) ON app.river_job FROM invitations_worker")
		check(t, err)
		defer func() {
			cleanCtx, cleanCancel := cleanupCtx(t)
			defer cleanCancel()
			_, err := invAdmin.Exec(cleanCtx, "GRANT UPDATE (kind, max_attempts) ON app.river_job TO invitations_worker")
			check(t, err)
		}()
		deliverAndStop(t, baseCfg, jobID)
		info, err = stream.Info(ctx)
		check(t, err)
		if info.State.Msgs != 1 {
			t.Fatalf("after restoring binding got %d messages, want 1", info.State.Msgs)
		}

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
		subDone, subErrFn, stopSub := startBackground(t, ctx, func(subCtx context.Context) error {
			return auditSub.Run(subCtx, runner.Config{
				Postgres:        cluster.Config("audit_worker"),
				JetStream:       brokerSrv.Config(broker.Subscriber),
				LogicalConsumer: "audit",
				Durable:         "AUDIT_INVITATION_CREATED",
				Generation:      "g1",
			})
		})
		awaitSQLOrDone(t, ctx, auditAdmin, subDone, subErrFn, 15*time.Second, 25*time.Millisecond, `SELECT (SELECT count(*)=1 FROM app.inbox WHERE event_id=$1)
			AND (SELECT count(*)=1 FROM app.invitation_created WHERE event_id=$1 AND invitation_id=$2)`, eventID, invID)
		check(t, stopSub())
	})

	t.Run("real_binary_telemetry_and_flag_redaction", func(t *testing.T) {
		bin := buildBinary(t, t.TempDir(), "invitations-relay", "../events/cmd/worker")

		var sawTraces, sawMetrics, sawRiverSpan, sawPublishSpan, sawPoolMetric, sawAttemptMetric atomic.Bool
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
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

		caPath := filepath.Join(t.TempDir(), "otel-ca.pem")
		check(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))

		_, _, jobID := enqueueInvitation(t)
		cfgPath := writeJSONFile(t, t.TempDir(), "worker.yaml", map[string]any{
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

		proc := probe.StartProcess(t, probe.ProcessConfig{Env: []string{}, WaitDelay: 8 * time.Second}, bin, "-f", cfgPath)
		awaitSQLOrDone(t, ctx, invAdmin, proc.Done(), proc.Wait, 15*time.Second, 25*time.Millisecond, `SELECT state='completed' FROM app.river_job WHERE id=$1`, jobID)
		awaitCondOrDone(t, ctx, "pool metric exported before stop", proc.Done(), proc.Wait, sawPoolMetric.Load)
		if err := proc.Stop(); err != nil {
			t.Fatalf("invitations relay clean stop failed: %v stderr=%q", err, proc.Stderr())
		}
		if proc.Stderr() != "" {
			t.Fatalf("unexpected stderr on clean stop: %q", proc.Stderr())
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
	})
}
