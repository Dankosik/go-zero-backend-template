//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestInvitationMailProcessCrashAndNetworkRecovery(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	defer admin.Close(t.Context())
	appPool, err := postgres.NewPool(ctx, "invitations", cluster.Config("invitations_app"))
	check(t, err)
	defer appPool.Close()
	workerCfg := cluster.Config("invitations_worker")
	workerPool, err := postgres.NewWorkerPool(ctx, "invitations", workerCfg)
	check(t, err)
	defer workerPool.Close()
	enqueue, err := producer.New()
	check(t, err)

	workerBin := filepath.Join(t.TempDir(), "invitations-worker")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", workerBin, "../jobs/cmd/worker").CombinedOutput(); err != nil {
		t.Fatalf("build invitations worker: %v\n%s", err, out)
	}

	const fromAddr = "Invitations <no-reply@example.test>"

	createInvitation := func(tb *testing.T, email string) (string, string) {
		tb.Helper()
		invID := uuid.New().String()
		tx, err := appPool.Begin(ctx)
		check(tb, err)
		_, err = tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), $2)`, invID, email)
		if err == nil {
			err = enqueue(ctx, tx, invID)
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			tb.Fatal(err)
		}
		check(tb, tx.Commit(ctx))
		var deliveryID string
		check(tb, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&deliveryID))
		return invID, deliveryID
	}

	type workerProc struct {
		cmd     *exec.Cmd
		stderr  *bytes.Buffer
		done    chan struct{}
		waitErr error
	}
	startWorkerProc := func(tb *testing.T, cfgPath string) *workerProc {
		tb.Helper()
		var stderr bytes.Buffer
		cmd := exec.CommandContext(ctx, workerBin, "-f", cfgPath)
		cmd.Stderr = &stderr
		check(tb, cmd.Start())
		p := &workerProc{cmd: cmd, stderr: &stderr, done: make(chan struct{})}
		go func() {
			p.waitErr = cmd.Wait()
			close(p.done)
		}()
		tb.Cleanup(func() {
			select {
			case <-p.done:
			default:
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
				<-p.done
			}
		})
		return p
	}

	stopWorkerGracefully := func(tb *testing.T, p *workerProc) {
		tb.Helper()
		check(tb, p.cmd.Process.Signal(syscall.SIGTERM))
		<-p.done
		if p.waitErr != nil {
			tb.Fatalf("worker graceful shutdown failed: %v stderr=%q", p.waitErr, p.stderr.String())
		}
	}

	prov := mailtest.Start(t)
	mailCfg := prov.Config(fromAddr)
	mailCfg.MaxWorkers = 1
	workerClient, err := resend.New(mailCfg)
	check(t, err)
	t.Cleanup(workerClient.CloseIdleConnections)

	rawCfg, err := json.Marshal(map[string]any{"Postgres": workerCfg, "Mail": mailCfg})
	check(t, err)
	cfgPath := filepath.Join(t.TempDir(), "worker.yaml")
	check(t, os.WriteFile(cfgPath, rawCfg, 0o600))

	inspectHandler := mailrecover.Handler{
		Prepare:            prepare.Prepare,
		Transport:          workerClient,
		CheckAccess:        prepare.CheckSourceAccess,
		DispatchSettleWait: 10 * time.Millisecond,
	}

	for _, tc := range []struct {
		name        string
		email       string
		mutateAfter func(t *testing.T, invID string)
		wantStatus  string
		wantErrCode string
		wantJob     string
		wantPosts   int
		wantReplay  bool
		wantHashOK  bool
	}{
		{
			name:       "unchanged_replays_within_window",
			email:      "crash-unchanged@example.test",
			wantStatus: "accepted",
			wantJob:    "completed",
			wantPosts:  2,
			wantReplay: true,
			wantHashOK: true,
		},
		{
			name:  "recipient_changed_after_crash_escalates_without_second_post",
			email: "crash-before-edit@example.test",
			mutateAfter: func(t *testing.T, invID string) {
				_, err := admin.Exec(ctx, "UPDATE app.invitations SET email='crash-after-edit@example.test' WHERE id=$1", invID)
				check(t, err)
			},
			wantStatus:  "needs_reconciliation",
			wantErrCode: "mail_conflict",
			wantJob:     "cancelled",
			wantPosts:   1,
			wantHashOK:  false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invID, delID := createInvitation(t, tc.email)
			acceptedCh, releaseResp := prov.HoldNextAccept(delID)
			defer releaseResp()

			proc1 := startWorkerProc(t, cfgPath)
			select {
			case <-acceptedCh:
			case <-proc1.done:
				t.Fatalf("worker exited before provider acceptance: %v stderr=%q", proc1.waitErr, proc1.stderr.String())
			case <-time.After(15 * time.Second):
				_ = proc1.cmd.Process.Kill()
				<-proc1.done
				t.Fatalf("worker did not reach provider acceptance; stderr=%q", proc1.stderr.String())
			}
			check(t, proc1.cmd.Process.Kill())
			<-proc1.done
			releaseResp()

			storedRec, ok := prov.ByKey(delID)
			if !ok {
				t.Fatal("provider did not receive the delivery ID as Idempotency-Key")
			}
			wantHash := sha256.Sum256(append([]byte(delID+"\x00"), storedRec.RawBody...))
			var sent struct {
				To      []string          `json:"to"`
				From    string            `json:"from"`
				Subject string            `json:"subject"`
				Text    string            `json:"text"`
				HTML    string            `json:"html"`
				Headers map[string]string `json:"headers"`
			}
			check(t, json.Unmarshal(storedRec.RawBody, &sent))
			rendered, err := prepare.RenderInvitation(1, invID)
			check(t, err)
			if len(sent.To) != 1 || sent.To[0] != tc.email || sent.From != fromAddr ||
				sent.Subject != rendered.Subject || sent.Text != rendered.Text || sent.HTML != rendered.HTML ||
				sent.Headers["X-Entity-Ref-ID"] != delID ||
				!slices.Contains(storedRec.Tags, resend.Tag{Name: "delivery_id", Value: delID}) ||
				!slices.Contains(storedRec.Tags, resend.Tag{Name: "template", Value: "invitation_v1"}) {
				t.Fatal("provider received a different invitation")
			}

			var (
				deliveryKey string
				status      string
				dedupeScope string
				savedHash   []byte
				attemptCnt  int64
				firstAt     *time.Time
				lastAt      *time.Time
				uncertainAt *time.Time
				providerID  *string
				jobState    string
				jobAttempt  int
			)
			check(t, admin.QueryRow(ctx, `SELECT d.delivery_key, d.status, d.dedupe_scope, d.request_sha256,
				d.attempt_count, d.first_attempted_at, d.last_attempted_at, d.uncertain_since,
				d.provider_message_id, j.state::text, j.attempt
				FROM app.mail_deliveries d
				JOIN app.river_job j ON j.args->>'delivery_id' = d.delivery_id::text
				WHERE d.delivery_id = $1`, delID).Scan(
				&deliveryKey, &status, &dedupeScope, &savedHash,
				&attemptCnt, &firstAt, &lastAt, &uncertainAt,
				&providerID, &jobState, &jobAttempt,
			))
			if deliveryKey != "invitation:"+invID || status != "dispatching" ||
				dedupeScope != workerClient.DedupeScope() || !bytes.Equal(savedHash, wantHash[:]) ||
				attemptCnt != 1 || firstAt == nil || lastAt == nil || uncertainAt != nil ||
				providerID != nil || jobState != "running" || jobAttempt != 1 {
				t.Fatalf("unexpected stranded row after SIGKILL: key=%q status=%q scope=%q hashMatch=%v attempt=%d first=%v last=%v unc=%v pid=%v job=%s/%d",
					deliveryKey, status, dedupeScope, bytes.Equal(savedHash, wantHash[:]),
					attemptCnt, firstAt, lastAt, uncertainAt, providerID, jobState, jobAttempt)
			}
			if prov.CallsFor(delID) != 1 {
				t.Fatalf("after SIGKILL provider posts=%d, want 1", prov.CallsFor(delID))
			}

			if tc.mutateAfter != nil {
				tc.mutateAfter(t, invID)
			}

			inspected, err := mailrecover.Inspect(ctx, workerPool, delID, inspectHandler)
			check(t, err)
			if !inspected.HadUncertain || inspected.Status != "dispatching" || inspected.AttemptCount != 1 ||
				inspected.DedupeScope != workerClient.DedupeScope() ||
				inspected.ScopeMatches == nil || !*inspected.ScopeMatches ||
				inspected.WithinDedupeWindow == nil || !*inspected.WithinDedupeWindow ||
				inspected.HashMatches == nil || *inspected.HashMatches != tc.wantHashOK {
				t.Fatalf("unexpected Inspect after SIGKILL: %+v", inspected)
			}

			_, err = admin.Exec(ctx, `UPDATE app.river_job
				SET state='available', scheduled_at=now()
				WHERE args->>'delivery_id'=$1 AND state='running'`, delID)
			check(t, err)

			proc2 := startWorkerProc(t, cfgPath)
			pgtest.AwaitSQL(t, admin, 20*time.Second, 20*time.Millisecond,
				`SELECT d.status=$2 AND j.state=$3
				FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
				WHERE d.delivery_id=$1`, delID, tc.wantStatus, tc.wantJob)
			stopWorkerGracefully(t, proc2)

			_, acceptedAfter := prov.ByKey(delID)
			if prov.CallsFor(delID) != tc.wantPosts || !acceptedAfter {
				t.Fatalf("after restart provider counts posts=%d accepted=%v, want %d and true",
					prov.CallsFor(delID), acceptedAfter, tc.wantPosts)
			}

			finalInspected, err := mailrecover.Inspect(ctx, workerPool, delID, inspectHandler)
			check(t, err)
			if finalInspected.Status != tc.wantStatus || finalInspected.JobState != tc.wantJob ||
				finalInspected.UncertainSince == nil {
				t.Fatalf("unexpected final Inspect: %+v", finalInspected)
			}
			if tc.wantReplay {
				if finalInspected.ProviderMessageID != storedRec.ID ||
					finalInspected.ProviderReplayed == nil || !*finalInspected.ProviderReplayed ||
					finalInspected.AttemptCount != 2 {
					t.Fatalf("replayed acceptance mismatch: %+v", finalInspected)
				}
			} else if finalInspected.ProviderMessageID != "" || finalInspected.LastErrorCode != tc.wantErrCode ||
				finalInspected.AttemptCount != 1 {
				t.Fatalf("escalated delivery mismatch: %+v", finalInspected)
			}
		})
	}

	t.Run("sigterm_during_inflight_post_drains_and_confirms", func(t *testing.T) {
		_, err := admin.Exec(ctx, "DELETE FROM app.river_leader")
		check(t, err)
		const email = "sigterm-inflight@example.test"
		invID, delID := createInvitation(t, email)
		started := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		unlock := func() { releaseOnce.Do(func() { close(release) }) }
		defer unlock()
		prov.QueueFor(delID, mailtest.Action{Started: started, Block: release})

		proc := startWorkerProc(t, cfgPath)
		select {
		case <-started:
		case <-proc.done:
			t.Fatalf("worker exited before reaching POST /emails: %v stderr=%q", proc.waitErr, proc.stderr.String())
		case <-time.After(15 * time.Second):
			_ = proc.cmd.Process.Kill()
			<-proc.done
			t.Fatalf("worker did not reach POST /emails; stderr=%q", proc.stderr.String())
		}

		expect(t, admin, `SELECT d.status='dispatching' AND d.attempt_count=1 AND d.provider_message_id IS NULL
			AND j.state='running'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delID)

		check(t, proc.cmd.Process.Signal(syscall.SIGTERM))
		select {
		case <-proc.done:
			t.Fatalf("worker exited while POST /emails was still blocked: %v stderr=%q", proc.waitErr, proc.stderr.String())
		case <-time.After(200 * time.Millisecond):
		}
		unlock()

		select {
		case <-proc.done:
		case <-time.After(15 * time.Second):
			_ = proc.cmd.Process.Kill()
			<-proc.done
			t.Fatalf("worker did not drain after releasing POST /emails; stderr=%q", proc.stderr.String())
		}
		if proc.waitErr != nil {
			t.Fatalf("worker SIGTERM drain during inflight POST failed: %v stderr=%q", proc.waitErr, proc.stderr.String())
		}

		stored, ok := prov.ByKey(delID)
		if !ok || prov.CallsFor(delID) != 1 || len(stored.To) != 1 || stored.To[0] != email || !strings.Contains(stored.Text, invID) {
			t.Fatalf("unexpected provider record after SIGTERM drain: ok=%v calls=%d rec=%+v", ok, prov.CallsFor(delID), stored)
		}
		expect(t, admin, `SELECT d.status='accepted' AND d.provider_name='resend'
			AND d.provider_message_id=$2 AND d.attempt_count=1 AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delID, stored.ID)
		expect(t, admin, `SELECT NOT EXISTS (SELECT FROM app.mail_deliveries WHERE status='dispatching')
			AND NOT EXISTS (SELECT FROM app.river_leader)`)
	})
}
