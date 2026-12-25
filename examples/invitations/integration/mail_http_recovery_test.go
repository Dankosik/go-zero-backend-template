//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"uuid"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationMailProcessCrashAndNetworkRecovery(t *testing.T) {
	cluster := pgtest.Start(t)
	provisionDelivery(t, cluster, "../jobs")

	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	admin := connectConn(t, cluster.AdminDSN("invitations"))
	appPool := openPool(t, "invitations", cluster.Config("invitations_app"))
	workerCfg := cluster.Config("invitations_worker")
	workerPool := openWorkerPool(t, "invitations", workerCfg)
	enqueue, err := producer.New()
	check(t, err)

	workerBin := buildBinary(t, t.TempDir(), "invitations-worker", "../jobs/cmd/worker")

	const fromAddr = "Invitations <no-reply@example.test>"

	createInvitation := func(tb *testing.T, recipient string) (string, string) {
		tb.Helper()
		invID := uuid.New().String()
		return invID, createInvitationWithMail(tb, ctx, appPool, admin, enqueue, invID, recipient)
	}

	prov := mailtest.Start(t)
	mailCfg := prov.Config(fromAddr)
	mailCfg.MaxWorkers = 1
	workerClient := newResendClient(t, mailCfg)
	cfgPath := writeJSONFile(t, t.TempDir(), "worker.yaml", map[string]any{"Postgres": workerCfg, "Mail": mailCfg})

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

			proc1 := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 10 * time.Second}, workerBin, "-f", cfgPath)
			acceptCtx, acceptCancel := context.WithTimeout(ctx, 15*time.Second)
			select {
			case <-acceptedCh:
			case <-proc1.Done():
				acceptCancel()
				t.Fatalf("worker exited before provider acceptance: %v stderr=%q", proc1.Wait(), proc1.Stderr())
			case <-acceptCtx.Done():
				acceptCancel()
				_ = proc1.Kill()
				_ = proc1.Wait()
				t.Fatalf("worker did not reach provider acceptance; stderr=%q", proc1.Stderr())
			}
			acceptCancel()
			check(t, proc1.Kill())
			_ = proc1.Wait()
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

			proc2 := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 10 * time.Second}, workerBin, "-f", cfgPath)
			awaitSQLOrDone(t, ctx, admin, proc2.Done(), proc2.Wait, 20*time.Second, 20*time.Millisecond,
				`SELECT d.status=$2 AND j.state=$3
				FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
				WHERE d.delivery_id=$1`, delID, tc.wantStatus, tc.wantJob)
			if err := proc2.Stop(); err != nil {
				t.Fatalf("worker graceful shutdown failed: %v stderr=%q", err, proc2.Stderr())
			}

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
		const recipient = "sigterm-inflight@example.test"
		invID, delID := createInvitation(t, recipient)
		started := make(chan struct{})
		release := make(chan struct{})
		unlock := sync.OnceFunc(func() { close(release) })
		defer unlock()
		prov.QueueFor(delID, mailtest.Action{Started: started, Block: release})

		proc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 15 * time.Second}, workerBin, "-f", cfgPath)
		startCtx, startCancel := context.WithTimeout(ctx, 15*time.Second)
		select {
		case <-started:
		case <-proc.Done():
			startCancel()
			t.Fatalf("worker exited before reaching POST /emails: %v stderr=%q", proc.Wait(), proc.Stderr())
		case <-startCtx.Done():
			startCancel()
			_ = proc.Kill()
			_ = proc.Wait()
			t.Fatalf("worker did not reach POST /emails; stderr=%q", proc.Stderr())
		}
		startCancel()

		expect(t, admin, `SELECT d.status='dispatching' AND d.attempt_count=1 AND d.provider_message_id IS NULL
			AND j.state='running'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delID)

		check(t, proc.Signal(syscall.SIGTERM))
		select {
		case <-proc.Done():
			t.Fatalf("worker exited while POST /emails was still blocked: %v stderr=%q", proc.Wait(), proc.Stderr())
		case <-time.After(200 * time.Millisecond):
		}
		unlock()

		drainCtx, drainCancel := context.WithTimeout(ctx, 15*time.Second)
		defer drainCancel()
		if err := proc.WaitContext(drainCtx); err != nil {
			_ = proc.Kill()
			_ = proc.Wait()
			t.Fatalf("worker SIGTERM drain during inflight POST failed: %v stderr=%q", err, proc.Stderr())
		}

		stored, ok := prov.ByKey(delID)
		if !ok || prov.CallsFor(delID) != 1 || len(stored.To) != 1 || stored.To[0] != recipient || !strings.Contains(stored.Text, invID) {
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
