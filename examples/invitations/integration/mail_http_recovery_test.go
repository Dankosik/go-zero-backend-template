//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/examples/invitations/jobs/producer"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/pgtest"
)

type crashProviderRecord struct {
	ID   string
	Body []byte
	Tags []resend.Tag
}

type crashTestProvider struct {
	srv         *httptest.Server
	caFile      string
	apiKey      string
	apiKeyFile  string
	opKey       string
	opKeyFile   string
	accountID   string
	abortGET    atomic.Bool
	getHits     atomic.Int32
	postHits    atomic.Int32
	mu          sync.Mutex
	postsByKey  map[string]int
	accepted    map[string]*crashProviderRecord
	byID        map[string]*crashProviderRecord
	seq         int
	holdAfterOK map[string]struct {
		accepted chan struct{}
		release  chan struct{}
	}
	dropAfterOK   map[string]bool
	replyOverride atomic.Pointer[string]
}

func startCrashTestProvider(t *testing.T) *crashTestProvider {
	t.Helper()
	p := &crashTestProvider{
		apiKey:     "inv-worker-secret-" + uuid.NewString(),
		opKey:      "inv-operator-secret-" + uuid.NewString(),
		accountID:  "acct-crash-test",
		postsByKey: make(map[string]int),
		accepted:   make(map[string]*crashProviderRecord),
		byID:       make(map[string]*crashProviderRecord),
		holdAfterOK: make(map[string]struct {
			accepted chan struct{}
			release  chan struct{}
		}),
		dropAfterOK: make(map[string]bool),
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(p.handle))
	p.srv = srv
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	p.caFile = filepath.Join(dir, "mail_ca.crt")
	p.apiKeyFile = filepath.Join(dir, "mail_api_key")
	p.opKeyFile = filepath.Join(dir, "mail_op_key")
	check(t, os.WriteFile(p.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(p.apiKeyFile, []byte(p.apiKey+"\n"), 0o600))
	check(t, os.WriteFile(p.opKeyFile, []byte(p.opKey+"\n"), 0o600))
	return p
}

func (p *crashTestProvider) workerConfig(from string) resend.Config {
	return resend.Config{
		BaseURL:              p.srv.URL,
		AccountID:            p.accountID,
		APIKeyFile:           p.apiKeyFile,
		CAFile:               p.caFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           1,
	}
}

func (p *crashTestProvider) operatorConfig(from string) resend.Config {
	return resend.Config{
		BaseURL:              p.srv.URL,
		AccountID:            p.accountID,
		APIKeyFile:           p.opKeyFile,
		CAFile:               p.caFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
		MaxWorkers:           1,
	}
}

func (p *crashTestProvider) holdNextAccept(key string) (accepted <-chan struct{}, release func()) {
	acc := make(chan struct{})
	rel := make(chan struct{})
	var once sync.Once
	p.mu.Lock()
	p.holdAfterOK[key] = struct {
		accepted chan struct{}
		release  chan struct{}
	}{accepted: acc, release: rel}
	p.mu.Unlock()
	return acc, func() { once.Do(func() { close(rel) }) }
}

func (p *crashTestProvider) dropNextAccept(key string) {
	p.mu.Lock()
	p.dropAfterOK[key] = true
	p.mu.Unlock()
}

func (p *crashTestProvider) countsFor(key string) (networkPosts, uniqueAccepted int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	networkPosts = p.postsByKey[key]
	if _, ok := p.accepted[key]; ok {
		uniqueAccepted = 1
	}
	return networkPosts, uniqueAccepted
}

func (p *crashTestProvider) stored(key string) (*crashProviderRecord, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	rec, ok := p.accepted[key]
	if !ok {
		return nil, false
	}
	cp := *rec
	return &cp, true
}

func (p *crashTestProvider) handle(w http.ResponseWriter, r *http.Request) {
	auth := r.Header.Get("Authorization")
	if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/emails/") {
		if auth != "Bearer "+p.opKey && auth != "Bearer "+p.apiKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		p.getHits.Add(1)
		if p.abortGET.Load() {
			panic(http.ErrAbortHandler)
		}
		id := strings.TrimPrefix(r.URL.Path, "/emails/")
		p.mu.Lock()
		rec, ok := p.byID[id]
		p.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"statusCode":404,"name":"not_found"}`))
			return
		}
		if reply := p.replyOverride.Load(); reply != nil {
			_, _ = io.WriteString(w, *reply)
			return
		}
		_ = json.NewEncoder(w).Encode(resend.EmailStatus{
			ID:        rec.ID,
			MessageID: "<" + rec.ID + "@mail.example.test>",
			LastEvent: "delivered",
			CreatedAt: "2026-12-22T00:00:00Z",
			Tags:      rec.Tags,
		})
		return
	}
	if auth != "Bearer "+p.apiKey {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"statusCode":403,"name":"restricted_api_key"}`))
		return
	}
	if r.Method != http.MethodPost || r.URL.Path != "/emails" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var payload struct {
		Tags []resend.Tag `json:"tags"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		w.WriteHeader(http.StatusUnprocessableEntity)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p.postHits.Add(1)
	p.mu.Lock()
	p.postsByKey[key]++
	existing, found := p.accepted[key]
	if found {
		mismatch := !bytes.Equal(existing.Body, raw)
		id := existing.ID
		p.mu.Unlock()
		if mismatch {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"statusCode":409,"name":"invalid_idempotent_request"}`))
			return
		}
		w.Header().Set("Idempotent-Replayed", "true")
		_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
		return
	}
	p.seq++
	id := fmt.Sprintf("resend-crash-%04d", p.seq)
	rec := &crashProviderRecord{ID: id, Body: raw, Tags: payload.Tags}
	p.accepted[key] = rec
	p.byID[id] = rec
	hold, hasHold := p.holdAfterOK[key]
	if hasHold {
		delete(p.holdAfterOK, key)
	}
	drop := p.dropAfterOK[key]
	if drop {
		delete(p.dropAfterOK, key)
	}
	p.mu.Unlock()

	if hasHold {
		close(hold.accepted)
		select {
		case <-hold.release:
		case <-r.Context().Done():
		}
		panic(http.ErrAbortHandler)
	}
	if drop {
		panic(http.ErrAbortHandler)
	}
	if reply := p.replyOverride.Load(); reply != nil {
		_, _ = io.WriteString(w, *reply)
		return
	}
	_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
}

func writeUntrustedCAFile(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(7),
		Subject:               pkix.Name{CommonName: "untrusted-integration-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	check(t, err)
	path := filepath.Join(t.TempDir(), "untrusted_ca.crt")
	check(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	return path
}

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

	binDir := t.TempDir()
	workerBin := filepath.Join(binDir, "invitations-worker")
	buildWorker := exec.CommandContext(ctx, "go", "build", "-o", workerBin, "../jobs/cmd/worker")
	if out, err := buildWorker.CombinedOutput(); err != nil {
		t.Fatalf("build invitations worker: %v\n%s", err, out)
	}
	recoverBin := filepath.Join(binDir, "invitations-mail-recover")
	buildRecover := exec.CommandContext(ctx, "go", "build", "-o", recoverBin, "../jobs/cmd/mail-recover")
	if out, err := buildRecover.CombinedOutput(); err != nil {
		t.Fatalf("build invitations mail-recover: %v\n%s", err, out)
	}

	const fromAddr = "Invitations <no-reply@example.test>"

	createInvitation := func(tb *testing.T, email string) (string, string) {
		tb.Helper()
		invID := uuid.NewString()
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

	writeWorkerConfig := func(tb *testing.T, mailCfg resend.Config) string {
		tb.Helper()
		raw, err := json.Marshal(map[string]any{
			"Postgres": workerCfg,
			"Mail":     mailCfg,
		})
		check(tb, err)
		cfgPath := filepath.Join(tb.TempDir(), "worker.yaml")
		check(tb, os.WriteFile(cfgPath, raw, 0o600))
		return cfgPath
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

	t.Run("processKilledBetweenProviderAcceptanceAndDBCommit", func(t *testing.T) {
		prov := startCrashTestProvider(t)
		mailCfg := prov.workerConfig(fromAddr)
		workerClient, err := resend.New(mailCfg)
		check(t, err)
		t.Cleanup(workerClient.CloseIdleConnections)
		opClient, err := resend.New(prov.operatorConfig(fromAddr))
		check(t, err)
		t.Cleanup(opClient.CloseIdleConnections)

		cfgPath := writeWorkerConfig(t, mailCfg)
		inspectHandler := mailrecover.Handler{
			Prepare:            prepare.Prepare,
			Transport:          workerClient,
			Verify:             resendVerify(opClient),
			CheckAccess:        prepare.CheckSourceAccess,
			DispatchSettleWait: 10 * time.Millisecond,
		}

		for _, tc := range []struct {
			name           string
			email          string
			mutateAfter    func(t *testing.T, invID, delID string)
			restartAccount string
			wantStatus     string
			wantErrCode    string
			wantJob        string
			wantPosts      int
			wantReplay     bool
			wantHashOK     bool
			wantScopeOK    bool
			wantWithinWin  bool
		}{
			{
				name:          "unchanged_replays_within_window",
				email:         "crash-unchanged@example.test",
				wantStatus:    "accepted",
				wantJob:       "completed",
				wantPosts:     2,
				wantReplay:    true,
				wantHashOK:    true,
				wantScopeOK:   true,
				wantWithinWin: true,
			},
			{
				name:  "recipient_changed_after_crash_escalates_without_second_post",
				email: "crash-before-edit@example.test",
				mutateAfter: func(t *testing.T, invID, _ string) {
					_, err := admin.Exec(ctx, "UPDATE app.invitations SET email='crash-after-edit@example.test' WHERE id=$1", invID)
					check(t, err)
				},
				wantStatus:    "needs_reconciliation",
				wantErrCode:   "mail_conflict",
				wantJob:       "cancelled",
				wantPosts:     1,
				wantHashOK:    false,
				wantScopeOK:   true,
				wantWithinWin: true,
			},
			{
				name:  "invitation_revoked_after_crash_escalates_without_second_post",
				email: "crash-revoked@example.test",
				mutateAfter: func(t *testing.T, invID, _ string) {
					_, err := admin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", invID)
					check(t, err)
				},
				wantStatus:    "needs_reconciliation",
				wantErrCode:   "mail_revoked_after_uncertain",
				wantJob:       "cancelled",
				wantPosts:     1,
				wantHashOK:    true,
				wantScopeOK:   true,
				wantWithinWin: true,
			},
			{
				name:  "window_expired_after_crash_escalates_without_second_post",
				email: "crash-expired-window@example.test",
				mutateAfter: func(t *testing.T, _, delID string) {
					_, err := admin.Exec(ctx, `UPDATE app.mail_deliveries
						SET first_attempted_at=now()-interval '23 hours', last_attempted_at=now()-interval '23 hours'
						WHERE delivery_id=$1`, delID)
					check(t, err)
				},
				wantStatus:    "needs_reconciliation",
				wantErrCode:   "mail_reconciliation_required",
				wantJob:       "cancelled",
				wantPosts:     1,
				wantHashOK:    true,
				wantScopeOK:   true,
				wantWithinWin: false,
			},
			{
				name:           "dedupe_scope_changed_after_crash_escalates_without_second_post",
				email:          "crash-scope-changed@example.test",
				restartAccount: "acct-crash-test-rotated",
				wantStatus:     "needs_reconciliation",
				wantErrCode:    "mail_reconciliation_required",
				wantJob:        "cancelled",
				wantPosts:      1,
				wantHashOK:     true,
				wantScopeOK:    false,
				wantWithinWin:  true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				invID, delID := createInvitation(t, tc.email)
				acceptedCh, releaseResp := prov.holdNextAccept(delID)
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

				storedRec, ok := prov.stored(delID)
				if !ok {
					t.Fatal("provider did not receive the delivery ID as Idempotency-Key")
				}
				wantHash := sha256.Sum256(append([]byte(delID+"\x00"), storedRec.Body...))
				var sent struct {
					To      []string          `json:"to"`
					From    string            `json:"from"`
					Subject string            `json:"subject"`
					Text    string            `json:"text"`
					HTML    string            `json:"html"`
					Headers map[string]string `json:"headers"`
				}
				check(t, json.Unmarshal(storedRec.Body, &sent))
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
				posts, accepted := prov.countsFor(delID)
				if posts != 1 || accepted != 1 {
					t.Fatalf("after SIGKILL provider counts posts=%d accepted=%d, want 1 and 1", posts, accepted)
				}

				if tc.mutateAfter != nil {
					tc.mutateAfter(t, invID, delID)
				}

				restartCfgPath := cfgPath
				caseInspect := inspectHandler
				if tc.restartAccount != "" {
					rotatedMailCfg := mailCfg
					rotatedMailCfg.AccountID = tc.restartAccount
					rotatedClient, err := resend.New(rotatedMailCfg)
					check(t, err)
					t.Cleanup(rotatedClient.CloseIdleConnections)
					restartCfgPath = writeWorkerConfig(t, rotatedMailCfg)
					caseInspect.Transport = rotatedClient
				}

				inspected, err := mailrecover.Inspect(ctx, workerPool, delID, caseInspect)
				check(t, err)
				if !inspected.HadUncertain || inspected.Status != "dispatching" || inspected.AttemptCount != 1 ||
					inspected.DedupeScope != workerClient.DedupeScope() ||
					inspected.ScopeMatches == nil || *inspected.ScopeMatches != tc.wantScopeOK ||
					inspected.WithinDedupeWindow == nil || *inspected.WithinDedupeWindow != tc.wantWithinWin ||
					inspected.FirstAttemptedAt == nil || inspected.LastAttemptedAt == nil {
					t.Fatalf("unexpected Inspect after SIGKILL: %+v", inspected)
				}
				if tc.wantHashOK && tc.mutateAfter == nil && (inspected.HashMatches == nil || !*inspected.HashMatches) {
					t.Fatalf("expected HashMatches=true for unchanged delivery: %+v", inspected)
				}
				if !tc.wantHashOK && (inspected.HashMatches == nil || *inspected.HashMatches) {
					t.Fatalf("expected HashMatches=false after recipient change: %+v", inspected)
				}

				_, err = admin.Exec(ctx, `UPDATE app.river_job
					SET state='available', scheduled_at=now()
					WHERE args->>'delivery_id'=$1 AND state='running'`, delID)
				check(t, err)

				proc2 := startWorkerProc(t, restartCfgPath)
				pgtest.AwaitSQL(t, admin, 20*time.Second, 20*time.Millisecond,
					`SELECT d.status=$2 AND j.state=$3
					FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
					WHERE d.delivery_id=$1`, delID, tc.wantStatus, tc.wantJob)
				stopWorkerGracefully(t, proc2)

				postsAfter, acceptedAfter := prov.countsFor(delID)
				if postsAfter != tc.wantPosts || acceptedAfter != 1 {
					t.Fatalf("after restart provider counts posts=%d accepted=%d, want %d and 1",
						postsAfter, acceptedAfter, tc.wantPosts)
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
				} else {
					if finalInspected.ProviderMessageID != "" || finalInspected.LastErrorCode != tc.wantErrCode ||
						finalInspected.AttemptCount != 1 {
						t.Fatalf("escalated delivery mismatch: %+v", finalInspected)
					}
				}
			})
		}
	})

	t.Run("preSendDialAndTLSFailuresVsUncertainAndLaterNetworkFailure", func(t *testing.T) {
		mailWorker := resendworker.Local{
			CheckAccess: prepare.CheckSourceAccess,
			PrepareTx:   prepare.Prepare,
		}
		runWorkerUntil := func(tb *testing.T, tr mailworker.Transport, cond string, args ...any) {
			tb.Helper()
			run, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- mailWorker.Run(run, workerPool, tr, 1, 2*time.Second) }()
			defer func() {
				stop()
				check(tb, <-done)
			}()
			pgtest.AwaitSQL(tb, admin, 20*time.Second, 20*time.Millisecond, cond, args...)
		}

		closedSrv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedCA := filepath.Join(t.TempDir(), "closed_ca.crt")
		check(t, os.WriteFile(closedCA, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: closedSrv.Certificate().Raw}), 0o600))
		closedURL := closedSrv.URL
		closedSrv.Close()
		closedKey := filepath.Join(t.TempDir(), "closed_key")
		check(t, os.WriteFile(closedKey, []byte("closed-secret\n"), 0o600))
		offlineClient, err := resend.New(resend.Config{
			BaseURL:              closedURL,
			AccountID:            "acct-offline",
			APIKeyFile:           closedKey,
			CAFile:               closedCA,
			From:                 fromAddr,
			RequestTimeoutMillis: 1000,
		})
		check(t, err)
		t.Cleanup(offlineClient.CloseIdleConnections)

		invDial, delDial := createInvitation(t, "presend-dial@example.test")
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=2 WHERE args->>'delivery_id'=$1", delDial)
		check(t, err)
		runWorkerUntil(t, offlineClient, `SELECT attempt >= 1 AND state <> 'running' FROM app.river_job WHERE args->>'delivery_id'=$1`, delDial)

		inspectedDial, err := mailrecover.Inspect(ctx, workerPool, delDial, mailrecover.Handler{
			Prepare:   prepare.Prepare,
			Transport: offlineClient,
		})
		check(t, err)
		if inspectedDial.Status != "retryable" || inspectedDial.HadUncertain || inspectedDial.UncertainSince != nil ||
			inspectedDial.LastErrorCode != "mail_unavailable" || inspectedDial.AttemptCount != 1 {
			t.Fatalf("pre-send dial failure wrongly marked uncertain: %+v", inspectedDial)
		}
		_, err = admin.Exec(ctx, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", invDial)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delDial)
		check(t, err)
		runWorkerUntil(t, offlineClient, `SELECT d.status='cancelled' AND d.cancel_reason='revoked' AND d.uncertain_since IS NULL AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delDial)

		_, delZeroDial := createInvitation(t, "presend-zero-dial@example.test")
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", delZeroDial)
		check(t, err)
		runWorkerUntil(t, zeroWindowTransport{inner: offlineClient},
			`SELECT d.status='retryable' AND d.uncertain_since IS NULL AND d.last_error_code='mail_unavailable' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delZeroDial)

		var tlsHits atomic.Int32
		badTLSSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			tlsHits.Add(1)
			_, _ = w.Write([]byte(`{"id":"never"}`))
		}))
		t.Cleanup(badTLSSrv.Close)
		untrustedClient, err := resend.New(resend.Config{
			BaseURL:              badTLSSrv.URL,
			AccountID:            "acct-tls-fail",
			APIKeyFile:           closedKey,
			CAFile:               writeUntrustedCAFile(t),
			From:                 fromAddr,
			RequestTimeoutMillis: 1000,
		})
		check(t, err)
		t.Cleanup(untrustedClient.CloseIdleConnections)

		_, delTLS := createInvitation(t, "presend-tls@example.test")
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args->>'delivery_id'=$1", delTLS)
		check(t, err)
		runWorkerUntil(t, untrustedClient,
			`SELECT d.status='retryable' AND d.uncertain_since IS NULL AND d.last_error_code='mail_unavailable' AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delTLS)
		if tlsHits.Load() != 0 {
			t.Fatalf("TLS failure reached server handler %d times, want 0", tlsHits.Load())
		}

		flakyProv := startCrashTestProvider(t)
		flakyClient, err := resend.New(flakyProv.workerConfig(fromAddr))
		check(t, err)
		t.Cleanup(flakyClient.CloseIdleConnections)

		_, delZeroUncertain := createInvitation(t, "uncertain-zero-window@example.test")
		flakyProv.dropNextAccept(delZeroUncertain)
		runWorkerUntil(t, zeroWindowTransport{inner: flakyClient},
			`SELECT d.status='needs_reconciliation' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_reconciliation_required' AND j.state='cancelled'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delZeroUncertain)
		zeroPosts, zeroAccepted := flakyProv.countsFor(delZeroUncertain)
		if zeroPosts != 1 || zeroAccepted != 1 {
			t.Fatalf("zero-window uncertain counts posts=%d accepted=%d, want 1 and 1", zeroPosts, zeroAccepted)
		}

		_, delLaterNet := createInvitation(t, "uncertain-then-dial@example.test")
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=2 WHERE args->>'delivery_id'=$1", delLaterNet)
		check(t, err)
		flakyProv.dropNextAccept(delLaterNet)
		runWorkerUntil(t, flakyClient, `SELECT status='uncertain' AND uncertain_since IS NOT NULL AND attempt_count=1 FROM app.mail_deliveries WHERE delivery_id=$1`, delLaterNet)

		var firstUncertain time.Time
		check(t, admin.QueryRow(ctx, "SELECT uncertain_since FROM app.mail_deliveries WHERE delivery_id=$1", delLaterNet).Scan(&firstUncertain))
		postsBeforeClose, acceptedBeforeClose := flakyProv.countsFor(delLaterNet)
		if postsBeforeClose != 1 || acceptedBeforeClose != 1 {
			t.Fatalf("after drop provider counts posts=%d accepted=%d, want 1 and 1", postsBeforeClose, acceptedBeforeClose)
		}

		flakyProv.srv.Close()
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delLaterNet)
		check(t, err)
		runWorkerUntil(t, flakyClient, `SELECT d.attempt_count=2 AND j.state='discarded'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delLaterNet)

		var (
			afterStatus    string
			afterUncertain *time.Time
			afterCode      string
			jobErr2        string
		)
		check(t, admin.QueryRow(ctx, `SELECT d.status, d.uncertain_since, d.last_error_code, j.errors[2]->>'error'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delLaterNet).Scan(&afterStatus, &afterUncertain, &afterCode, &jobErr2))
		if afterStatus != "uncertain" || afterUncertain == nil || !afterUncertain.Equal(firstUncertain) ||
			afterCode != "mail_unavailable" || jobErr2 != "mail_unavailable" {
			t.Fatalf("later network error altered uncertainty: status=%q unc=%v (want %v) code=%q jobErr2=%q",
				afterStatus, afterUncertain, firstUncertain, afterCode, jobErr2)
		}

		inspectedAfterNet, err := mailrecover.Inspect(ctx, workerPool, delLaterNet, mailrecover.Handler{
			Prepare:   prepare.Prepare,
			Transport: flakyClient,
		})
		check(t, err)
		if !inspectedAfterNet.HadUncertain || inspectedAfterNet.Status != "uncertain" ||
			inspectedAfterNet.LastErrorCode != "mail_unavailable" || inspectedAfterNet.UncertainSince == nil {
			t.Fatalf("Inspect lost uncertainty after later network failure: %+v", inspectedAfterNet)
		}
		if _, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delLaterNet, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "must remain blocked as uncertain",
			ExpectedStatus: "uncertain", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}, mailrecover.Handler{Prepare: prepare.Prepare, Transport: flakyClient}); !errors.Is(err, mailrecover.ErrDenied) {
			t.Fatalf("plain retry after later network failure returned %v, want ErrDenied", err)
		}
		if _, err := mailrecover.Run(ctx, workerPool, mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delLaterNet, Action: mailrecover.ActionRetry,
			Actor: "ops-inv", Reason: "misled by later mail_unavailable",
			ExpectedStatus: "retryable", ExpectedAttempt: 2,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 2, Budget: 1,
		}, mailrecover.Handler{Prepare: prepare.Prepare, Transport: flakyClient}); !errors.Is(err, mailrecover.ErrIneligible) {
			t.Fatalf("plain retry claiming retryable against uncertain DB row returned %v, want ErrIneligible", err)
		}
	})

	t.Run("abortedGETDuringRecoveryKeepsStatusUnknownAndNeverSendsEmail", func(t *testing.T) {
		prov := startCrashTestProvider(t)
		workerClient, err := resend.New(prov.workerConfig(fromAddr))
		check(t, err)
		t.Cleanup(workerClient.CloseIdleConnections)
		opClient, err := resend.New(prov.operatorConfig(fromAddr))
		check(t, err)
		t.Cleanup(opClient.CloseIdleConnections)

		mailWorker := resendworker.Local{
			CheckAccess: prepare.CheckSourceAccess,
			PrepareTx:   prepare.Prepare,
		}
		runWorkerUntil := func(tb *testing.T, cond string, args ...any) {
			tb.Helper()
			run, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- mailWorker.Run(run, workerPool, workerClient, 1, 2*time.Second) }()
			defer func() {
				stop()
				check(tb, <-done)
			}()
			pgtest.AwaitSQL(tb, admin, 20*time.Second, 20*time.Millisecond, cond, args...)
		}

		_, delID := createInvitation(t, "aborted-get-recover@example.test")
		prov.replyOverride.Store(new(`{"id":"a/b"}`))
		runWorkerUntil(t, `SELECT attempt=1 AND state<>'running' FROM app.river_job WHERE args->>'delivery_id'=$1`, delID)
		var uncertain bool
		check(t, admin.QueryRow(ctx, `SELECT status='uncertain' AND uncertain_since IS NOT NULL
			AND last_error_code='mail_invalid_reply' AND provider_message_id IS NULL
			FROM app.mail_deliveries WHERE delivery_id=$1`, delID).Scan(&uncertain))
		if !uncertain || prov.postHits.Load() != 1 {
			t.Fatalf("unusable POST ID: uncertain=%v POSTs=%d, want unresolved after one attempt", uncertain, prov.postHits.Load())
		}
		storedRec, ok := prov.stored(delID)
		if !ok {
			t.Fatal("missing stored email")
		}
		_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET uncertain_since=now()-interval '23 hours' WHERE delivery_id=$1", delID)
		check(t, err)
		_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delID)
		check(t, err)
		runWorkerUntil(t, `SELECT d.status='needs_reconciliation' AND j.state='cancelled'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delID)

		postsBefore := prov.postHits.Load()
		prov.abortGET.Store(true)

		confirmApproval := mailrecover.Approval{
			ID: uuid.NewString(), DeliveryID: delID, Action: mailrecover.ActionConfirmAccepted,
			Actor: "ops-inv", Reason: "verify after window expiry",
			ExpectedStatus: "needs_reconciliation", ExpectedAttempt: 1,
			ExpectedJobState: "cancelled", ExpectedJobAttempt: 2,
			ProviderName: "resend", ProviderMessageID: storedRec.ID, RequireProviderCheck: true,
		}
		recovery := mailrecover.Handler{
			Prepare:            prepare.Prepare,
			Transport:          workerClient,
			Verify:             resendVerify(opClient),
			CheckAccess:        prepare.CheckSourceAccess,
			DispatchSettleWait: 10 * time.Millisecond,
		}
		invalid := confirmApproval
		invalid.ProviderMessageID = "a/b"
		if _, err := mailrecover.Run(ctx, workerPool, invalid, recovery); !errors.Is(err, mailrecover.ErrIneligible) ||
			prov.getHits.Load() != 0 || prov.postHits.Load() != postsBefore {
			t.Fatalf("unusable operator ID: err=%v GETs=%d POSTs=%d", err, prov.getHits.Load(), prov.postHits.Load()-postsBefore)
		}
		_, err = mailrecover.Run(ctx, workerPool, confirmApproval, recovery)
		if !errors.Is(err, mailrecover.ErrUnavailable) {
			t.Fatalf("aborted GET verify returned %v, want ErrUnavailable", err)
		}

		dir := t.TempDir()
		approvalPath := filepath.Join(dir, "approval.json")
		approvalBytes, err := json.Marshal(confirmApproval)
		check(t, err)
		check(t, os.WriteFile(approvalPath, approvalBytes, 0o600))
		cfgBytes, err := json.Marshal(map[string]any{
			"Postgres":     workerCfg,
			"Operator":     "ops-inv",
			"ApprovalFile": approvalPath,
			"OperatorMail": prov.operatorConfig(fromAddr),
		})
		check(t, err)
		cfgPath := filepath.Join(dir, "recover.json")
		check(t, os.WriteFile(cfgPath, cfgBytes, 0o600))

		var stdout, stderr bytes.Buffer
		cmd := exec.CommandContext(ctx, recoverBin, "-f", cfgPath)
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		runErr := cmd.Run()
		if runErr == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 ||
			stdout.Len() != 0 || strings.TrimSpace(stderr.String()) != mailrecover.ErrUnavailable.Error() ||
			strings.Contains(stderr.String(), prov.opKey) ||
			strings.Contains(stderr.String(), prov.apiKey) ||
			strings.Contains(stderr.String(), "aborted-get-recover@example.test") {
			t.Fatalf("aborted GET binary: err=%v stdout=%q stderr=%q", runErr, stdout.String(), stderr.String())
		}
		if prov.getHits.Load() < 2 || prov.postHits.Load() != postsBefore {
			t.Fatalf("aborted GET traffic: getHits=%d postDelta=%d", prov.getHits.Load(), prov.postHits.Load()-postsBefore)
		}
		prov.abortGET.Store(false)
		duplicate := fmt.Sprintf(`{"id":%q,"tags":[{"name":"delivery_id","value":"other","value":%q}]}`, storedRec.ID, delID)
		prov.replyOverride.Store(&duplicate)
		getsBefore := prov.getHits.Load()
		if _, err := mailrecover.Run(ctx, workerPool, confirmApproval, recovery); !errors.Is(err, mailrecover.ErrUnavailable) ||
			prov.getHits.Load() != getsBefore+1 || prov.postHits.Load() != postsBefore {
			t.Fatalf("ambiguous verification: err=%v GETs=%d POSTs=%d", err, prov.getHits.Load()-getsBefore, prov.postHits.Load()-postsBefore)
		}
		var stillUnresolved bool
		var decisions int
		check(t, admin.QueryRow(ctx, `SELECT status='needs_reconciliation' AND provider_message_id IS NULL
			FROM app.mail_deliveries WHERE delivery_id=$1`, delID).Scan(&stillUnresolved))
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM app.mail_delivery_recovery WHERE delivery_id=$1", delID).Scan(&decisions))
		if !stillUnresolved || decisions != 0 {
			t.Fatalf("failed GET mutated state: stillUnresolved=%v decisions=%d", stillUnresolved, decisions)
		}

		prov.replyOverride.Store(nil)
		stdout.Reset()
		stderr.Reset()
		okCmd := exec.CommandContext(ctx, recoverBin, "-f", cfgPath)
		okCmd.Stdout, okCmd.Stderr = &stdout, &stderr
		check(t, okCmd.Run())
		if stderr.Len() != 0 || strings.Contains(stdout.String(), prov.opKey) ||
			strings.Contains(stdout.String(), "aborted-get-recover@example.test") {
			t.Fatalf("successful recovery leaked output: stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
		var rep mailrecover.Report
		check(t, json.Unmarshal(stdout.Bytes(), &rep))
		if rep.Status != "accepted" || rep.ProviderMessageID != storedRec.ID || rep.UncertainSince == nil || !rep.Closed {
			t.Fatalf("unexpected recovery report after GET restored: %+v", rep)
		}
		if prov.postHits.Load() != postsBefore {
			t.Fatalf("status verification sent %d unexpected POSTs", prov.postHits.Load()-postsBefore)
		}
	})
}
