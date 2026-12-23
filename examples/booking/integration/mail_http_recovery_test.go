//go:build integration

package booking_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/jobs/prepare"
	"example.com/backend/examples/booking/jobs/producer"
	"example.com/backend/internal/platform/identity/bearer"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/pgtest"
)

type bookingCrashRecord struct {
	id   string
	body []byte
}

type bookingCrashProvider struct {
	srv        *httptest.Server
	caFile     string
	apiKey     string
	apiKeyFile string
	accountID  string
	mu         sync.Mutex
	postsByKey map[string]int
	accepted   map[string]bookingCrashRecord
	seq        int
	hold       map[string]struct {
		accepted chan struct{}
		release  chan struct{}
	}
}

func startBookingCrashProvider(t *testing.T) *bookingCrashProvider {
	t.Helper()
	p := &bookingCrashProvider{
		apiKey:     "booking-worker-secret-" + uuid.NewString(),
		accountID:  "booking-crash-acct",
		postsByKey: make(map[string]int),
		accepted:   make(map[string]bookingCrashRecord),
		hold: make(map[string]struct {
			accepted chan struct{}
			release  chan struct{}
		}),
	}
	p.srv = httptest.NewTLSServer(http.HandlerFunc(p.handle))
	t.Cleanup(p.srv.Close)

	dir := t.TempDir()
	p.caFile = filepath.Join(dir, "ca.crt")
	p.apiKeyFile = filepath.Join(dir, "api_key")
	check(t, os.WriteFile(p.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: p.srv.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(p.apiKeyFile, []byte(p.apiKey+"\n"), 0o600))
	return p
}

func (p *bookingCrashProvider) config(from string) resend.Config {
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

func (p *bookingCrashProvider) holdNextAccept(key string) (<-chan struct{}, func()) {
	acc := make(chan struct{})
	rel := make(chan struct{})
	var once sync.Once
	p.mu.Lock()
	p.hold[key] = struct {
		accepted chan struct{}
		release  chan struct{}
	}{accepted: acc, release: rel}
	p.mu.Unlock()
	return acc, func() { once.Do(func() { close(rel) }) }
}

func (p *bookingCrashProvider) counts(key string) (networkPosts, uniqueAccepted int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	networkPosts = p.postsByKey[key]
	if _, ok := p.accepted[key]; ok {
		uniqueAccepted = 1
	}
	return networkPosts, uniqueAccepted
}

func (p *bookingCrashProvider) handle(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+p.apiKey {
		w.WriteHeader(http.StatusUnauthorized)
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
	key := r.Header.Get("Idempotency-Key")
	p.mu.Lock()
	p.postsByKey[key]++
	if existing, ok := p.accepted[key]; ok {
		p.mu.Unlock()
		if !bytes.Equal(existing.body, raw) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"statusCode":409,"name":"invalid_idempotent_request"}`))
			return
		}
		w.Header().Set("Idempotent-Replayed", "true")
		_, _ = fmt.Fprintf(w, `{"id":%q}`, existing.id)
		return
	}
	p.seq++
	id := fmt.Sprintf("booking-msg-%04d", p.seq)
	p.accepted[key] = bookingCrashRecord{id: id, body: raw}
	h, hasHold := p.hold[key]
	if hasHold {
		delete(p.hold, key)
	}
	p.mu.Unlock()

	if hasHold {
		close(h.accepted)
		select {
		case <-h.release:
		case <-r.Context().Done():
		}
		panic(http.ErrAbortHandler)
	}
	_, _ = fmt.Fprintf(w, `{"id":%q}`, id)
}

func TestBookingMailRestartAfterLostReply(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app,worker")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: "../migrations", VerifyFile: "../verify.sql", Extension: "../jobs",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 3 {
		t.Fatalf("applied %d booking migrations, want 3", applied)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(t.Context())
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	defer appPool.Close()
	workerCfg := cluster.Config("booking_worker")
	workerPool, err := postgres.NewWorkerPool(ctx, "booking", workerCfg)
	check(t, err)
	defer workerPool.Close()

	p, trust := issuer(t)
	_, err = admin.Exec(ctx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	), staff AS (
		INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1','R2','R3'], '{}'::text[] FROM person RETURNING customer_id
	) INSERT INTO app.booking_contacts (customer_id, email)
		SELECT customer_id, 'employee@example.test' FROM staff`, p.Issuer)
	check(t, err)

	enqueue, err := producer.New()
	check(t, err)
	api, err := booking.NewAPI(booking.APIConfig{
		Config: local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081", MaxConcurrent: 8,
			TimeoutMillis: 2000, MaxBytes: 4096,
		},
		Profile:  identity.Profile{ClientID: "booking-web", Audience: "booking-api"},
		Scope:    "booking.read",
		Trust:    trust,
		Pool:     appPool,
		Delivery: &booking.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue},
	})
	check(t, err)
	server, err := rest.NewServerless(api.Routes)
	check(t, err)

	bookRoom := func(tb *testing.T, room string) (string, string) {
		tb.Helper()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, reservations, bytes.NewBufferString(`{"room":"`+room+`"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", `"`+uuid.NewString()+`"`)
		r.Header.Set("Authorization", "Bearer "+p.SignAccess(tb, map[string]any{
			"sub": "employee", "scope": "booking.read booking.write",
		}))
		w := expect(tb, server.Serve, r, http.StatusCreated)
		var out struct{ ID string }
		check(tb, json.Unmarshal(w.Body.Bytes(), &out))
		var deliveryID string
		check(tb, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", out.ID).Scan(&deliveryID))
		return out.ID, deliveryID
	}

	binDir := t.TempDir()
	workerBin := filepath.Join(binDir, "booking-worker")
	build := exec.CommandContext(ctx, "go", "build", "-o", workerBin, "../jobs/cmd/worker")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build booking worker: %v\n%s", err, out)
	}

	prov := startBookingCrashProvider(t)
	mailCfg := prov.config("Booking <no-reply@example.test>")
	client, err := resend.New(mailCfg)
	check(t, err)
	t.Cleanup(client.CloseIdleConnections)

	rawCfg, err := json.Marshal(map[string]any{
		"Postgres": workerCfg,
		"Mail":     mailCfg,
	})
	check(t, err)
	cfgPath := filepath.Join(binDir, "worker.yaml")
	check(t, os.WriteFile(cfgPath, rawCfg, 0o600))

	type workerProc struct {
		cmd     *exec.Cmd
		stderr  *bytes.Buffer
		done    chan struct{}
		waitErr error
	}
	startWorker := func(tb *testing.T) *workerProc {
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

	inspectHandler := mailrecover.Handler{
		Prepare:            prepare.Prepare,
		Transport:          client,
		CheckAccess:        prepare.CheckSourceAccess,
		DispatchSettleWait: 10 * time.Millisecond,
	}

	for _, tc := range []struct {
		name        string
		room        string
		mutateAfter func(t *testing.T, resID string)
		wantStatus  string
		wantErrCode string
		wantJob     string
		wantPosts   int
		wantReplay  bool
	}{
		{
			name:       "unchanged_booking_replays_after_crash",
			room:       "R1",
			wantStatus: "accepted",
			wantJob:    "completed",
			wantPosts:  2,
			wantReplay: true,
		},
		{
			name: "changed_contact_after_crash_escalates_without_resend",
			room: "R2",
			mutateAfter: func(t *testing.T, _ string) {
				_, err := admin.Exec(ctx, "UPDATE app.booking_contacts SET email='changed-booking@example.test'")
				check(t, err)
			},
			wantStatus:  "needs_reconciliation",
			wantErrCode: "mail_conflict",
			wantJob:     "cancelled",
			wantPosts:   1,
		},
		{
			name: "deleted_reservation_after_crash_escalates_without_resend",
			room: "R3",
			mutateAfter: func(t *testing.T, resID string) {
				_, err := admin.Exec(ctx, "DELETE FROM app.reservations WHERE reservation_id=$1", resID)
				check(t, err)
			},
			wantStatus:  "needs_reconciliation",
			wantErrCode: "mail_revoked_after_uncertain",
			wantJob:     "cancelled",
			wantPosts:   1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resID, delID := bookRoom(t, tc.room)
			acceptedCh, releaseResp := prov.holdNextAccept(delID)
			defer releaseResp()

			proc1 := startWorker(t)
			select {
			case <-acceptedCh:
			case <-proc1.done:
				t.Fatalf("booking worker exited before provider acceptance: %v stderr=%q", proc1.waitErr, proc1.stderr.String())
			case <-time.After(15 * time.Second):
				_ = proc1.cmd.Process.Kill()
				<-proc1.done
				t.Fatalf("booking worker did not reach provider acceptance; stderr=%q", proc1.stderr.String())
			}
			check(t, proc1.cmd.Process.Kill())
			<-proc1.done
			releaseResp()

			posts, accepted := prov.counts(delID)
			if posts != 1 || accepted != 1 {
				t.Fatalf("after crash counts posts=%d accepted=%d, want 1 and 1", posts, accepted)
			}
			prov.mu.Lock()
			first := prov.accepted[delID]
			prov.mu.Unlock()
			wantHash := sha256.Sum256(append([]byte(delID+"\x00"), first.body...))
			var savedHash []byte
			check(t, admin.QueryRow(ctx, "SELECT request_sha256 FROM app.mail_deliveries WHERE delivery_id=$1", delID).Scan(&savedHash))
			if !bytes.Equal(savedHash, wantHash[:]) {
				t.Fatal("stored request hash differs from the accepted key and body")
			}

			if tc.mutateAfter != nil {
				tc.mutateAfter(t, resID)
			}

			inspected, err := mailrecover.Inspect(ctx, workerPool, delID, inspectHandler)
			check(t, err)
			if !inspected.HadUncertain || inspected.Status != "dispatching" || inspected.AttemptCount != 1 ||
				inspected.DedupeScope != client.DedupeScope() || inspected.FirstAttemptedAt == nil || inspected.LastAttemptedAt == nil {
				t.Fatalf("unexpected booking Inspect after crash: %+v", inspected)
			}

			_, err = admin.Exec(ctx, `UPDATE app.river_job
				SET state='available', scheduled_at=now()
				WHERE args->>'delivery_id'=$1 AND state='running'`, delID)
			check(t, err)

			proc2 := startWorker(t)
			pgtest.AwaitSQL(t, admin, 20*time.Second, 20*time.Millisecond,
				`SELECT d.status=$2 AND j.state=$3
				FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
				WHERE d.delivery_id=$1`, delID, tc.wantStatus, tc.wantJob)
			check(t, proc2.cmd.Process.Signal(syscall.SIGTERM))
			<-proc2.done
			if proc2.waitErr != nil {
				t.Fatalf("booking worker graceful shutdown failed: %v stderr=%q", proc2.waitErr, proc2.stderr.String())
			}

			postsAfter, acceptedAfter := prov.counts(delID)
			if postsAfter != tc.wantPosts || acceptedAfter != 1 {
				t.Fatalf("after restart counts posts=%d accepted=%d, want %d and 1", postsAfter, acceptedAfter, tc.wantPosts)
			}
			finalRep, err := mailrecover.Inspect(ctx, workerPool, delID, inspectHandler)
			check(t, err)
			if finalRep.Status != tc.wantStatus || finalRep.JobState != tc.wantJob || finalRep.UncertainSince == nil {
				t.Fatalf("unexpected final booking Inspect: %+v", finalRep)
			}
			if tc.wantReplay {
				if finalRep.ProviderMessageID != first.id || finalRep.ProviderReplayed == nil || !*finalRep.ProviderReplayed || finalRep.AttemptCount != 2 {
					t.Fatalf("expected replayed booking acceptance: %+v", finalRep)
				}
			} else if finalRep.LastErrorCode != tc.wantErrCode || finalRep.AttemptCount != 1 {
				t.Fatalf("expected booking escalation %q: %+v", tc.wantErrCode, finalRep)
			}
		})
	}
}
