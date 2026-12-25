//go:build integration

package booking_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking"
	bookingjobs "example.com/backend/examples/booking/jobs"
	"example.com/backend/examples/booking/jobs/prepare"
	"example.com/backend/examples/booking/jobs/producer"
	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/jobs"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

type bookingMailEnv struct {
	admin      *pgx.Conn
	appPool    *pgxpool.Pool
	workerPool *pgxpool.Pool
	workerCfg  postgres.Config
	provider   *identitytest.Provider
	trust      *identity.Trust
	delivery   *booking.Delivery
	httpServe  http.HandlerFunc
	mailSrv    *mailtest.Server
	client     *resend.Client
	mailWorker resendworker.Local
}

func newBookingMailEnv(t *testing.T, rooms []string) *bookingMailEnv {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app,worker")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Migrations: booking.MigrationsFS, ExtraMigrations: []fs.FS{bookingjobs.MigrationsFS},
		VerifySQL: booking.VerifySQL, ExtraVerifySQL: []string{bookingjobs.VerifySQL},
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 3 {
		t.Fatalf("applied %d booking migrations, want 3", applied)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = admin.Close(cleanCtx)
	})
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	t.Cleanup(appPool.Close)
	workerCfg := cluster.Config("booking_worker")
	workerPool, err := postgres.NewWorkerPool(ctx, "booking", workerCfg)
	check(t, err)
	t.Cleanup(workerPool.Close)

	p, trust := issuer(t)
	_, err = admin.Exec(ctx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	), staff AS (
		INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', $2::text[], '{}'::text[] FROM person RETURNING customer_id
	) INSERT INTO app.booking_contacts (customer_id, email)
		SELECT customer_id, 'employee@example.test' FROM staff`, p.Issuer, rooms)
	check(t, err)

	enqueue, err := producer.New()
	check(t, err)
	delivery := &booking.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue}
	api, err := booking.NewAPI(booking.APIConfig{
		Config: local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081", MaxConcurrent: 8,
			TimeoutMillis: 2000, MaxBytes: 4096,
		},
		Profile:  identity.Profile{ClientID: "booking-web", Audience: "booking-api"},
		Scope:    "booking.read",
		Trust:    trust,
		Pool:     appPool,
		Delivery: delivery,
	})
	check(t, err)

	mailSrv := mailtest.Start(t)
	client, err := resend.New(mailSrv.Config("Booking <no-reply@example.test>"))
	check(t, err)

	return &bookingMailEnv{
		admin:      admin,
		appPool:    appPool,
		workerPool: workerPool,
		workerCfg:  workerCfg,
		provider:   p,
		trust:      trust,
		delivery:   delivery,
		httpServe:  api.ServeHTTP,
		mailSrv:    mailSrv,
		client:     client,
		mailWorker: resendworker.Local{
			CheckAccess: prepare.CheckSourceAccess,
			PrepareTx:   prepare.Prepare,
		},
	}
}

func (e *bookingMailEnv) postRoom(t *testing.T, room, key string, wantStatus int) string {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, reservations, strings.NewReader(`{"room":"`+room+`"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", `"`+key+`"`)
	r.Header.Set("Authorization", "Bearer "+e.provider.SignAccess(t, map[string]any{
		"sub": "employee", "scope": "booking.read booking.write",
	}))
	w := expect(t, e.httpServe, r, wantStatus)
	if wantStatus != http.StatusCreated {
		return ""
	}
	var out struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &out))
	return out.ID
}

func (e *bookingMailEnv) deliveryIDFor(t *testing.T, reservationID string) string {
	t.Helper()
	var id string
	check(t, e.admin.QueryRow(t.Context(), "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", reservationID).Scan(&id))
	return id
}

func (e *bookingMailEnv) runWorkerUntil(t *testing.T, maxWorkers int, cond string, args ...any) {
	t.Helper()
	run, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- e.mailWorker.Run(run, e.workerPool, e.client, maxWorkers, 2*time.Second) }()
	defer func() {
		stop()
		check(t, <-done)
	}()
	waitCtx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pending := errors.New("waiting for mail condition")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		select {
		case err := <-done:
			done <- err
			return struct{}{}, backoff.Permanent(fmt.Errorf("mail worker exited early: %w", err))
		default:
		}
		var ok bool
		if err := e.admin.QueryRow(waitCtx, cond, args...).Scan(&ok); err != nil {
			return struct{}{}, err
		}
		if ok {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(15*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("condition %q not satisfied: %v", cond, err)
	}
}

func TestBookingMailDelivery(t *testing.T) {
	var checkedInWorker resendworker.Config
	check(t, local.Load("../jobs/cmd/worker/worker.yaml", &checkedInWorker))
	if checkedInWorker.Postgres.Database != "booking" || checkedInWorker.Postgres.User != "booking_worker" ||
		checkedInWorker.Mail.AccountID != "booking-local" || checkedInWorker.Mail.BaseURL != "https://127.0.0.1:9444" {
		t.Fatalf("unexpected booking worker.yaml config: %+v", checkedInWorker)
	}

	env := newBookingMailEnv(t, []string{"R1", "R2", "R3", "R4"})

	verify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	var ok bool
	check(t, env.admin.QueryRow(t.Context(), string(verify)).Scan(&ok))
	if !ok {
		t.Fatal("booking mail verify.sql failed")
	}

	var resR1, delR1, delR2, delR3, delR4 string

	t.Run("AtomicEnqueueAndRollback", func(t *testing.T) {
		ctx := t.Context()
		keyR1 := uuid.New().String()
		resR1 = env.postRoom(t, "R1", keyR1, http.StatusCreated)
		if replayID := env.postRoom(t, "R1", keyR1, http.StatusCreated); replayID != resR1 {
			t.Fatalf("replay returned %q, want %q", replayID, resR1)
		}
		_, err := env.admin.Exec(ctx, "CREATE UNIQUE INDEX one_notice_per_kind ON app.mail_deliveries (source_kind)")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = env.admin.Exec(cleanCtx, "DROP INDEX IF EXISTS app.one_notice_per_kind")
		})
		keyR2 := uuid.New().String()
		env.postRoom(t, "R2", keyR2, http.StatusServiceUnavailable)
		var rolledBack bool
		check(t, env.admin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(reservation_id = $1)
			AND (SELECT count(*) = 1 FROM app.mail_deliveries)
			AND (SELECT count(*) = 1 FROM app.river_job)
			FROM app.reservations`, resR1).Scan(&rolledBack))
		if !rolledBack {
			t.Fatal("mail collision committed another reservation or changed the first confirmation")
		}
		_, err = env.admin.Exec(ctx, "DROP INDEX app.one_notice_per_kind")
		check(t, err)
		resR2 := env.postRoom(t, "R2", keyR2, http.StatusCreated)
		if replayID := env.postRoom(t, "R2", keyR2, http.StatusCreated); replayID != resR2 {
			t.Fatalf("replay after rollback returned %q, want %q", replayID, resR2)
		}
		resR3 := env.postRoom(t, "R3", uuid.New().String(), http.StatusCreated)
		resR4 := env.postRoom(t, "R4", uuid.New().String(), http.StatusCreated)

		var fourReady bool
		check(t, env.admin.QueryRow(ctx, `SELECT count(*)=4 FROM app.mail_deliveries
			WHERE source_kind='booking_confirmation' AND template_name='booking_confirmation'
				AND template_version=1 AND send_by <= now() + interval '65 minutes'`).Scan(&fourReady))
		if !fourReady {
			t.Fatal("expected four booking confirmation mail obligations with 1h window")
		}

		delR1 = env.deliveryIDFor(t, resR1)
		delR2 = env.deliveryIDFor(t, resR2)
		delR3 = env.deliveryIDFor(t, resR3)
		delR4 = env.deliveryIDFor(t, resR4)

		_, err = env.admin.Exec(ctx, "UPDATE app.office_staff SET rooms = ARRAY['R1','R3','R4']")
		check(t, err)
		_, err = env.admin.Exec(ctx, "DELETE FROM app.reservations WHERE reservation_id=$1", resR3)
		check(t, err)
	})

	t.Run("WorkerDeliveryCancellationAndReplay", func(t *testing.T) {
		ctx := t.Context()
		env.mailSrv.QueueFor(delR4, mailtest.Action{DropAfterAccept: true})

		_, err := env.admin.Exec(ctx, "REVOKE SELECT ON app.booking_mail_source FROM booking_worker")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = env.admin.Exec(cleanCtx, "GRANT SELECT ON app.booking_mail_source TO booking_worker")
		})
		if err := env.mailWorker.Run(ctx, env.workerPool, env.client, 1, time.Second); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("missing booking mail source grant: %v", err)
		}
		_, err = env.admin.Exec(ctx, "GRANT SELECT ON app.booking_mail_source TO booking_worker")
		check(t, err)

		env.runWorkerUntil(t, 2, `SELECT count(*)=4 FROM app.river_job WHERE queue=$1 AND attempt >= 1 AND state <> 'running'`, mailenqueue.Queue)

		var accepted bool
		check(t, env.admin.QueryRow(ctx, `SELECT status='accepted' AND provider_name='resend' AND provider_replayed=false
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR1).Scan(&accepted))
		if !accepted {
			t.Fatal("R1 confirmation was not accepted")
		}
		storedR1, found := env.mailSrv.ByKey(delR1)
		if !found || storedR1.To[0] != "employee@example.test" ||
			storedR1.Subject != "Booking confirmed: west / R1" ||
			!strings.Contains(storedR1.Text, resR1) || !strings.Contains(storedR1.HTML, resR1) {
			t.Fatalf("unexpected R1 email: %+v", storedR1)
		}

		var cancelled bool
		check(t, env.admin.QueryRow(ctx, `SELECT status='cancelled' AND cancel_reason='room_access_revoked'
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR2).Scan(&cancelled))
		if !cancelled {
			t.Fatal("R2 was not cancelled on room revocation")
		}
		if _, sent := env.mailSrv.ByKey(delR2); sent {
			t.Fatal("revoked room R2 contacted provider")
		}

		check(t, env.admin.QueryRow(ctx, `SELECT status='cancelled' AND cancel_reason='reservation_inactive'
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR3).Scan(&cancelled))
		if !cancelled {
			t.Fatal("deleted reservation R3 was not cancelled")
		}
		if _, sent := env.mailSrv.ByKey(delR3); sent {
			t.Fatal("deleted reservation R3 contacted provider")
		}

		var uncertain bool
		check(t, env.admin.QueryRow(ctx, `SELECT status='uncertain' AND uncertain_since IS NOT NULL
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR4).Scan(&uncertain))
		if !uncertain {
			t.Fatal("R4 lost reply was not marked uncertain")
		}
		_, err = env.admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR4)
		check(t, err)
		env.runWorkerUntil(t, 2, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR4)

		if len(env.mailSrv.Accepted()) != 2 {
			t.Fatalf("expected exactly 2 distinct emails accepted (R1, R4), got %d", len(env.mailSrv.Accepted()))
		}
	})

	t.Run("MissingContactRecoveryCLI", func(t *testing.T) {
		ctx := t.Context()
		_, err := env.admin.Exec(ctx, "UPDATE app.office_staff SET rooms = ARRAY['R1','R3','R4','R5','R7','R8','R9']")
		check(t, err)
		resR5 := env.postRoom(t, "R5", uuid.New().String(), http.StatusCreated)
		delR5 := env.deliveryIDFor(t, resR5)
		_, err = env.admin.Exec(ctx, "UPDATE app.river_job SET max_attempts=1 WHERE args @> jsonb_build_object('delivery_id', $1::text)", delR5)
		check(t, err)
		_, err = env.admin.Exec(ctx, "DELETE FROM app.booking_contacts")
		check(t, err)
		callsBeforeMissing := env.mailSrv.Calls()
		env.runWorkerUntil(t, 2, `SELECT state='discarded' AND attempt=1 FROM app.river_job WHERE args @> jsonb_build_object('delivery_id', $1::text)`, delR5)
		if env.mailSrv.Calls() != callsBeforeMissing {
			t.Fatalf("missing booking contact made %d HTTP calls, want 0", env.mailSrv.Calls()-callsBeforeMissing)
		}
		var retryable bool
		check(t, env.admin.QueryRow(ctx, `SELECT d.status='retryable' AND d.last_error_code='mail_recipient_missing'
			AND d.attempt_count=0 AND d.cancel_reason IS NULL AND d.finalized_at IS NULL
			AND j.state='discarded' AND j.errors[1]->>'error'='mail_recipient_missing'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delR5).Scan(&retryable))
		if !retryable {
			t.Fatal("missing contact did not leave reservation delivery retryable with mail_recipient_missing")
		}

		_, err = env.admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
			SELECT customer_id, 'restored@example.test' FROM app.office_staff`)
		check(t, err)

		binDir := t.TempDir()
		build := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(binDir, "mail-recover"), "../jobs/cmd/mail-recover")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build booking mail-recover: %v\n%s", err, out)
		}
		approvalPath := filepath.Join(binDir, "approval.json")
		approvalBytes, err := json.Marshal(mailrecover.Approval{
			ID: uuid.New().String(), DeliveryID: delR5, Action: mailrecover.ActionRetry,
			Actor: "ops-booking", Reason: "contact row restored",
			ExpectedStatus: "retryable", ExpectedAttempt: 0,
			ExpectedJobState: "discarded", ExpectedJobAttempt: 1, Budget: 1,
		})
		check(t, err)
		check(t, os.WriteFile(approvalPath, approvalBytes, 0o600))
		cfgBytes, err := json.Marshal(map[string]any{
			"Postgres":     env.workerCfg,
			"Operator":     "ops-booking",
			"ApprovalFile": approvalPath,
			"Mail":         env.mailSrv.Config("Booking <no-reply@example.test>"),
		})
		check(t, err)
		cfgPath := filepath.Join(binDir, "recover.json")
		check(t, os.WriteFile(cfgPath, cfgBytes, 0o600))
		stdout, err := exec.CommandContext(ctx, filepath.Join(binDir, "mail-recover"), "-f", cfgPath).Output()
		if err != nil {
			t.Fatalf("mail-recover failed: %v", err)
		}
		if strings.Contains(string(stdout), "@example.test") || strings.Contains(string(stdout), env.mailSrv.CurrentAPIKey()) {
			t.Fatalf("mail-recover leaked sensitive data: %s", stdout)
		}
		var rep mailrecover.Report
		check(t, json.Unmarshal(stdout, &rep))
		if rep.JobState != "available" || rep.JobMaxAttempts != 2 || rep.OperatorRetries != 1 {
			t.Fatalf("unexpected retry report: %+v", rep)
		}

		env.runWorkerUntil(t, 2, `SELECT d.status='accepted' AND d.attempt_count=1 AND d.last_error_code IS NULL
			AND j.state='completed' AND j.attempt=2 AND j.max_attempts=2
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delR5)
		storedR5, foundR5 := env.mailSrv.ByKey(delR5)
		if !foundR5 || storedR5.To[0] != "restored@example.test" || storedR5.Subject != "Booking confirmed: west / R5" {
			t.Fatalf("unexpected R5 recovered email: %+v", storedR5)
		}
		var single bool
		check(t, env.admin.QueryRow(ctx, `SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$1`, resR5).Scan(&single))
		if !single {
			t.Fatal("expected single logical delivery for recovered contact R5")
		}
	})

	t.Run("UncertainContactMissingAndDrift", func(t *testing.T) {
		ctx := t.Context()
		resR8 := env.postRoom(t, "R8", uuid.New().String(), http.StatusCreated)
		delR8 := env.deliveryIDFor(t, resR8)
		env.mailSrv.QueueFor(delR8, mailtest.Action{DropAfterAccept: true})
		env.runWorkerUntil(t, 2, `SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delR8)
		_, err := env.admin.Exec(ctx, "DELETE FROM app.booking_contacts")
		check(t, err)
		callsBeforeR8Missing := env.mailSrv.Calls()
		_, err = env.admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR8)
		check(t, err)
		env.runWorkerUntil(t, 2, `SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_recipient_missing'
			AND j.attempt=2 AND j.state IN ('available','retryable')
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delR8)
		if env.mailSrv.Calls() != callsBeforeR8Missing {
			t.Fatalf("missing contact after uncertain made %d HTTP calls, want 0", env.mailSrv.Calls()-callsBeforeR8Missing)
		}
		_, err = env.admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
			SELECT customer_id, 'restored@example.test' FROM app.office_staff`)
		check(t, err)
		_, err = env.admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR8)
		check(t, err)
		env.runWorkerUntil(t, 2, `SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR8)

		resR9 := env.postRoom(t, "R9", uuid.New().String(), http.StatusCreated)
		delR9 := env.deliveryIDFor(t, resR9)
		env.mailSrv.QueueFor(delR9, mailtest.Action{DropAfterAccept: true})
		env.runWorkerUntil(t, 2, `SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delR9)
		_, err = env.admin.Exec(ctx, "UPDATE app.booking_contacts SET email='different@example.test'")
		check(t, err)
		callsBeforeR9Drift := env.mailSrv.Calls()
		_, err = env.admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR9)
		check(t, err)
		env.runWorkerUntil(t, 2, `SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_conflict' AND j.state='cancelled'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delR9)
		if env.mailSrv.Calls() != callsBeforeR9Drift {
			t.Fatalf("changed contact email after uncertain made %d HTTP calls, want 0", env.mailSrv.Calls()-callsBeforeR9Drift)
		}
	})

	t.Run("RemovedStaffCancelsDelivery", func(t *testing.T) {
		ctx := t.Context()
		resR7 := env.postRoom(t, "R7", uuid.New().String(), http.StatusCreated)
		delR7 := env.deliveryIDFor(t, resR7)
		_, err := env.admin.Exec(ctx, "DELETE FROM app.office_staff")
		check(t, err)
		callsBeforeR7 := env.mailSrv.Calls()
		env.runWorkerUntil(t, 2, `SELECT d.status='cancelled' AND d.cancel_reason='room_access_revoked' AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delR7)
		if env.mailSrv.Calls() != callsBeforeR7 {
			t.Fatalf("removed staff delivery made %d HTTP calls, want 0", env.mailSrv.Calls()-callsBeforeR7)
		}
		if len(env.mailSrv.Accepted()) != 5 {
			t.Fatalf("expected exactly 5 distinct emails accepted (R1, R4, R5, R8, R9), got %d", len(env.mailSrv.Accepted()))
		}
	})
}

func TestBookingHTTPAndRPCMailDelivery(t *testing.T) {
	env := newBookingMailEnv(t, []string{"R1", "R2", "R3"})

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test"))
	rpcAddr := bookingFreeAddr(t)
	rpcCfg := bookingrpc.ServerConfig{
		Server: local.Server{
			ListenOn: rpcAddr, TimeoutMillis: 2000,
			MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		},
		TLS: peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		Audience: "booking-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "booking-portal",
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName:                        delegation.ServiceOnly,
					bookingv1.BookingService_CreateReservation_FullMethodName: delegation.RequiresUser,
					bookingv1.BookingService_GetReservation_FullMethodName:    delegation.RequiresUser,
				},
			},
		},
	}

	for _, timeout := range []int64{500, 600} {
		short := rpcCfg
		short.Server.TimeoutMillis = timeout
		if _, err := bookingrpc.NewServer(t.Context(), short, env.trust, env.appPool); err == nil || !strings.Contains(err.Error(), "TimeoutMillis") {
			t.Errorf("RPC with TimeoutMillis=%d returned %v, want timeout configuration error", timeout, err)
		}
	}

	rpcCfg.Delivery = env.delivery
	rpcServer, err := bookingrpc.NewServer(t.Context(), rpcCfg, env.trust, env.appPool)
	check(t, err)
	serveCtx, stopServe := context.WithCancel(context.WithoutCancel(t.Context()))
	rpcDone := make(chan error, 1)
	go func() { rpcDone <- rpcServer.Serve(serveCtx) }()
	t.Cleanup(func() {
		defer stopServe()
		rpcServer.Stop()
		if err := <-rpcDone; err != nil {
			t.Errorf("booking RPC serve: %v", err)
		}
	})

	conn, err := rpcclient.ConnectTLS("booking",
		rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096},
		rpcclient.Target{Target: rpcAddr, TimeoutMillis: 2000},
		peer.TLS{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, "portal.test.pem"), KeyFile: filepath.Join(dir, "portal.test.key")},
		"server.test",
	)
	check(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	rpcClient := bookingv1.NewBookingServiceClient(conn)
	healthClient := health.NewHealthClient(conn)

	readyCtx, stopReady := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopReady()
	pending := errors.New("rpc not ready")
	if _, err := backoff.Retry(readyCtx, func() (struct{}, error) {
		if rpcclient.Ready(readyCtx, conn) {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatal("booking RPC did not become ready with the mail grant")
	}

	rpcCtx := func(t *testing.T) context.Context {
		t.Helper()
		delegTok := env.provider.SignAccess(t, map[string]any{
			"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
			"client_id": "booking-portal", "azp": "booking-portal", "scope": "booking.read booking.write",
		})
		return metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+delegTok))
	}
	t.Run("ShortDeadlineIsUncommitted", func(t *testing.T) {
		short, stopShort := context.WithTimeout(rpcCtx(t), 500*time.Millisecond)
		defer stopShort()
		var trailer metadata.MD
		_, shortErr := rpcClient.CreateReservation(short, &bookingv1.CreateReservationRequest{
			RequestKey: new(uuid.New().String()),
			Room:       new("R3"),
		}, grpc.Trailer(&trailer))
		if status.Code(shortErr) != codes.DeadlineExceeded || !peer.Uncommitted(trailer) {
			t.Fatalf("short caller deadline returned %v, want uncommitted DeadlineExceeded", shortErr)
		}
	})

	t.Run("MissingMailGrantRollsBackRPC", func(t *testing.T) {
		ctx := t.Context()
		_, err := env.admin.Exec(ctx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			_, _ = env.admin.Exec(cleanCtx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
		})
		hc, err := healthClient.Check(ctx, &health.HealthCheckRequest{})
		check(t, err)
		if hc.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("RPC health without mail grant = %v, want NOT_SERVING", hc.GetStatus())
		}
		_, rpcErr := rpcClient.CreateReservation(rpcCtx(t), &bookingv1.CreateReservationRequest{
			RequestKey: new(uuid.New().String()),
			Room:       new("R3"),
		})
		if status.Code(rpcErr) != codes.Unavailable {
			t.Fatalf("RPC CreateReservation without mail grant = %v, want Unavailable", rpcErr)
		}
		var empty bool
		check(t, env.admin.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.reservations)
			AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.river_job)`).Scan(&empty))
		if !empty {
			t.Fatal("failed mail enqueue via RPC did not roll back reservation, delivery and job")
		}
		_, err = env.admin.Exec(ctx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
		check(t, err)
		if !rpcclient.Ready(ctx, conn) {
			t.Fatal("booking RPC did not recover after the mail grant was restored")
		}
	})

	t.Run("CrossTransportReplayAndDelivery", func(t *testing.T) {
		ctx := t.Context()
		keyRPCFirst := uuid.New().String()
		rpcCreated, err := rpcClient.CreateReservation(rpcCtx(t), &bookingv1.CreateReservationRequest{
			RequestKey: new(keyRPCFirst),
			Room:       new("R1"),
		})
		check(t, err)
		httpReplayID := env.postRoom(t, "R1", keyRPCFirst, http.StatusCreated)
		if httpReplayID != rpcCreated.GetId() {
			t.Fatalf("HTTP replay after RPC create returned %q, want %q", httpReplayID, rpcCreated.GetId())
		}
		var ok bool
		check(t, env.admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.reservations WHERE reservation_id=$1)=1
			AND (SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1)=1
			AND (SELECT count(*) FROM app.river_job WHERE queue=$2)=1`, rpcCreated.GetId(), mailenqueue.Queue).Scan(&ok))
		if !ok {
			t.Fatal("RPC create + HTTP replay did not produce exactly 1 reservation, 1 delivery and 1 job")
		}

		keyHTTPFirst := uuid.New().String()
		httpCreatedID := env.postRoom(t, "R2", keyHTTPFirst, http.StatusCreated)
		rpcReplay, err := rpcClient.CreateReservation(rpcCtx(t), &bookingv1.CreateReservationRequest{
			RequestKey: new(keyHTTPFirst),
			Room:       new("R2"),
		})
		check(t, err)
		if rpcReplay.GetId() != httpCreatedID {
			t.Fatalf("RPC replay after HTTP create returned %q, want %q", rpcReplay.GetId(), httpCreatedID)
		}
		check(t, env.admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.reservations)=2
			AND (SELECT count(*) FROM app.mail_deliveries)=2
			AND (SELECT count(*) FROM app.river_job WHERE queue=$1)=2`, mailenqueue.Queue).Scan(&ok))
		if !ok {
			t.Fatal("HTTP create + RPC replay did not produce exactly 2 reservations, 2 deliveries and 2 jobs")
		}

		env.runWorkerUntil(t, 0, `SELECT count(*)=2 FROM app.mail_deliveries WHERE status='accepted'`)
		if len(env.mailSrv.Accepted()) != 2 {
			t.Fatalf("expected 2 delivered confirmation emails across HTTP and RPC, got %d", len(env.mailSrv.Accepted()))
		}
	})
}
