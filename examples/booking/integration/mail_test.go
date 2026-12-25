//go:build integration

package booking_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/jobs/prepare"
	"example.com/backend/examples/booking/jobs/producer"
	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/jobs"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestBookingBaseMigration(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app"},
		Dir: "../migrations", VerifyFile: "../verify.sql",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 2 {
		t.Fatalf("applied %d base booking migrations, want 2", applied)
	}
	applied, err = migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app"},
		Dir: "../migrations", VerifyFile: "../verify.sql",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 0 {
		t.Fatalf("re-applied %d base booking migrations, want 0", applied)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(context.Background())
	basePool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	defer basePool.Close()

	_, trust := issuer(t)
	dir := t.TempDir()
	check(t, mtls.Write(dir))
	enqueue, err := producer.New()
	check(t, err)
	if _, err := booking.NewProtectedAPI(ctx, booking.ProtectedAPIConfig{
		Server: local.Server{
			ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8,
		},
		TLS: web.TLS{
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		Profile:  identity.Profile{ClientID: "booking-web", Audience: "booking-api"},
		Scope:    "booking.read",
		Trust:    trust,
		Pool:     basePool,
		Delivery: &booking.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue},
	}); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("jobs delivery on base-only schema = %v, want postgres.ErrTarget", err)
	}

	_, err = admin.Exec(ctx, `CREATE ROLE booking_worker LOGIN;
		GRANT USAGE ON SCHEMA app TO booking_worker;
		ALTER ROLE booking_worker IN DATABASE booking SET search_path = app, pg_temp;`)
	check(t, err)
	applied, err = migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: "../migrations", VerifyFile: "../verify.sql", Extension: "../jobs",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 1 {
		t.Fatalf("applied %d incremental booking jobs migrations, want 1", applied)
	}
	applied, err = migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: "../migrations", VerifyFile: "../verify.sql", Extension: "../jobs",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 0 {
		t.Fatalf("re-applied %d booking jobs migrations, want 0", applied)
	}
}

func TestBookingProtectedAPI(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(context.Background())
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	defer appPool.Close()

	p, trust := issuer(t)
	_, err = admin.Exec(ctx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1'], '{}'::text[] FROM person`, p.Issuer)
	check(t, err)

	dir := t.TempDir()
	check(t, mtls.Write(dir))
	srvCfg := local.Server{
		ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 8,
	}
	tlsCfg := web.TLS{
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}
	profile := identity.Profile{ClientID: "booking-web", Audience: "booking-api"}
	enqueue, err := producer.New()
	check(t, err)
	delivery := &booking.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue}

	for _, timeout := range []int64{500, 600} {
		short := srvCfg
		short.TimeoutMillis = timeout
		if _, err := booking.NewProtectedAPI(ctx, booking.ProtectedAPIConfig{
			Server: short, TLS: tlsCfg, Profile: profile, Scope: "booking.read", Trust: trust, Pool: appPool,
		}); err == nil || !strings.Contains(err.Error(), "TimeoutMillis") {
			t.Errorf("HTTPS with TimeoutMillis=%d returned %v, want timeout configuration error", timeout, err)
		}
		cfg := local.Config{
			Profile: "local", ListenOn: "127.0.0.1:8081", MaxConcurrent: 8, TimeoutMillis: timeout, MaxBytes: 4096,
		}
		if _, err := booking.NewAPI(booking.APIConfig{
			Config: cfg, Profile: profile, Scope: "booking.read", Trust: trust, Pool: appPool,
		}); err == nil || !strings.Contains(err.Error(), "TimeoutMillis") {
			t.Errorf("local HTTP with TimeoutMillis=%d returned %v, want timeout configuration error", timeout, err)
		}
	}

	protectedCfg := booking.ProtectedAPIConfig{
		Server: srvCfg, TLS: tlsCfg, Profile: profile, Scope: "booking.read", Trust: trust, Pool: appPool, Delivery: delivery,
	}

	_, err = admin.Exec(ctx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
	check(t, err)
	if _, err := booking.NewProtectedAPI(ctx, protectedCfg); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup without mail grant = %v, want postgres.ErrTarget", err)
	}
	_, err = admin.Exec(ctx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
	check(t, err)

	_, err = admin.Exec(ctx, "REVOKE UPDATE (lock_anchor) ON app.office_staff FROM booking_app")
	check(t, err)
	if _, err := booking.NewProtectedAPI(ctx, protectedCfg); !errors.Is(err, postgres.ErrTarget) {
		t.Fatalf("startup without lock_anchor grant = %v, want postgres.ErrTarget", err)
	}
	_, err = admin.Exec(ctx, "GRANT UPDATE (lock_anchor) ON app.office_staff TO booking_app")
	check(t, err)

	api, err := booking.NewProtectedAPI(ctx, protectedCfg)
	check(t, err)
	defer api.Routes.Stop()
	server, err := rest.NewServerless(api.Routes)
	check(t, err)

	expect(t, server.Serve, get(t, "/livez", nil), http.StatusOK)
	expect(t, server.Serve, get(t, "/readyz", nil), http.StatusOK)

	for _, req := range []*http.Request{
		httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/unknown", nil),
		httptest.NewRequestWithContext(ctx, http.MethodDelete, reservations, nil),
	} {
		w := expect(t, server.Serve, req, http.StatusUnauthorized)
		if w.Header().Get("WWW-Authenticate") != "Bearer" || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s missing Bearer challenge or no-store: %v", req.Method, req.URL.Path, w.Header())
		}
	}

	req := httptest.NewRequestWithContext(ctx, http.MethodPost, reservations, strings.NewReader(`{"room":"R1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	req.Header.Set("Authorization", "Bearer "+p.SignAccess(t, map[string]any{
		"sub": "employee", "scope": "booking.read booking.write",
	}))
	w := expect(t, server.Serve, req, http.StatusCreated)
	var out struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(w.Body.Bytes(), &out))
	var ok bool
	check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.reservations WHERE reservation_id=$1)=1
		AND (SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1)=1`, out.ID).Scan(&ok))
	if !ok {
		t.Fatal("protected API did not commit reservation and mail obligation together")
	}
}

func TestBookingMailDelivery(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(t.Context())
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	defer appPool.Close()
	workerPool, err := postgres.NewWorkerPool(ctx, "booking", cluster.Config("booking_worker"))
	check(t, err)
	defer workerPool.Close()

	verify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	var ok bool
	check(t, admin.QueryRow(ctx, string(verify)).Scan(&ok))
	if !ok {
		t.Fatal("booking mail verify.sql failed")
	}

	p, trust := issuer(t)
	_, err = admin.Exec(ctx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	), staff AS (
		INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1','R2','R3','R4'], '{}'::text[] FROM person RETURNING customer_id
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

	postRoom := func(room, key string, wantStatus int) string {
		t.Helper()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, reservations, strings.NewReader(`{"room":"`+room+`"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", `"`+key+`"`)
		r.Header.Set("Authorization", "Bearer "+p.SignAccess(t, map[string]any{
			"sub": "employee", "scope": "booking.read booking.write",
		}))
		w := expect(t, server.Serve, r, wantStatus)
		if wantStatus != http.StatusCreated {
			return ""
		}
		var out struct {
			ID string `json:"id"`
		}
		check(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out.ID
	}

	expect(t, server.Serve, get(t, "/readyz", nil), http.StatusOK)
	_, err = admin.Exec(ctx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
	check(t, err)
	expect(t, server.Serve, get(t, "/readyz", nil), http.StatusServiceUnavailable)
	postRoom("R1", uuid.New().String(), http.StatusServiceUnavailable)
	check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.reservations)
		AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.river_job)`).Scan(&ok))
	if !ok {
		t.Fatal("failed mail enqueue did not roll back booking reservation")
	}
	_, err = admin.Exec(ctx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
	check(t, err)
	expect(t, server.Serve, get(t, "/readyz", nil), http.StatusOK)

	keyR1 := uuid.New().String()
	resR1 := postRoom("R1", keyR1, http.StatusCreated)
	if replayID := postRoom("R1", keyR1, http.StatusCreated); replayID != resR1 {
		t.Fatalf("replay returned %q, want %q", replayID, resR1)
	}
	_, err = admin.Exec(ctx, "CREATE UNIQUE INDEX one_notice_per_kind ON app.mail_deliveries (source_kind)")
	check(t, err)
	keyR2 := uuid.New().String()
	postRoom("R2", keyR2, http.StatusServiceUnavailable)
	check(t, admin.QueryRow(ctx, `SELECT count(*) = 1 AND bool_and(reservation_id = $1)
		AND (SELECT count(*) = 1 FROM app.mail_deliveries)
		AND (SELECT count(*) = 1 FROM app.river_job)
		FROM app.reservations`, resR1).Scan(&ok))
	if !ok {
		t.Fatal("mail collision committed another reservation or changed the first confirmation")
	}
	_, err = admin.Exec(ctx, "DROP INDEX app.one_notice_per_kind")
	check(t, err)
	resR2 := postRoom("R2", keyR2, http.StatusCreated)
	if replayID := postRoom("R2", keyR2, http.StatusCreated); replayID != resR2 {
		t.Fatalf("replay after rollback returned %q, want %q", replayID, resR2)
	}
	resR3 := postRoom("R3", uuid.New().String(), http.StatusCreated)
	resR4 := postRoom("R4", uuid.New().String(), http.StatusCreated)

	check(t, admin.QueryRow(ctx, `SELECT count(*)=4 FROM app.mail_deliveries
		WHERE source_kind='booking_confirmation' AND template_name='booking_confirmation'
			AND template_version=1 AND send_by <= now() + interval '65 minutes'`).Scan(&ok))
	if !ok {
		t.Fatal("expected four booking confirmation mail obligations with 1h window")
	}

	_, err = admin.Exec(ctx, "UPDATE app.office_staff SET rooms = ARRAY['R1','R3','R4']")
	check(t, err)
	_, err = admin.Exec(ctx, "DELETE FROM app.reservations WHERE reservation_id=$1", resR3)
	check(t, err)

	var delR1, delR2, delR3, delR4 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR1).Scan(&delR1))
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR2).Scan(&delR2))
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR3).Scan(&delR3))
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR4).Scan(&delR4))

	mailSrv := mailtest.Start(t)
	mailSrv.QueueFor(delR4, mailtest.Action{DropAfterAccept: true})
	client, err := resend.New(mailSrv.Config("Booking <no-reply@example.test>"))
	check(t, err)
	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}

	_, err = admin.Exec(ctx, "REVOKE SELECT ON app.booking_mail_source FROM booking_worker")
	check(t, err)
	if err := mailWorker.Run(ctx, workerPool, client, 1, time.Second); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("missing booking mail source grant: %v", err)
	}
	_, err = admin.Exec(ctx, "GRANT SELECT ON app.booking_mail_source TO booking_worker")
	check(t, err)

	_, err = admin.Exec(ctx, "REVOKE UPDATE (provider_message_id) ON app.mail_deliveries FROM booking_worker")
	check(t, err)
	if err := mailWorker.Run(ctx, workerPool, client, 1, time.Second); !errors.Is(err, jobs.ErrAccess) {
		t.Fatalf("missing booking delivery update grant: %v", err)
	}
	_, err = admin.Exec(ctx, "GRANT UPDATE (provider_message_id) ON app.mail_deliveries TO booking_worker")
	check(t, err)

	_, err = admin.Exec(ctx, "UPDATE app.river_job SET kind='unknown' WHERE args->>'delivery_id'=$1", delR1)
	check(t, err)
	if err := mailWorker.Run(ctx, workerPool, client, 1, time.Second); !errors.Is(err, jobs.ErrUnknownKind) {
		t.Fatalf("unregistered retained kind in booking: %v", err)
	}
	check(t, admin.QueryRow(ctx, "SELECT bool_and(attempt=0) AND NOT EXISTS (TABLE app.river_leader) FROM app.river_job").Scan(&ok))
	if !ok || mailSrv.Calls() != 0 {
		t.Fatalf("failed booking worker startup mutated jobs or contacted provider: ok=%v calls=%d", ok, mailSrv.Calls())
	}
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET kind=$1 WHERE kind='unknown'", mailenqueue.Kind)
	check(t, err)

	runUntil := func(cond string, args ...any) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- mailWorker.Run(run, workerPool, client, 2, 2*time.Second) }()
		defer func() {
			stop()
			check(t, <-done)
		}()
		pgtest.AwaitSQL(t, admin, 15*time.Second, 15*time.Millisecond, cond, args...)
	}

	runUntil(`SELECT count(*)=4 FROM app.river_job WHERE queue=$1 AND attempt >= 1 AND state <> 'running'`, mailenqueue.Queue)

	check(t, admin.QueryRow(ctx, `SELECT status='accepted' AND provider_name='resend' AND provider_replayed=false
		FROM app.mail_deliveries WHERE delivery_id=$1`, delR1).Scan(&ok))
	if !ok {
		t.Fatal("R1 confirmation was not accepted")
	}
	storedR1, found := mailSrv.ByKey(delR1)
	if !found || storedR1.To[0] != "employee@example.test" ||
		storedR1.Subject != "Booking confirmed: west / R1" ||
		!strings.Contains(storedR1.Text, resR1) || !strings.Contains(storedR1.HTML, resR1) {
		t.Fatalf("unexpected R1 email: %+v", storedR1)
	}

	check(t, admin.QueryRow(ctx, `SELECT status='cancelled' AND cancel_reason='room_access_revoked'
		FROM app.mail_deliveries WHERE delivery_id=$1`, delR2).Scan(&ok))
	if !ok {
		t.Fatal("R2 was not cancelled on room revocation")
	}
	if _, sent := mailSrv.ByKey(delR2); sent {
		t.Fatal("revoked room R2 contacted provider")
	}

	check(t, admin.QueryRow(ctx, `SELECT status='cancelled' AND cancel_reason='reservation_inactive'
		FROM app.mail_deliveries WHERE delivery_id=$1`, delR3).Scan(&ok))
	if !ok {
		t.Fatal("deleted reservation R3 was not cancelled")
	}
	if _, sent := mailSrv.ByKey(delR3); sent {
		t.Fatal("deleted reservation R3 contacted provider")
	}

	check(t, admin.QueryRow(ctx, `SELECT status='uncertain' AND uncertain_since IS NOT NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, delR4).Scan(&ok))
	if !ok {
		t.Fatal("R4 lost reply was not marked uncertain")
	}
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR4)
	check(t, err)
	runUntil(`SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
		FROM app.mail_deliveries WHERE delivery_id=$1`, delR4)

	if len(mailSrv.Accepted()) != 2 {
		t.Fatalf("expected exactly 2 distinct emails accepted (R1, R4), got %d", len(mailSrv.Accepted()))
	}

	_, err = admin.Exec(ctx, "UPDATE app.office_staff SET rooms = ARRAY['R1','R3','R4','R5','R6','R7','R8','R9']")
	check(t, err)
	resR5 := postRoom("R5", uuid.New().String(), http.StatusCreated)
	var delR5 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR5).Scan(&delR5))
	_, err = admin.Exec(ctx, "DELETE FROM app.booking_contacts")
	check(t, err)
	callsBeforeMissing := mailSrv.Calls()
	runUntil(`SELECT attempt >= 1 AND state <> 'running' FROM app.river_job WHERE args->>'delivery_id'=$1`, delR5)
	if mailSrv.Calls() != callsBeforeMissing {
		t.Fatalf("missing booking contact made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeMissing)
	}
	check(t, admin.QueryRow(ctx, `SELECT d.status='retryable' AND d.last_error_code='mail_recipient_missing'
		AND d.attempt_count=0 AND d.cancel_reason IS NULL AND d.finalized_at IS NULL
		AND j.state IN ('available','retryable') AND j.errors[1]->>'error'='mail_recipient_missing'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, delR5).Scan(&ok))
	if !ok {
		t.Fatal("missing contact did not leave reservation delivery retryable with mail_recipient_missing")
	}

	_, err = admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
		SELECT customer_id, 'restored@example.test' FROM app.office_staff`)
	check(t, err)
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR5)
	check(t, err)
	runUntil(`SELECT d.status='accepted' AND d.attempt_count=1 AND d.last_error_code IS NULL
		AND j.state='completed' AND j.attempt=2
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, delR5)
	storedR5, foundR5 := mailSrv.ByKey(delR5)
	if !foundR5 || storedR5.To[0] != "restored@example.test" || storedR5.Subject != "Booking confirmed: west / R5" {
		t.Fatalf("unexpected R5 recovered email: %+v", storedR5)
	}
	check(t, admin.QueryRow(ctx, `SELECT count(*)=1 FROM app.mail_deliveries WHERE source_id=$1`, resR5).Scan(&ok))
	if !ok {
		t.Fatal("expected single logical delivery for recovered contact R5")
	}

	_, err = admin.Exec(ctx, "DELETE FROM app.booking_contacts")
	check(t, err)
	resR6 := postRoom("R6", uuid.New().String(), http.StatusCreated)
	var delR6 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR6).Scan(&delR6))
	callsBeforeR6 := mailSrv.Calls()
	runUntil(`SELECT attempt=1 AND state IN ('available','retryable') FROM app.river_job WHERE args->>'delivery_id'=$1`, delR6)
	_, err = admin.Exec(ctx, "UPDATE app.mail_deliveries SET send_by=clock_timestamp() WHERE delivery_id=$1", delR6)
	check(t, err)
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR6)
	check(t, err)
	runUntil(`SELECT d.status='cancelled' AND d.cancel_reason='expired' AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, delR6)
	if mailSrv.Calls() != callsBeforeR6 {
		t.Fatalf("missing contact expired delivery made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeR6)
	}

	_, err = admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
		SELECT customer_id, 'restored@example.test' FROM app.office_staff`)
	check(t, err)
	resR8 := postRoom("R8", uuid.New().String(), http.StatusCreated)
	var delR8 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR8).Scan(&delR8))
	mailSrv.QueueFor(delR8, mailtest.Action{DropAfterAccept: true})
	runUntil(`SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delR8)
	_, err = admin.Exec(ctx, "DELETE FROM app.booking_contacts")
	check(t, err)
	callsBeforeR8Missing := mailSrv.Calls()
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR8)
	check(t, err)
	runUntil(`SELECT d.status='uncertain' AND d.uncertain_since IS NOT NULL AND d.last_error_code='mail_recipient_missing'
		AND j.attempt=2 AND j.state IN ('available','retryable')
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, delR8)
	if mailSrv.Calls() != callsBeforeR8Missing {
		t.Fatalf("missing contact after uncertain made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeR8Missing)
	}
	_, err = admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
		SELECT customer_id, 'restored@example.test' FROM app.office_staff`)
	check(t, err)
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR8)
	check(t, err)
	runUntil(`SELECT status='accepted' AND provider_replayed=true AND attempt_count=2
		FROM app.mail_deliveries WHERE delivery_id=$1`, delR8)

	resR9 := postRoom("R9", uuid.New().String(), http.StatusCreated)
	var delR9 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR9).Scan(&delR9))
	mailSrv.QueueFor(delR9, mailtest.Action{DropAfterAccept: true})
	runUntil(`SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delR9)
	_, err = admin.Exec(ctx, "UPDATE app.booking_contacts SET email='different@example.test'")
	check(t, err)
	callsBeforeR9Drift := mailSrv.Calls()
	_, err = admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR9)
	check(t, err)
	runUntil(`SELECT d.status='needs_reconciliation' AND d.last_error_code='mail_conflict' AND j.state='cancelled'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, delR9)
	if mailSrv.Calls() != callsBeforeR9Drift {
		t.Fatalf("changed contact email after uncertain made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeR9Drift)
	}

	resR7 := postRoom("R7", uuid.New().String(), http.StatusCreated)
	var delR7 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", resR7).Scan(&delR7))
	_, err = admin.Exec(ctx, "DELETE FROM app.office_staff")
	check(t, err)
	callsBeforeR7 := mailSrv.Calls()
	runUntil(`SELECT d.status='cancelled' AND d.cancel_reason='room_access_revoked' AND j.state='completed'
		FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.delivery_id=$1`, delR7)
	if mailSrv.Calls() != callsBeforeR7 {
		t.Fatalf("removed staff delivery made %d HTTP calls, want 0", mailSrv.Calls()-callsBeforeR7)
	}
	if len(mailSrv.Accepted()) != 5 {
		t.Fatalf("expected exactly 5 distinct emails accepted (R1, R4, R5, R8, R9), got %d", len(mailSrv.Accepted()))
	}
}

func TestBookingHTTPAndRPCMailDelivery(t *testing.T) {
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

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(t.Context())
	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	defer appPool.Close()
	workerPool, err := postgres.NewWorkerPool(ctx, "booking", cluster.Config("booking_worker"))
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
	httpServer, err := rest.NewServerless(api.Routes)
	check(t, err)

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
		if _, err := bookingrpc.NewServer(ctx, short, trust, appPool); err == nil || !strings.Contains(err.Error(), "TimeoutMillis") {
			t.Errorf("RPC with TimeoutMillis=%d returned %v, want timeout configuration error", timeout, err)
		}
	}
	rpcCfg.Delivery = delivery
	rpcServer, err := bookingrpc.NewServer(ctx, rpcCfg, trust, appPool)
	check(t, err)
	rpcDone := make(chan error, 1)
	go func() { rpcDone <- rpcServer.Serve(ctx) }()
	t.Cleanup(func() {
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

	readyCtx, stopReady := context.WithTimeout(ctx, 5*time.Second)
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

	rpcCtx := func() context.Context {
		delegTok := p.SignAccess(t, map[string]any{
			"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
			"client_id": "booking-portal", "azp": "booking-portal", "scope": "booking.read booking.write",
		})
		return metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+delegTok))
	}
	postHTTP := func(room, key string, wantStatus int) string {
		t.Helper()
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, reservations, strings.NewReader(`{"room":"`+room+`"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Idempotency-Key", `"`+key+`"`)
		r.Header.Set("Authorization", "Bearer "+p.SignAccess(t, map[string]any{
			"sub": "employee", "scope": "booking.read booking.write",
		}))
		w := expect(t, httpServer.Serve, r, wantStatus)
		if wantStatus != http.StatusCreated {
			return ""
		}
		var out struct {
			ID string `json:"id"`
		}
		check(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out.ID
	}

	short, stopShort := context.WithTimeout(rpcCtx(), 500*time.Millisecond)
	var trailer metadata.MD
	_, shortErr := rpcClient.CreateReservation(short, &bookingv1.CreateReservationRequest{
		RequestKey: new(uuid.New().String()),
		Room:       new("R3"),
	}, grpc.Trailer(&trailer))
	stopShort()
	if status.Code(shortErr) != codes.DeadlineExceeded || !delegation.Uncommitted(trailer) {
		t.Fatalf("short caller deadline returned %v, want uncommitted DeadlineExceeded", shortErr)
	}

	var ok bool
	_, err = admin.Exec(ctx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
	check(t, err)
	hc, err := healthClient.Check(ctx, &health.HealthCheckRequest{})
	check(t, err)
	if hc.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("RPC health without mail grant = %v, want NOT_SERVING", hc.GetStatus())
	}
	_, rpcErr := rpcClient.CreateReservation(rpcCtx(), &bookingv1.CreateReservationRequest{
		RequestKey: new(uuid.New().String()),
		Room:       new("R3"),
	})
	if status.Code(rpcErr) != codes.Unavailable {
		t.Fatalf("RPC CreateReservation without mail grant = %v, want Unavailable", rpcErr)
	}
	check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.reservations)
		AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.river_job)`).Scan(&ok))
	if !ok {
		t.Fatal("failed mail enqueue via RPC did not roll back reservation, delivery and job")
	}
	_, err = admin.Exec(ctx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
	check(t, err)

	if !rpcclient.Ready(ctx, conn) {
		t.Fatal("booking RPC did not recover after the mail grant was restored")
	}
	keyRPCFirst := uuid.New().String()
	rpcCreated, err := rpcClient.CreateReservation(rpcCtx(), &bookingv1.CreateReservationRequest{
		RequestKey: new(keyRPCFirst),
		Room:       new("R1"),
	})
	check(t, err)
	httpReplayID := postHTTP("R1", keyRPCFirst, http.StatusCreated)
	if httpReplayID != rpcCreated.GetId() {
		t.Fatalf("HTTP replay after RPC create returned %q, want %q", httpReplayID, rpcCreated.GetId())
	}
	check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.reservations WHERE reservation_id=$1)=1
		AND (SELECT count(*) FROM app.mail_deliveries WHERE source_id=$1)=1
		AND (SELECT count(*) FROM app.river_job WHERE queue=$2)=1`, rpcCreated.GetId(), mailenqueue.Queue).Scan(&ok))
	if !ok {
		t.Fatal("RPC create + HTTP replay did not produce exactly 1 reservation, 1 delivery and 1 job")
	}

	keyHTTPFirst := uuid.New().String()
	httpCreatedID := postHTTP("R2", keyHTTPFirst, http.StatusCreated)
	rpcReplay, err := rpcClient.CreateReservation(rpcCtx(), &bookingv1.CreateReservationRequest{
		RequestKey: new(keyHTTPFirst),
		Room:       new("R2"),
	})
	check(t, err)
	if rpcReplay.GetId() != httpCreatedID {
		t.Fatalf("RPC replay after HTTP create returned %q, want %q", rpcReplay.GetId(), httpCreatedID)
	}
	check(t, admin.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.reservations)=2
		AND (SELECT count(*) FROM app.mail_deliveries)=2
		AND (SELECT count(*) FROM app.river_job WHERE queue=$1)=2`, mailenqueue.Queue).Scan(&ok))
	if !ok {
		t.Fatal("HTTP create + RPC replay did not produce exactly 2 reservations, 2 deliveries and 2 jobs")
	}

	mailSrv := mailtest.Start(t)
	client, err := resend.New(mailSrv.Config("Booking <no-reply@example.test>"))
	check(t, err)
	mailWorker := resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- mailWorker.Run(run, workerPool, client, 0, 2*time.Second) }()
	pgtest.AwaitSQL(t, admin, 15*time.Second, 15*time.Millisecond, `SELECT count(*)=2 FROM app.mail_deliveries WHERE status='accepted'`)
	stop()
	check(t, <-done)
	if len(mailSrv.Accepted()) != 2 {
		t.Fatalf("expected 2 delivered confirmation emails across HTTP and RPC, got %d", len(mailSrv.Accepted()))
	}
}
