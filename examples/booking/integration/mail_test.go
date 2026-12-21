//go:build integration

package booking_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/jobs/producer"
	"example.com/backend/examples/booking/jobs/worker"
	"example.com/backend/internal/platform/identity/bearer"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/pgtest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/rest"
)

func TestBookingMailDelivery(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app,worker")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Dir: "../migrations", VerifyFile: "../verify.sql", Extension: "../jobs",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 2 {
		t.Fatalf("applied %d booking migrations, want 2", applied)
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
	api, err := booking.NewAPIWithDelivery(local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8081", MaxConcurrent: 8,
		TimeoutMillis: 2000, MaxBytes: 4096,
	}, identity.Profile{ClientID: "booking-web", Audience: "booking-api"}, "booking.read", trust, appPool,
		&booking.Delivery{AccessSQL: producer.AccessSQL, Enqueue: enqueue})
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
		var out struct{ ID string }
		check(t, json.Unmarshal(w.Body.Bytes(), &out))
		return out.ID
	}

	expect(t, server.Serve, get(t, "/readyz", nil), http.StatusOK)
	_, err = admin.Exec(ctx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
	check(t, err)
	expect(t, server.Serve, get(t, "/readyz", nil), http.StatusServiceUnavailable)
	postRoom("R1", uuid.NewString(), http.StatusServiceUnavailable)
	check(t, admin.QueryRow(ctx, `SELECT NOT EXISTS(TABLE app.reservations)
		AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.river_job)`).Scan(&ok))
	if !ok {
		t.Fatal("failed mail enqueue did not roll back booking reservation")
	}
	_, err = admin.Exec(ctx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
	check(t, err)
	expect(t, server.Serve, get(t, "/readyz", nil), http.StatusOK)

	keyR1 := uuid.NewString()
	resR1 := postRoom("R1", keyR1, http.StatusCreated)
	if replayID := postRoom("R1", keyR1, http.StatusCreated); replayID != resR1 {
		t.Fatalf("replay returned %q, want %q", replayID, resR1)
	}
	resR2 := postRoom("R2", uuid.NewString(), http.StatusCreated)
	resR3 := postRoom("R3", uuid.NewString(), http.StatusCreated)
	resR4 := postRoom("R4", uuid.NewString(), http.StatusCreated)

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

	runUntil := func(cond string, args ...any) {
		t.Helper()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- worker.Run(run, workerPool, client, 2, 2*time.Second) }()
		defer func() {
			stop()
			check(t, <-done)
		}()
		for {
			var matched bool
			check(t, admin.QueryRow(ctx, cond, args...).Scan(&matched))
			if matched {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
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
}
