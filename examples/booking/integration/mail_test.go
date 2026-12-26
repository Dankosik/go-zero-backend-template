//go:build integration

package booking_test

import (
	"context"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	bookingschema "example.com/backend/examples/booking/schema"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/jobs"
	mailenqueue "example.com/backend/internal/platform/mail/enqueue"
	"example.com/backend/internal/platform/mail/migrate"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

type sentEmail struct {
	ID      string
	To      []string `json:"to"`
	Subject string   `json:"subject"`
	Text    string   `json:"text"`
	HTML    string   `json:"html"`
}

type stubAction struct {
	dropAfterAccept bool
	retryAfter      string
}

type resendStub struct {
	srv      *httptest.Server
	caPath   string
	keyPath  string
	calls    atomic.Int64
	mu       sync.Mutex
	actions  map[string][]stubAction
	accepted map[string]sentEmail
}

func startResendStub(t *testing.T) *resendStub {
	t.Helper()
	st := &resendStub{
		actions:  make(map[string][]stubAction),
		accepted: make(map[string]sentEmail),
	}
	st.srv = httptest.NewTLSServer(http.HandlerFunc(st.handle))
	t.Cleanup(st.srv.Close)
	dir := t.TempDir()
	st.caPath = filepath.Join(dir, "ca.crt")
	st.keyPath = filepath.Join(dir, "api.key")
	check(t, os.WriteFile(st.caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: st.srv.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(st.keyPath, []byte("re_booking_test_key\n"), 0o600))
	return st
}

func (s *resendStub) config(from string) resend.Config {
	return resend.Config{
		BaseURL:              s.srv.URL,
		APIKeyFile:           s.keyPath,
		CAFile:               s.caPath,
		From:                 from,
		RequestTimeoutMillis: 2000,
	}
}

func (s *resendStub) queue(key string, act stubAction) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.actions[key] = append(s.actions[key], act)
}

func (s *resendStub) byKey(key string) (sentEmail, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.accepted[key]
	return m, ok
}

func (s *resendStub) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.accepted)
}

func (s *resendStub) handle(w http.ResponseWriter, r *http.Request) {
	s.calls.Add(1)
	if r.Method != http.MethodPost || r.URL.Path != "/emails" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	var msg sentEmail
	if err := json.UnmarshalRead(r.Body, &msg); err != nil || key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	var act stubAction
	if q := s.actions[key]; len(q) > 0 {
		act = q[0]
		s.actions[key] = q[1:]
	}
	if act.retryAfter != "" {
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", act.retryAfter)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"name":"rate_limit_exceeded","message":"slow down"}`))
		return
	}
	stored, exists := s.accepted[key]
	if !exists {
		msg.ID = "re_" + uuid.NewV7().String()
		s.accepted[key] = msg
		stored = msg
	}
	s.mu.Unlock()
	if act.dropAfterAccept {
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"id":%q}`, stored.ID)
}

type bookingMailEnv struct {
	admin      *pgx.Conn
	appPool    *pgxpool.Pool
	workerPool *pgxpool.Pool
	provider   *identitytest.Provider
	trust      *identity.Trust
	httpServe  http.HandlerFunc
	mailSrv    *resendStub
	client     *resend.Client
	mailWorker resendworker.Local
}

func newBookingMailEnv(t *testing.T, rooms []string) *bookingMailEnv {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app,worker")
	opts := mailmigrate.AppProducer("booking", bookingschema.Migrations(), bookingjobs.Migrations())
	opts.Config = cluster.Config("booking_migrator")
	applied, err := migrate.Run(t.Context(), opts)
	check(t, err)
	if applied != 4 {
		t.Fatalf("applied %d booking migrations, want 4", applied)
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
	workerPool, err := postgres.NewWorkerPool(ctx, "booking", cluster.Config("booking_worker"))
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

	api, err := newProtectedAPI(t, appPool, trust, &booking.Delivery{Attach: producer.Attach})
	check(t, err)

	mailSrv := startResendStub(t)
	client, err := resend.New(mailSrv.config("Booking <no-reply@example.test>"))
	check(t, err)
	t.Cleanup(client.CloseIdleConnections)

	return &bookingMailEnv{
		admin:      admin,
		appPool:    appPool,
		workerPool: workerPool,
		provider:   p,
		trust:      trust,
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
		checkedInWorker.MaxWorkers != 2 || checkedInWorker.Mail.BaseURL != "https://127.0.0.1:9444" {
		t.Fatalf("unexpected booking worker.yaml config: %+v", checkedInWorker)
	}

	env := newBookingMailEnv(t, []string{"R1", "R2", "R3", "R4", "R5", "R6", "R7"})

	verify, err := os.ReadFile("../jobs/verify.sql")
	check(t, err)
	var ok bool
	check(t, env.admin.QueryRow(t.Context(), string(verify)).Scan(&ok))
	if !ok {
		t.Fatal("booking mail verify.sql failed")
	}

	t.Run("AtomicEnqueueRollbackAndDelivery", func(t *testing.T) {
		ctx := t.Context()
		keyR1 := uuid.New().String()
		resR1 := env.postRoom(t, "R1", keyR1, http.StatusCreated)
		if replayID := env.postRoom(t, "R1", keyR1, http.StatusCreated); replayID != resR1 {
			t.Fatalf("replay returned %q, want %q", replayID, resR1)
		}
		_, err := env.admin.Exec(ctx, "CREATE UNIQUE INDEX one_notice_per_kind ON app.mail_deliveries (source_kind)")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			if _, err := env.admin.Exec(cleanCtx, "DROP INDEX IF EXISTS app.one_notice_per_kind"); err != nil {
				t.Errorf("restore mail indexes: %v", err)
			}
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

		delR1 := env.deliveryIDFor(t, resR1)
		delR2 := env.deliveryIDFor(t, resR2)
		delR3 := env.deliveryIDFor(t, resR3)
		delR4 := env.deliveryIDFor(t, resR4)

		_, err = env.admin.Exec(ctx, "UPDATE app.office_staff SET rooms = ARRAY['R1','R3','R4','R5','R6','R7']")
		check(t, err)
		_, err = env.admin.Exec(ctx, "DELETE FROM app.reservations WHERE reservation_id=$1", resR3)
		check(t, err)
		env.mailSrv.queue(delR4, stubAction{dropAfterAccept: true})

		_, err = env.admin.Exec(ctx, "REVOKE SELECT ON app.booking_mail_source FROM booking_worker")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			if _, err := env.admin.Exec(cleanCtx, "GRANT SELECT ON app.booking_mail_source TO booking_worker"); err != nil {
				t.Errorf("restore booking worker grant: %v", err)
			}
		})
		if err := env.mailWorker.Run(ctx, env.workerPool, env.client, 1, time.Second); !errors.Is(err, jobs.ErrAccess) {
			t.Fatalf("missing booking mail source grant: %v", err)
		}
		_, err = env.admin.Exec(ctx, "GRANT SELECT ON app.booking_mail_source TO booking_worker")
		check(t, err)

		env.runWorkerUntil(t, 2, `SELECT count(*)=4 FROM app.river_job WHERE queue=$1 AND attempt >= 1 AND state <> 'running'`, mailenqueue.Queue)

		var sent bool
		check(t, env.admin.QueryRow(ctx, `SELECT status='sent' AND provider_name='resend' AND provider_message_id IS NOT NULL
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR1).Scan(&sent))
		if !sent {
			t.Fatal("R1 confirmation was not marked sent")
		}
		storedR1, found := env.mailSrv.byKey(delR1)
		if !found || !slices.Equal(storedR1.To, []string{"employee@example.test"}) ||
			storedR1.Subject != "Booking confirmed: west / R1" ||
			!strings.Contains(storedR1.Text, resR1) || !strings.Contains(storedR1.HTML, resR1) {
			t.Fatalf("unexpected R1 email: %+v", storedR1)
		}

		var cancelled bool
		check(t, env.admin.QueryRow(ctx, `SELECT status='cancelled' AND last_error_code='room_access_revoked'
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR2).Scan(&cancelled))
		if !cancelled {
			t.Fatal("R2 was not cancelled on room revocation")
		}
		if _, exists := env.mailSrv.byKey(delR2); exists {
			t.Fatal("revoked room R2 contacted provider")
		}

		check(t, env.admin.QueryRow(ctx, `SELECT status='cancelled' AND last_error_code='reservation_inactive'
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR3).Scan(&cancelled))
		if !cancelled {
			t.Fatal("deleted reservation R3 was not cancelled")
		}
		if _, exists := env.mailSrv.byKey(delR3); exists {
			t.Fatal("deleted reservation R3 contacted provider")
		}

		var pendingR4 bool
		check(t, env.admin.QueryRow(ctx, `SELECT status='pending' AND attempt_count=1 AND last_error_code='mail_retryable'
			FROM app.mail_deliveries WHERE delivery_id=$1`, delR4).Scan(&pendingR4))
		if !pendingR4 {
			t.Fatal("R4 lost reply was not left pending with mail_retryable")
		}
		_, err = env.admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR4)
		check(t, err)
		env.runWorkerUntil(t, 2, `SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, delR4)

		if env.mailSrv.count() != 2 {
			t.Fatalf("expected exactly 2 distinct emails accepted (R1, R4), got %d", env.mailSrv.count())
		}

		resR6 := env.postRoom(t, "R6", uuid.New().String(), http.StatusCreated)
		delR6 := env.deliveryIDFor(t, resR6)
		env.mailSrv.queue(delR6, stubAction{retryAfter: "1"})
		env.runWorkerUntil(t, 2, `SELECT status='sent' AND attempt_count=2 FROM app.mail_deliveries WHERE delivery_id=$1`, delR6)
		if _, ok := env.mailSrv.byKey(delR6); !ok || env.mailSrv.count() != 3 {
			t.Fatal("expected exactly R1, R4 and R6 after the rate limit retry")
		}
	})

	t.Run("MissingContactRetriedThenDelivered", func(t *testing.T) {
		ctx := t.Context()
		accepted := env.mailSrv.count()
		resR5 := env.postRoom(t, "R5", uuid.New().String(), http.StatusCreated)
		delR5 := env.deliveryIDFor(t, resR5)
		_, err := env.admin.Exec(ctx, "DELETE FROM app.booking_contacts")
		check(t, err)
		callsBefore := env.mailSrv.calls.Load()
		env.runWorkerUntil(t, 2, `SELECT d.status='pending' AND d.last_error_code='mail_recipient_missing' AND d.attempt_count=1
			FROM app.mail_deliveries d WHERE d.delivery_id=$1`, delR5)
		if env.mailSrv.calls.Load() != callsBefore {
			t.Fatalf("missing booking contact made %d HTTP calls, want 0", env.mailSrv.calls.Load()-callsBefore)
		}

		_, err = env.admin.Exec(ctx, `INSERT INTO app.booking_contacts (customer_id, email)
			SELECT customer_id, 'restored@example.test' FROM app.office_staff`)
		check(t, err)
		_, err = env.admin.Exec(ctx, "UPDATE app.river_job SET state='available', scheduled_at=now() WHERE args->>'delivery_id'=$1", delR5)
		check(t, err)
		env.runWorkerUntil(t, 2, `SELECT status='sent' AND last_error_code IS NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delR5)
		storedR5, foundR5 := env.mailSrv.byKey(delR5)
		if !foundR5 || env.mailSrv.count() != accepted+1 || !slices.Equal(storedR5.To, []string{"restored@example.test"}) || storedR5.Subject != "Booking confirmed: west / R5" {
			t.Fatalf("unexpected R5 email: %+v", storedR5)
		}
	})

	t.Run("RemovedStaffCancelsDelivery", func(t *testing.T) {
		ctx := t.Context()
		resR7 := env.postRoom(t, "R7", uuid.New().String(), http.StatusCreated)
		delR7 := env.deliveryIDFor(t, resR7)
		_, err := env.admin.Exec(ctx, "DELETE FROM app.office_staff")
		check(t, err)
		callsBeforeR7 := env.mailSrv.calls.Load()
		env.runWorkerUntil(t, 2, `SELECT d.status='cancelled' AND d.last_error_code='room_access_revoked' AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.delivery_id=$1`, delR7)
		if env.mailSrv.calls.Load() != callsBeforeR7 {
			t.Fatalf("removed staff delivery made %d HTTP calls, want 0", env.mailSrv.calls.Load()-callsBeforeR7)
		}
		if _, ok := env.mailSrv.byKey(delR7); ok {
			t.Fatal("provider accepted a confirmation after staff removal")
		}
	})
}

func TestBookingHTTPAndRPCMailDelivery(t *testing.T) {
	env := newBookingMailEnv(t, []string{"R1", "R2", "R3"})

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test"))
	rpcAddr := bookingFreeAddr(t)
	rpcCfg := bookingrpc.ServerConfig{
		Delivery: &bookingrpc.Delivery{Attach: producer.Attach},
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
		if _, _, err := bookingrpc.NewServer(t.Context(), short, env.trust, env.appPool); err == nil || !strings.Contains(err.Error(), "TimeoutMillis") {
			t.Errorf("RPC with TimeoutMillis=%d returned %v, want timeout configuration error", timeout, err)
		}
	}

	rpcServer, closeResources, err := bookingrpc.NewServer(t.Context(), rpcCfg, env.trust, env.appPool)
	check(t, err)
	t.Cleanup(closeResources)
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

	t.Run("ReservationGrant", func(t *testing.T) {
		ctx := t.Context()
		_, err := env.admin.Exec(ctx, "REVOKE INSERT ON app.reservations FROM booking_app")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			if _, err := env.admin.Exec(cleanCtx, "GRANT INSERT ON app.reservations TO booking_app"); err != nil {
				t.Errorf("restore reservation grant: %v", err)
			}
		})
		expect(t, env.httpServe, get(t, "/readyz", nil), http.StatusServiceUnavailable)
		if rpcclient.Ready(ctx, conn) {
			t.Fatal("RPC reported ready without reservation INSERT")
		}
		_, err = env.admin.Exec(ctx, "GRANT INSERT ON app.reservations TO booking_app")
		check(t, err)
		expect(t, env.httpServe, get(t, "/readyz", nil), http.StatusOK)
		if !rpcclient.Ready(ctx, conn) {
			t.Fatal("RPC did not recover after restoring reservation INSERT")
		}
	})

	keyRPCFirst := uuid.New().String()
	t.Run("MissingMailGrantRollsBackRPC", func(t *testing.T) {
		ctx := t.Context()
		_, err := env.admin.Exec(ctx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
		check(t, err)
		t.Cleanup(func() {
			cleanCtx, cancel := cleanupContext(t)
			defer cancel()
			if _, err := env.admin.Exec(cleanCtx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app"); err != nil {
				t.Errorf("restore mail grant: %v", err)
			}
		})
		expect(t, env.httpServe, get(t, "/readyz", nil), http.StatusServiceUnavailable)
		if _, _, err := bookingrpc.NewServer(ctx, rpcCfg, env.trust, env.appPool); !errors.Is(err, postgres.ErrTarget) {
			t.Fatalf("RPC startup without mail grant = %v, want postgres.ErrTarget", err)
		}
		hc, err := healthClient.Check(ctx, &health.HealthCheckRequest{})
		check(t, err)
		if hc.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("RPC health without mail grant = %v, want NOT_SERVING", hc.GetStatus())
		}
		_, rpcErr := rpcClient.CreateReservation(rpcCtx(t), &bookingv1.CreateReservationRequest{
			RequestKey: new(keyRPCFirst),
			Room:       new("R1"),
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
		expect(t, env.httpServe, get(t, "/readyz", nil), http.StatusOK)
		if !rpcclient.Ready(ctx, conn) {
			t.Fatal("booking RPC did not recover after the mail grant was restored")
		}
	})

	t.Run("CrossTransportReplayAndDelivery", func(t *testing.T) {
		ctx := t.Context()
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

		env.runWorkerUntil(t, 0, `SELECT count(*)=2 FROM app.mail_deliveries WHERE status='sent'`)
		if env.mailSrv.count() != 2 {
			t.Fatalf("expected 2 delivered confirmation emails across HTTP and RPC, got %d", env.mailSrv.count())
		}
	})
}
