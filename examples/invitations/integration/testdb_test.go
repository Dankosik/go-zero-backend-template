//go:build integration

package integration_test

import (
	"context"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations"
	invevents "example.com/backend/examples/invitations/events"
	invmail "example.com/backend/examples/invitations/events/mail"
	invjobs "example.com/backend/examples/invitations/jobs"
	"example.com/backend/internal/platform/jetstream"
	jobsmigrate "example.com/backend/internal/platform/jobs/migrate"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/pgtest"
)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func cleanupCtx(t testing.TB) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
}

func expect(t *testing.T, db *pgx.Conn, sql string, args ...any) {
	t.Helper()
	var ok bool
	check(t, db.QueryRow(t.Context(), sql, args...).Scan(&ok))
	if !ok {
		t.Fatalf("expected %s", sql)
	}
}

func connect(t *testing.T, server *broker.Server, role string) *jetstream.Client {
	t.Helper()
	client, err := jetstream.Open(t.Context(), server.Config(role))
	check(t, err)
	t.Cleanup(client.Conn.Close)
	return client
}

func connectConn(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = conn.Close(cleanCtx)
	})
	return conn
}

func openPool(t *testing.T, owner string, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func openWorkerPool(t *testing.T, owner string, cfg postgres.Config) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := postgres.NewWorkerPool(ctx, owner, cfg)
	check(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func newResendClient(t *testing.T, cfg resend.Config) *resend.Client {
	t.Helper()
	client, err := resend.New(cfg)
	check(t, err)
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := l.Addr().String()
	check(t, l.Close())
	return addr
}

func writeJSONFile(t *testing.T, dir, name string, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	check(t, err)
	path := filepath.Join(dir, name)
	check(t, os.WriteFile(path, raw, 0o600))
	return path
}

func buildBinary(t *testing.T, dir, name, pkg string) string {
	t.Helper()
	outPath := filepath.Join(dir, name)
	cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", outPath, pkg)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", pkg, err, out)
	}
	return outPath
}

func startBackground(t *testing.T, ctx context.Context, fn func(context.Context) error) (<-chan struct{}, func() error, func() error) {
	t.Helper()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = fn(runCtx)
	}()
	stopAndWait := sync.OnceValue(func() error {
		stop()
		<-done
		return runErr
	})
	t.Cleanup(func() {
		if err := stopAndWait(); err != nil && !t.Failed() {
			t.Errorf("background runner exit: %v", err)
		}
	})
	errFn := func() error {
		<-done
		return runErr
	}
	return done, errFn, stopAndWait
}

func awaitSQLOrDone(t *testing.T, ctx context.Context, conn *pgx.Conn, done <-chan struct{}, errFn func() error, timeout, interval time.Duration, query string, args ...any) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	pending := errors.New("condition is still false")
	_, err := backoff.Retry(waitCtx, func() (bool, error) {
		select {
		case <-done:
			if runErr := errFn(); runErr != nil {
				return false, backoff.Permanent(fmt.Errorf("runner exited before condition became true: %w", runErr))
			}
			return false, backoff.Permanent(errors.New("runner exited before condition became true"))
		default:
		}
		var ok bool
		if err := conn.QueryRow(waitCtx, query, args...).Scan(&ok); err != nil {
			return false, backoff.Permanent(err)
		}
		if !ok {
			return false, pending
		}
		return true, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(interval)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("waiting for %s: %v", query, err)
	}
}

func awaitCond(t *testing.T, ctx context.Context, desc string, checkFn func() bool) {
	t.Helper()
	pending := errors.New("condition not yet satisfied")
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		if checkFn() {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("timed out waiting for %s: %v", desc, err)
	}
}

func awaitCondOrDone(t *testing.T, ctx context.Context, desc string, done <-chan struct{}, errFn func() error, checkFn func() bool) {
	t.Helper()
	pending := errors.New("condition not yet satisfied")
	if _, err := backoff.Retry(ctx, func() (struct{}, error) {
		select {
		case <-done:
			if runErr := errFn(); runErr != nil {
				return struct{}{}, backoff.Permanent(fmt.Errorf("runner exited before %s: %w", desc, runErr))
			}
			return struct{}{}, backoff.Permanent(fmt.Errorf("runner exited before %s", desc))
		default:
		}
		if checkFn() {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("timed out waiting for %s: %v", desc, err)
	}
}

type testDB struct {
	Cluster    *pgtest.Cluster
	App, Admin *pgxpool.Pool
}

func migrateInvitations(t *testing.T, cluster *pgtest.Cluster, fsys fs.FS, verify string, want int) {
	t.Helper()
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "invitations", Roles: []string{"app"}, Migrations: fsys,
		VerifySQL: verify, Config: cluster.Config("invitations_migrator"),
	})
	check(t, err)
	if applied != want {
		t.Fatalf("applied %d migrations, want %d", applied, want)
	}
}

func startDB(t *testing.T) *testDB {
	t.Helper()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "invitations", "app")
	migrateInvitations(t, cluster, invitations.MigrationsFS, invitations.VerifySQL, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	t.Cleanup(admin.Close)
	app := openPool(t, "invitations", cluster.Config("invitations_app"))
	return &testDB{Cluster: cluster, App: app, Admin: admin}
}

func provisionDelivery(t *testing.T, cluster *pgtest.Cluster, variant string) {
	t.Helper()
	cluster.Prepare(t, "invitations", "app,worker")
	var extraFS fs.FS
	var extraVerify string
	switch variant {
	case "../jobs", "jobs":
		extraFS, extraVerify = invjobs.MigrationsFS, invjobs.VerifySQL
	case "../events", "events":
		extraFS, extraVerify = invevents.MigrationsFS, invevents.VerifySQL
	default:
		t.Fatalf("unknown invitations delivery variant %q", variant)
	}
	_, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "invitations", Roles: []string{"app", "worker"}, River: jobsmigrate.River{},
		Migrations: invitations.MigrationsFS, ExtraMigrations: []fs.FS{extraFS},
		VerifySQL: invitations.VerifySQL, ExtraVerifySQL: []string{extraVerify},
		Config: cluster.Config("invitations_migrator"),
	})
	check(t, err)
}

func provisionMailDB(t *testing.T, cluster *pgtest.Cluster) {
	t.Helper()
	cluster.Prepare(t, "mail", "worker")
	_, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "mail", Roles: []string{"worker"}, River: jobsmigrate.River{},
		Migrations: invmail.MigrationsFS, VerifySQL: invmail.VerifySQL,
		Config: cluster.Config("mail_migrator"),
	})
	check(t, err)
}

func createInvitationWithMail(t *testing.T, enqueueCtx context.Context, appPool *pgxpool.Pool, admin *pgx.Conn, enqueue func(context.Context, pgx.Tx, string) error, invID, recipient string) string {
	t.Helper()
	ctx := t.Context()
	check(t, pgx.BeginFunc(ctx, appPool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO app.invitations (id, team_id, created_by, email)
			VALUES ($1, gen_random_uuid(), gen_random_uuid(), $2)`, invID, recipient); err != nil {
			return err
		}
		return enqueue(enqueueCtx, tx, invID)
	}))
	var deliveryID string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", invID).Scan(&deliveryID))
	return deliveryID
}

type sentMail struct {
	ID      string
	To      []string          `json:"to"`
	Subject string            `json:"subject"`
	Text    string            `json:"text"`
	HTML    string            `json:"html"`
	Headers map[string]string `json:"headers"`
}

type stubMailAction struct {
	dropAfterAccept bool
	status          int
	errorName       string
	retryAfter      string
	invalidJSON200  bool
}

type resendStub struct {
	srv      *httptest.Server
	caPath   string
	keyPath  string
	apiKey   string
	total    atomic.Int64
	mu       sync.Mutex
	calls    map[string]int
	actions  map[string][]stubMailAction
	accepted map[string]sentMail
}

func startResendStub(t *testing.T) *resendStub {
	t.Helper()
	st := &resendStub{
		apiKey:   "re_invitations_test_key",
		calls:    make(map[string]int),
		actions:  make(map[string][]stubMailAction),
		accepted: make(map[string]sentMail),
	}
	st.srv = httptest.NewTLSServer(http.HandlerFunc(st.handle))
	t.Cleanup(st.srv.Close)
	dir := t.TempDir()
	st.caPath = filepath.Join(dir, "ca.crt")
	st.keyPath = filepath.Join(dir, "api.key")
	check(t, os.WriteFile(st.caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: st.srv.Certificate().Raw}), 0o600))
	check(t, os.WriteFile(st.keyPath, []byte(st.apiKey+"\n"), 0o600))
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

func (s *resendStub) queue(key string, acts ...stubMailAction) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.actions[key] = append(s.actions[key], acts...)
}

func (s *resendStub) byKey(key string) (sentMail, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.accepted[key]
	return m, ok
}

func (s *resendStub) callsTotal() int64 { return s.total.Load() }

func (s *resendStub) callsFor(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[key]
}

func (s *resendStub) handle(w http.ResponseWriter, r *http.Request) {
	s.total.Add(1)
	if r.Method != http.MethodPost || r.URL.Path != "/emails" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	key := r.Header.Get("Idempotency-Key")
	var msg sentMail
	if err := json.UnmarshalRead(r.Body, &msg); err != nil || key == "" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.calls[key]++
	var act stubMailAction
	if q := s.actions[key]; len(q) > 0 {
		act = q[0]
		s.actions[key] = q[1:]
	}
	if act.status != 0 {
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if act.retryAfter != "" {
			w.Header().Set("Retry-After", act.retryAfter)
		}
		w.WriteHeader(act.status)
		_, _ = fmt.Fprintf(w, `{"name":%q,"message":"stub error"}`, act.errorName)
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
	if act.invalidJSON200 {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"id":%q}`, stored.ID)
}
