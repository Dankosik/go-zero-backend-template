//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const bookingProductApp = "services/booking"

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestBookingAdoption(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	t.Setenv("GOTOOLCHAIN", "local")

	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	bin := t.TempDir()

	copyBookingBase(t, root, dir)
	rewriteBookingModule(t, dir)
	regenerateBookingBindings(t, dir)

	run(t, dir, "go", "mod", "tidy")
	baseMod := string(read(t, dir+"/go.mod"))
	for _, forbidden := range []string{"example.com/backend", "replace ", "github.com/riverqueue/", "github.com/nats-io/", "golang.org/x/oauth2"} {
		if strings.Contains(baseMod, forbidden) {
			t.Fatalf("base booking product pulled unexpected dependency %q", forbidden)
		}
	}
	run(t, dir, "go", "mod", "verify")
	baseTests := run(t, dir, "go", "test", "-mod=readonly", "-race", "-count=1", "-v", "./...")
	if strings.Contains(baseTests, "--- SKIP:") {
		t.Fatalf("unexpected skipped tests in base booking product:\n%s", baseTests)
	}
	for _, required := range []string{
		"--- PASS: TestCountHandlerFailsClosedAndSkips503OnCancel (",
		"--- PASS: TestNewProtectedAPIFailsClosedOnInvalidInputs (",
		"--- PASS: TestConfigValidation (",
		"--- PASS: TestLoadConfig (",
		"--- PASS: TestDecodeRejectsUnsupportedRepresentation (",
	} {
		if !strings.Contains(baseTests, required) {
			t.Fatalf("missing expected test pass %q in base booking product", required)
		}
	}

	baseAPI := filepath.Join(bin, "booking-api-base")
	baseMigrate := filepath.Join(bin, "booking-migrate-base")
	run(t, dir, "go", "build", "-mod=readonly", "-o", baseAPI, "./"+bookingProductApp+"/cmd/api")
	run(t, dir, "go", "build", "-mod=readonly", "-o", baseMigrate, "./"+bookingProductApp+"/cmd/migrate")
	baseAPIInfo := run(t, dir, "go", "version", "-m", baseAPI)
	for _, forbidden := range []string{"github.com/riverqueue/", "github.com/nats-io/", "github.com/pressly/goose/v3", "golang.org/x/oauth2", "example.com/backend"} {
		if strings.Contains(baseAPIInfo, forbidden) {
			t.Fatalf("base booking API linked forbidden module %q", forbidden)
		}
	}
	baseMigrateInfo := run(t, dir, "go", "version", "-m", baseMigrate)
	if !strings.Contains(baseMigrateInfo, "github.com/pressly/goose/v3") || strings.Contains(baseMigrateInfo, "github.com/riverqueue/") {
		t.Fatalf("unexpected base booking migrator dependencies")
	}

	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app")
	migCfg := cluster.Config("booking_migrator")
	appCfg := cluster.Config("booking_app")
	serviceDir := filepath.Join(dir, bookingProductApp)

	runBookingMigrate(t, baseMigrate, serviceDir, migCfg, "applied=2")
	runBookingMigrate(t, baseMigrate, serviceDir, migCfg, "applied=0")

	baseCtx, baseCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer baseCancel()
	admin, err := pgx.Connect(baseCtx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(context.Background())

	provider := identitytest.New(t, "booking-web", "booking-api", "booking.read booking.write")
	_, err = admin.Exec(baseCtx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1','R2'], '{}'::text[] FROM person`, provider.Issuer)
	check(t, err)

	tlsDir := t.TempDir()
	apiCA := probe.IssueTLS(t, tlsDir, "booking_api")
	issuerCAFile := filepath.Join(tlsDir, "issuer.crt")
	write(t, issuerCAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}))

	apiRoots := x509.NewCertPool()
	if !apiRoots.AppendCertsFromPEM(apiCA) {
		t.Fatal("invalid booking API test CA")
	}
	client := &http.Client{
		Timeout:   4 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: apiRoots}},
	}
	t.Cleanup(client.CloseIdleConnections)

	apiAddr := freeLoopbackAddr(t)
	apiCfgFile := filepath.Join(tlsDir, "booking.yaml")
	writeBookingAPIConfig(t, apiCfgFile, apiAddr, filepath.Join(tlsDir, "booking_api"), issuerCAFile, provider.Issuer, appCfg)

	token := provider.SignAccess(t, map[string]any{"sub": "employee", "scope": "booking.read booking.write"})
	baseProc := startBookingProc(t, baseAPI, apiCfgFile, client, "https://"+apiAddr)

	for _, req := range []*http.Request{
		mustBookingReq(t, baseCtx, http.MethodGet, "https://"+apiAddr+"/v1/unknown", "", "", ""),
		mustBookingReq(t, baseCtx, http.MethodDelete, "https://"+apiAddr+"/v1/reservations", "", "", ""),
	} {
		resp, err := client.Do(req)
		check(t, err)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("unauthenticated %s %s = %d, want 401 with Bearer challenge", req.Method, req.URL.Path, resp.StatusCode)
		}
	}

	keyR1 := uuid.NewString()
	idR1 := createBookingHTTPS(t, baseCtx, client, "https://"+apiAddr, token, keyR1, "R1", http.StatusCreated)
	if replayR1 := createBookingHTTPS(t, baseCtx, client, "https://"+apiAddr, token, keyR1, "R1", http.StatusCreated); replayR1 != idR1 {
		t.Fatalf("base booking replay returned %q, want %q", replayR1, idR1)
	}
	baseLogs := stopBookingProc(t, baseProc, "base-api")
	assertBookingShutdownOrder(t, baseLogs)
	assertBookingLogsRedacted(t, baseLogs, probe.Marker, token, keyR1, idR1, "employee@example.test")
	assertBookingSessionsZero(t, baseCtx, admin, "booking_app")

	const productExclusion = "github.com/riverqueue/river@v0.51.1"
	run(t, dir, "go", "mod", "edit", "-exclude="+productExclusion)
	copyBookingJobs(t, root, dir)
	rewriteBookingModule(t, dir)
	workerMain := filepath.Join(dir, bookingProductApp, "jobs/cmd/worker/main.go")
	write(t, workerMain, bytes.ReplaceAll(read(t, workerMain),
		[]byte("examples/booking/jobs/cmd/worker/worker.yaml"),
		[]byte(bookingProductApp+"/jobs/cmd/worker/worker.yaml")))
	run(t, dir, "go", "get", "github.com/riverqueue/river@v0.51.2", "github.com/riverqueue/river/riverdriver/riverpgxv5@v0.51.2")
	run(t, dir, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "verify")
	if !strings.Contains(string(read(t, dir+"/go.mod")), "exclude github.com/riverqueue/river v0.51.1") {
		t.Fatal("adding Jobs removed the product's module exclusion")
	}

	jobsTests := run(t, dir, "go", "test", "-mod=readonly", "-race", "-count=1", "-v", "./internal/platform/jobs/...", "./internal/platform/mail/...", "./"+bookingProductApp+"/jobs/...")
	if strings.Contains(jobsTests, "--- SKIP:") || !strings.Contains(jobsTests, "--- PASS: TestBookingConfirmationTemplateV1 (") {
		t.Fatalf("unexpected booking jobs unit test output:\n%s", jobsTests)
	}

	jobsAPI := filepath.Join(bin, "booking-api-jobs")
	jobsMigrate := filepath.Join(bin, "booking-migrate-jobs")
	jobsWorker := filepath.Join(bin, "booking-worker")
	run(t, dir, "go", "build", "-mod=readonly", "-o", jobsAPI, "./"+bookingProductApp+"/jobs/cmd/api")
	run(t, dir, "go", "build", "-mod=readonly", "-o", jobsMigrate, "./"+bookingProductApp+"/jobs/cmd/migrate")
	run(t, dir, "go", "build", "-mod=readonly", "-o", jobsWorker, "./"+bookingProductApp+"/jobs/cmd/worker")

	jobsAPIDeps := run(t, dir, "go", "list", "-deps", "./"+bookingProductApp+"/jobs/cmd/api")
	for _, forbidden := range []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "internal/platform/mail/resend", "internal/platform/mail/worker", "internal/platform/mail/template", "example.com/backend"} {
		if strings.Contains(jobsAPIDeps, forbidden) {
			t.Fatalf("booking jobs API pulled forbidden dependency %q", forbidden)
		}
	}
	workerDeps := run(t, dir, "go", "list", "-deps", "./"+bookingProductApp+"/jobs/cmd/worker")
	for _, forbidden := range []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "github.com/zeromicro/go-zero/rest", "example.com/backend"} {
		if strings.Contains(workerDeps, forbidden) {
			t.Fatalf("booking worker pulled forbidden dependency %q", forbidden)
		}
	}

	jobsCtx, jobsCancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer jobsCancel()

	workerPass := string(probe.Password())
	workerPassFile := filepath.Join(tlsDir, "booking_worker_password")
	write(t, workerPassFile, []byte(workerPass))
	_, err = admin.Exec(jobsCtx, fmt.Sprintf(`CREATE ROLE booking_worker LOGIN PASSWORD '%s';
		GRANT CONNECT ON DATABASE booking TO booking_worker;
		GRANT USAGE ON SCHEMA app TO booking_worker;
		ALTER ROLE booking_worker IN DATABASE booking SET search_path = app, pg_temp;`, workerPass))
	check(t, err)

	runBookingMigrate(t, jobsMigrate, serviceDir, migCfg, "applied=1")
	for _, verifyRel := range []string{"verify.sql", "jobs/verify.sql"} {
		path := filepath.Join(serviceDir, verifyRel)
		orig := read(t, path)
		write(t, path, []byte("SELECT false;"))
		runBookingMigrate(t, jobsMigrate, serviceDir, migCfg, "migration_postconditions")
		write(t, path, orig)
	}
	runBookingMigrate(t, jobsMigrate, serviceDir, migCfg, "applied=0")

	_, err = admin.Exec(jobsCtx, `INSERT INTO app.booking_contacts (customer_id, email)
		SELECT customer_id, 'employee@example.test' FROM app.office_staff`)
	check(t, err)

	_, err = admin.Exec(jobsCtx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
	check(t, err)
	refused := exec.CommandContext(jobsCtx, jobsAPI, "-f", apiCfgFile)
	refused.Env = cleanPGEnv(os.Environ())
	refusedOut, refusedErr := refused.CombinedOutput()
	if refusedErr == nil || !strings.Contains(string(refusedOut), "phase=startup outcome=failed cause=postgres_target") {
		t.Fatalf("expected startup refusal without mail grant, got err=%v out=%s", refusedErr, refusedOut)
	}
	assertBookingLogsRedacted(t, string(refusedOut), probe.Marker, token, workerPass)
	assertBookingSessionsZero(t, jobsCtx, admin, "booking_app")
	_, err = admin.Exec(jobsCtx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
	check(t, err)

	jobsProc := startBookingProc(t, jobsAPI, apiCfgFile, client, "https://"+apiAddr)

	_, err = admin.Exec(jobsCtx, "REVOKE INSERT (send_by) ON app.mail_deliveries FROM booking_app")
	check(t, err)
	readyResp, err := client.Get("https://" + apiAddr + "/readyz")
	check(t, err)
	_ = readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz without mail grant = %d, want 503", readyResp.StatusCode)
	}
	createBookingHTTPS(t, jobsCtx, client, "https://"+apiAddr, token, uuid.NewString(), "R2", http.StatusServiceUnavailable)
	var rolledBack bool
	check(t, admin.QueryRow(jobsCtx, `SELECT (SELECT count(*) FROM app.reservations WHERE room='R2')=0
		AND NOT EXISTS(TABLE app.mail_deliveries) AND NOT EXISTS(TABLE app.river_job)`).Scan(&rolledBack))
	if !rolledBack {
		t.Fatal("failed mail enqueue did not roll back booking reservation")
	}
	_, err = admin.Exec(jobsCtx, "GRANT INSERT (send_by) ON app.mail_deliveries TO booking_app")
	check(t, err)

	keyR2 := uuid.NewString()
	idR2 := createBookingHTTPS(t, jobsCtx, client, "https://"+apiAddr, token, keyR2, "R2", http.StatusCreated)
	jobsLogs1 := stopBookingProc(t, jobsProc, "jobs-api-1")
	assertBookingShutdownOrder(t, jobsLogs1)
	assertBookingLogsRedacted(t, jobsLogs1, probe.Marker, token, keyR2, idR2, "employee@example.test")
	assertBookingSessionsZero(t, jobsCtx, admin, "booking_app")

	jobsProc2 := startBookingProc(t, jobsAPI, apiCfgFile, client, "https://"+apiAddr)
	if replayR2 := createBookingHTTPS(t, jobsCtx, client, "https://"+apiAddr, token, keyR2, "R2", http.StatusCreated); replayR2 != idR2 {
		t.Fatalf("post-restart booking replay returned %q, want %q", replayR2, idR2)
	}
	jobsLogs2 := stopBookingProc(t, jobsProc2, "jobs-api-2")
	assertBookingShutdownOrder(t, jobsLogs2)
	assertBookingLogsRedacted(t, jobsLogs2, probe.Marker, token, keyR2, idR2, "employee@example.test")
	assertBookingSessionsZero(t, jobsCtx, admin, "booking_app")

	workerCtx, workerCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer workerCancel()

	mailSrv := mailtest.Start(t)
	workerCfgFile := filepath.Join(tlsDir, "worker.yaml")
	write(t, workerCfgFile, []byte(fmt.Sprintf(`Postgres:
  Address: %s
  Database: booking
  User: booking_worker
  PasswordFile: %s
  CAFile: %s
  MaxConns: 8
Mail:
  BaseURL: %s
  AccountID: %s
  APIKeyFile: %s
  CAFile: %s
  From: Booking <no-reply@example.test>
  RequestTimeoutMillis: 2000
  MaxWorkers: 2
`, appCfg.Address, workerPassFile, appCfg.CAFile, mailSrv.URL, mailSrv.AccountID, mailSrv.APIKeyFile, mailSrv.CAFile)))

	workerCmd := exec.CommandContext(workerCtx, jobsWorker, "-f", workerCfgFile)
	workerCmd.Env = cleanPGEnv(os.Environ())
	var workerOut syncBuffer
	workerCmd.Stdout, workerCmd.Stderr = &workerOut, &workerOut
	check(t, workerCmd.Start())
	workerDone := false
	t.Cleanup(func() {
		if !workerDone {
			_ = workerCmd.Process.Signal(syscall.SIGTERM)
			_ = workerCmd.Wait()
		}
	})

	var deliveryID string
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		var ok bool
		err := admin.QueryRow(workerCtx, `SELECT d.delivery_id::text,
			d.status='accepted' AND d.provider_name='resend' AND d.accepted_at IS NOT NULL
			AND d.finalized_at IS NOT NULL AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.source_id=$1`, idR2).Scan(&deliveryID, &ok)
		if err == nil && ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("booking worker did not complete delivery: err=%v out=%s", err, workerOut.String())
		}
	}
	check(t, workerCmd.Process.Signal(syscall.SIGTERM))
	check(t, workerCmd.Wait())
	workerDone = true
	assertBookingLogsRedacted(t, workerOut.String(), probe.Marker, workerPass, mailSrv.APIKey, "employee@example.test")
	assertBookingSessionsZero(t, workerCtx, admin, "booking_worker")

	stored, found := mailSrv.ByKey(deliveryID)
	if !found || len(mailSrv.Accepted()) != 1 || stored.To[0] != "employee@example.test" ||
		stored.Subject != "Booking confirmed: west / R2" || !strings.Contains(stored.Text, idR2) {
		t.Fatalf("unexpected delivered booking email: found=%v count=%d stored=%+v", found, len(mailSrv.Accepted()), stored)
	}
}

func copyBookingBase(t *testing.T, root, dir string) {
	t.Helper()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{"endpoint", "idempotency", "runtime", "postgres", "telemetry", "web", "identity/bearer"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal/platform", pkg), os.DirFS(filepath.Join(root, "internal/platform", pkg))))
	}
	dst := filepath.Join(dir, bookingProductApp)
	src := filepath.Join(root, "examples/booking")
	for _, file := range []string{"booking.go", "booking_unit_test.go", "booking.api", "verify.sql", "internal/handler/counthandler.go", "internal/handler/reservations.go"} {
		write(t, filepath.Join(dst, file), read(t, filepath.Join(src, file)))
	}
	for _, sub := range []string{"cmd", "migrations", "internal/app", "internal/svc"} {
		check(t, os.CopyFS(filepath.Join(dst, sub), os.DirFS(filepath.Join(src, sub))))
	}
}

func copyBookingJobs(t *testing.T, root, dir string) {
	t.Helper()
	for _, pkg := range []string{"jobs", "mail", "recovery"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal/platform", pkg), os.DirFS(filepath.Join(root, "internal/platform", pkg))))
	}
	check(t, os.CopyFS(filepath.Join(dir, bookingProductApp, "jobs"), os.DirFS(filepath.Join(root, "examples/booking/jobs"))))
}

func rewriteBookingModule(t *testing.T, dir string) {
	t.Helper()
	check(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		src := read(t, path)
		if !bytes.Contains(src, []byte("example.com/backend")) {
			return nil
		}
		out := bytes.ReplaceAll(src, []byte("example.com/backend/examples/booking"), []byte("example.org/acme/"+bookingProductApp))
		out = bytes.ReplaceAll(out, []byte("example.com/backend"), []byte("example.org/acme"))
		write(t, path, out)
		return nil
	}))
}

func regenerateBookingBindings(t *testing.T, dir string) {
	t.Helper()
	stage, err := filepath.EvalSymlinks(t.TempDir())
	check(t, err)
	spec := read(t, filepath.Join(dir, bookingProductApp, "booking.api"))
	write(t, filepath.Join(stage, bookingProductApp, "booking.api"), spec)
	write(t, filepath.Join(stage, "go.mod"), []byte("module example.org/acme\n\ngo "+strings.TrimPrefix(runtime.Version(), "go")+"\n"))
	run(t, stage, "go", "work", "init", ".")
	run(t, stage, "env", "HOME="+stage, "TMPDIR="+stage, "GOWORK="+stage+"/go.work", "goctl", "api", "go", "--api", bookingProductApp+"/booking.api", "--dir", bookingProductApp)
	for _, name := range []string{"internal/handler/routes.go", "internal/types/types.go"} {
		write(t, filepath.Join(dir, bookingProductApp, name), read(t, filepath.Join(stage, bookingProductApp, name)))
	}
}

func runBookingMigrate(t *testing.T, binary, workdir string, cfg postgres.Config, expect string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), binary)
	cmd.Dir = workdir
	cmd.Env = append(cleanPGEnv(os.Environ()),
		"DATA_ADDRESS="+cfg.Address,
		"DATA_PASSWORD_FILE="+cfg.PasswordFile,
		"DATA_CA_FILE="+cfg.CAFile,
	)
	out, err := cmd.CombinedOutput()
	got := strings.TrimSpace(string(out))
	wantErr := !strings.HasPrefix(expect, "applied=")
	if (err != nil) != wantErr || got != expect {
		t.Fatalf("booking migrate got %q (err=%v), want %q", got, err, expect)
	}
}

func cleanPGEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, entry := range env {
		if !strings.HasPrefix(entry, "PG") {
			out = append(out, entry)
		}
	}
	return out
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	addr := ln.Addr().String()
	check(t, ln.Close())
	return addr
}

func writeBookingAPIConfig(t *testing.T, path, listenOn, certDir, issuerCA, issuerURL string, pg postgres.Config) {
	t.Helper()
	write(t, path, []byte(fmt.Sprintf(`ListenOn: %s
TimeoutMillis: 2000
ShutdownWaitMillis: 5000
MaxBytes: 4096
MaxConcurrent: 8
TLS:
  CertFile: %s/server.crt
  KeyFile: %s/server.key
Identity:
  Issuer: %s
  CAFile: %s
  ClientID: booking-web
  Audience: booking-api
Postgres:
  Address: %s
  Database: %s
  User: %s
  PasswordFile: %s
  CAFile: %s
  MaxConns: 4
`, listenOn, certDir, certDir, issuerURL, issuerCA, pg.Address, pg.Database, pg.User, pg.PasswordFile, pg.CAFile)))
}

type bookingProc struct {
	cmd  *exec.Cmd
	logs *syncBuffer
	done bool
}

func startBookingProc(t *testing.T, binary, cfgFile string, client *http.Client, baseURL string) *bookingProc {
	t.Helper()
	logs := &syncBuffer{}
	cmd := exec.CommandContext(t.Context(), binary, "-f", cfgFile)
	cmd.Env = cleanPGEnv(os.Environ())
	cmd.Stdout, cmd.Stderr = logs, logs
	check(t, cmd.Start())
	p := &bookingProc{cmd: cmd, logs: logs}
	t.Cleanup(func() {
		if !p.done {
			_ = p.cmd.Process.Signal(syscall.SIGTERM)
			_ = p.cmd.Wait()
		}
	})
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		resp, err := client.Get(baseURL + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return p
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("booking API did not become ready: %s", logs.String())
		}
	}
}

func stopBookingProc(t *testing.T, p *bookingProc, name string) string {
	t.Helper()
	check(t, p.cmd.Process.Signal(syscall.SIGTERM))
	if err := p.cmd.Wait(); err != nil {
		t.Fatalf("%s did not drain cleanly: %v\n%s", name, err, p.logs.String())
	}
	p.done = true
	return p.logs.String()
}

func assertBookingShutdownOrder(t *testing.T, logs string) {
	t.Helper()
	phases := []string{
		"booking phase=stopping",
		"booking phase=users_done acquired=0",
		"booking phase=postgres_closed",
		"booking phase=trust_closed",
		"booking phase=logger_closing",
	}
	prev := -1
	for _, phase := range phases {
		idx := strings.Index(logs, phase)
		if idx < 0 || idx <= prev {
			t.Fatalf("missing or out-of-order shutdown phase %q in logs:\n%s", phase, logs)
		}
		prev = idx
	}
}

func assertBookingLogsRedacted(t *testing.T, logs string, forbidden ...string) {
	t.Helper()
	for _, secret := range forbidden {
		if secret != "" && strings.Contains(logs, secret) {
			t.Fatalf("sensitive value leaked in booking process logs")
		}
	}
}

func mustBookingReq(t *testing.T, ctx context.Context, method, url, token, idemKey, body string) *http.Request {
	t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rdr)
	check(t, err)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
	}
	return req
}

func createBookingHTTPS(t *testing.T, ctx context.Context, client *http.Client, baseURL, token, key, room string, wantStatus int) string {
	t.Helper()
	req := mustBookingReq(t, ctx, http.MethodPost, baseURL+"/v1/reservations", token, key, fmt.Sprintf(`{"room":%q}`, room))
	resp, err := client.Do(req)
	check(t, err)
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	_ = resp.Body.Close()
	if resp.StatusCode != wantStatus {
		t.Fatalf("POST /v1/reservations (%s) = %d body=%s, want %d", room, resp.StatusCode, raw, wantStatus)
	}
	if wantStatus != http.StatusCreated {
		return ""
	}
	var out struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(raw, &out))
	if out.ID == "" || resp.Header.Get("Location") != "/v1/reservations/"+out.ID {
		t.Fatalf("unexpected created response body=%s location=%q", raw, resp.Header.Get("Location"))
	}
	return out.ID
}

func assertBookingSessionsZero(t *testing.T, ctx context.Context, admin *pgx.Conn, role string) {
	t.Helper()
	var count int
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		check(t, admin.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename=$1", role).Scan(&count))
		if count == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("role %s kept %d active sessions after shutdown", role, count)
		}
	}
}
