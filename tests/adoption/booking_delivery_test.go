//go:build integration

package adoption_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"go.yaml.in/yaml/v3"
	"golang.org/x/mod/modfile"

	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/adoptiontest"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const bookingProductApp = "services/booking"

func TestBookingAdoption(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	check(t, err)
	dir := t.TempDir()
	bin := t.TempDir()

	copyBookingBase(t, root, dir)
	bookingMove := pathRewrite{old: "example.com/backend/examples/booking", new: "example.org/acme/" + bookingProductApp}
	rewriteProduct(t, dir, bookingMove)
	serviceDir := filepath.Join(dir, bookingProductApp)
	regenerateOpenAPI(t, root, serviceDir)
	assertNoTemplateReferences(t, dir)

	run(t, dir, "go", "mod", "tidy")
	adoptiontest.Product(t, dir, "github.com/riverqueue/", "github.com/nats-io/", "github.com/resend/resend-go/v4", "github.com/wneessen/go-mail")
	run(t, dir, "go", "mod", "verify")
	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp, Test: "TestCountHandlerFailsClosedAndSkips503OnCancel"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp, Test: "TestNewProtectedAPIFailsClosedOnInvalidInputs"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp + "/internal/app", Test: "TestConfigValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp + "/internal/app", Test: "TestLoadConfig"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/web", Test: "TestDecodeRejectsUnsupportedRepresentation"},
	)

	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{
			name:       "booking-api-base",
			pkg:        "./" + bookingProductApp + "/cmd/api",
			forbidMods: []string{"github.com/riverqueue/", "github.com/nats-io/", "github.com/pressly/goose/v3"},
			forbidPkgs: []string{"example.org/acme/internal/platform/identity/browser", "example.org/acme/internal/platform/delegation"},
		},
		{
			name:       "booking-migrate-base",
			pkg:        "./" + bookingProductApp + "/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3"},
			forbidMods: []string{"github.com/riverqueue/", "golang.org/x/oauth2"},
		},
	})
	baseAPI := filepath.Join(bin, "booking-api-base")
	baseMigrate := filepath.Join(bin, "booking-migrate-base")

	cluster := pgtest.StartFrom(t, dir)
	cluster.Prepare(t, "booking", "app")
	migCfg := cluster.Config("booking_migrator")
	appCfg := cluster.Config("booking_app")

	assertMigrationPlan(t, serviceDir, baseMigrate, []string{"app"}, false)
	runAdoptedMigrate(t, baseMigrate, serviceDir, migCfg, "applied=2")
	runAdoptedMigrate(t, baseMigrate, serviceDir, migCfg, "applied=0")

	baseCtx, baseCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer baseCancel()
	admin, err := pgx.Connect(baseCtx, cluster.AdminDSN("booking"))
	check(t, err)
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = admin.Close(cleanCtx)
	}()

	provider := identitytest.New(t, "booking-web", "booking-api", "booking.read booking.write")
	_, err = admin.Exec(baseCtx, `WITH staff AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee'), ($1, 'colleague') RETURNING account_id
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1','R2'], '{}'::text[] FROM staff`, provider.Issuer)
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

	invalidCLI, stopCLI := context.WithTimeout(baseCtx, 5*time.Second)
	defer stopCLI()
	cmd := exec.CommandContext(invalidCLI, baseAPI, "-f", apiCfgFile, "-f", apiCfgFile)
	cmd.Env = cleanPGEnv(os.Environ())
	if out, err := cmd.CombinedOutput(); err == nil || strings.TrimSpace(string(out)) != "booking phase=startup outcome=failed cause=configuration_invalid" {
		t.Fatalf("duplicate booking configuration flags did not produce a safe startup rejection: %v", err)
	}

	token := provider.SignAccess(t, map[string]any{"sub": "employee", "scope": "booking.read booking.write"})
	baseForbidden := []string{probe.Marker, token}
	baseProc := startHostProc(t, hostProcConfig{
		env:       cleanPGEnv(os.Environ()),
		readyURL:  "https://" + apiAddr,
		client:    client,
		forbidden: baseForbidden,
	}, baseAPI, "-f", apiCfgFile)
	keyR1 := uuid.New().String()
	reserveR1 := func() string {
		req := bookingRequest(t, baseCtx, "https://"+apiAddr, token, keyR1, "R1")
		return createdBookingID(t, probe.SendWith(client, req, 4096))
	}
	idR1 := reserveR1()
	if replayR1 := reserveR1(); replayR1 != idR1 {
		t.Fatalf("base booking replay returned %q, want %q", replayR1, idR1)
	}
	stopHostProc(t, baseProc, "base-api", probe.Marker, token, keyR1, idR1)

	rootGoMod := filepath.Join(root, "go.mod")
	riverVer := requiredModuleVersion(t, rootGoMod, "github.com/riverqueue/river")
	riverDriverVer := requiredModuleVersion(t, rootGoMod, "github.com/riverqueue/river/riverdriver/riverpgxv5")
	resendVer := requiredModuleVersion(t, rootGoMod, "github.com/resend/resend-go/v4")
	smtpVer := requiredModuleVersion(t, rootGoMod, "github.com/wneessen/go-mail")
	const productExclusion = "github.com/riverqueue/river@v0.0.1"
	run(t, dir, "go", "mod", "edit", "-exclude="+productExclusion)
	copyBookingJobs(t, root, dir)
	rewriteProduct(t, dir, bookingMove)
	workerMain := filepath.Join(dir, bookingProductApp, "jobs", "cmd", "worker", "main.go")
	write(t, workerMain, bytes.ReplaceAll(read(t, workerMain),
		[]byte("examples/booking/jobs/cmd/worker/worker.yaml"),
		[]byte(bookingProductApp+"/jobs/cmd/worker/worker.yaml")))
	assertNoTemplateReferences(t, dir)
	run(t, dir, "go", "get",
		"github.com/riverqueue/river@"+riverVer,
		"github.com/riverqueue/river/riverdriver/riverpgxv5@"+riverDriverVer,
		"github.com/resend/resend-go/v4@"+resendVer,
		"github.com/wneessen/go-mail@"+smtpVer,
	)
	run(t, dir, "go", "mod", "tidy")
	run(t, dir, "go", "mod", "verify")
	jobsMod := adoptiontest.Product(t, dir)
	if !slices.ContainsFunc(jobsMod.Exclude, func(ex *modfile.Exclude) bool {
		return ex.Mod.String() == productExclusion
	}) {
		t.Fatal("adding Jobs removed the product's module exclusion")
	}

	adoptiontest.RunGoTest(t, dir, []string{"-mod=readonly", "-race", "-count=1", "./internal/platform/jobs/...", "./internal/platform/mail/...", "./" + bookingProductApp + "/jobs/..."},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/mail/worker", Test: "TestWorkerValidation"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/mail/resend", Test: "TestConfigValidationAndRedaction"},
		adoptiontest.RequiredTest{Package: "example.org/acme/internal/platform/mail/smtp", Test: "TestConfigValidationAndRedaction"},
		adoptiontest.RequiredTest{Package: "example.org/acme/" + bookingProductApp + "/jobs/prepare", Test: "TestBookingConfirmationTemplateV1"},
	)

	verifyAdoptedCommands(t, dir, bin, []adoptedCommandSpec{
		{
			name:       "booking-api-jobs",
			pkg:        "./" + bookingProductApp + "/jobs/cmd/api",
			reqMods:    []string{"github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "github.com/resend/resend-go/v4", "github.com/wneessen/go-mail"},
			forbidPkgs: []string{
				"example.org/acme/internal/platform/mail/resend",
				"example.org/acme/internal/platform/mail/smtp",
				"example.org/acme/internal/platform/mail/worker",
				"example.org/acme/internal/platform/mail/template",
			},
		},
		{
			name:       "booking-migrate-jobs",
			pkg:        "./" + bookingProductApp + "/jobs/cmd/migrate",
			reqMods:    []string{"github.com/pressly/goose/v3", "github.com/riverqueue/river"},
			forbidMods: []string{"github.com/nats-io/", "github.com/resend/resend-go/v4", "github.com/wneessen/go-mail", "golang.org/x/oauth2"},
		},
		{
			name:       "booking-worker",
			pkg:        "./" + bookingProductApp + "/jobs/cmd/worker",
			reqMods:    []string{"github.com/riverqueue/river", "github.com/resend/resend-go/v4"},
			forbidMods: []string{"github.com/nats-io/", "github.com/pressly/goose/v3", "github.com/zeromicro/go-zero", "github.com/wneessen/go-mail"},
			forbidPkgs: []string{"example.org/acme/internal/platform/web"},
		},
	})
	jobsAPI := filepath.Join(bin, "booking-api-jobs")
	jobsMigrate := filepath.Join(bin, "booking-migrate-jobs")
	jobsWorker := filepath.Join(bin, "booking-worker")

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

	assertMigrationPlan(t, serviceDir, jobsMigrate, []string{"app", "worker"}, true)
	runAdoptedMigrate(t, jobsMigrate, serviceDir, migCfg, "applied=2")
	runAdoptedMigrate(t, jobsMigrate, serviceDir, migCfg, "applied=0")

	_, err = admin.Exec(jobsCtx, `INSERT INTO app.booking_contacts (customer_id, email)
		SELECT account_id, subject || '@example.test' FROM app.customers`)
	check(t, err)

	otherToken := provider.SignAccess(t, map[string]any{"sub": "colleague", "scope": "booking.read booking.write"})
	keyR2, otherKey := uuid.New().String(), uuid.New().String()
	jobsForbidden := []string{probe.Marker, token, otherToken, keyR2, otherKey, "employee@example.test", "colleague@example.test"}
	jobsProc := startHostProc(t, hostProcConfig{
		env:       cleanPGEnv(os.Environ()),
		readyURL:  "https://" + apiAddr,
		client:    client,
		forbidden: jobsForbidden,
	}, jobsAPI, "-f", apiCfgFile)
	first, second := contendForRoom(t, admin, client,
		bookingRequest(t, jobsCtx, "https://"+apiAddr, token, keyR2, "R2"),
		bookingRequest(t, jobsCtx, "https://"+apiAddr, otherToken, otherKey, "R2"))
	recipient := "employee@example.test"
	if second.Status == http.StatusCreated {
		first, second = second, first
		recipient = "colleague@example.test"
	}
	idR2 := createdBookingID(t, first)
	check(t, second.Err)
	var problem struct {
		Code string `json:"code"`
	}
	check(t, json.Unmarshal(second.Body, &problem))
	if second.Status != http.StatusConflict || problem.Code != "conflict" {
		t.Fatalf("losing reservation returned %d %s, want 409 conflict", second.Status, second.Body)
	}
	jobsLogs := stopHostProc(t, jobsProc, "jobs-api", append(jobsForbidden, idR2)...)
	assertShutdownPhases(t, jobsLogs, "booking", standardShutdownPhases...)
	pgtest.AwaitSQL(t, admin, 2*time.Second, 20*time.Millisecond, "SELECT count(*) = 0 FROM pg_stat_activity WHERE usename = 'booking_app'")
	var single bool
	check(t, admin.QueryRow(jobsCtx, `SELECT
		(SELECT count(*) FROM app.reservations WHERE office='west' AND room='R2')=1
		AND (SELECT count(*) FROM app.mail_deliveries)=1
		AND (SELECT count(*) FROM app.river_job)=1`).Scan(&single))
	if !single {
		t.Fatal("expected one reservation for R2, one delivery and one job")
	}

	workerCtx, workerCancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer workerCancel()

	mailSrv := startAdoptedResendStub(t)
	workerCfgFile := filepath.Join(tlsDir, "worker.yaml")
	workerCfg, err := yaml.Marshal(struct {
		Postgres postgres.Config `yaml:"Postgres"`
		Mail     resend.Config   `yaml:"Mail"`
	}{
		Postgres: postgres.Config{
			Address:      appCfg.Address,
			Database:     "booking",
			User:         "booking_worker",
			PasswordFile: workerPassFile,
			CAFile:       appCfg.CAFile,
			MaxConns:     8,
		},
		Mail: mailSrv.config("Booking <no-reply@example.test>"),
	})
	check(t, err)
	write(t, workerCfgFile, workerCfg)

	workerForbidden := []string{probe.Marker, workerPass, mailSrv.apiKey, "employee@example.test", "colleague@example.test"}
	workerProc := startHostProc(t, hostProcConfig{
		env:       cleanPGEnv(os.Environ()),
		forbidden: workerForbidden,
	}, jobsWorker, "-f", workerCfgFile)
	pollCtx, pollCancel := context.WithTimeout(workerCtx, 20*time.Second)
	defer pollCancel()
	pending := errors.New("delivery not yet completed")
	deliveryID, err := backoff.Retry(pollCtx, func() (string, error) {
		select {
		case <-workerProc.Done():
			return "", backoff.Permanent(errors.New("booking worker exited before completing delivery"))
		default:
		}
		var id string
		var ok bool
		err := admin.QueryRow(pollCtx, `SELECT d.delivery_id::text,
			d.status='sent' AND d.provider_name='resend' AND d.provider_message_id IS NOT NULL
			AND d.finalized_at IS NOT NULL AND j.state='completed'
			FROM app.mail_deliveries d JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
			WHERE d.source_id=$1`, idR2).Scan(&id, &ok)
		if err == nil && ok {
			return id, nil
		}
		if err != nil {
			return "", err
		}
		return "", pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		workerLogs := workerProc.Output()
		assertLogsRedacted(t, workerLogs, workerForbidden...)
		t.Fatalf("booking worker did not complete delivery: err=%v out=%s", err, workerLogs)
	}
	stopHostProc(t, workerProc, "jobs-worker", workerForbidden...)
	pgtest.AwaitSQL(t, admin, 2*time.Second, 20*time.Millisecond, "SELECT count(*) = 0 FROM pg_stat_activity WHERE usename = 'booking_worker'")

	stored, found, count := mailSrv.byKey(deliveryID)
	if !found || count != 1 || len(stored.To) != 1 || stored.To[0] != recipient ||
		stored.Subject != "Booking confirmed: west / R2" || !strings.Contains(stored.Text, idR2) {
		t.Fatalf("unexpected delivered booking email: found=%v count=%d stored=%+v", found, count, stored)
	}
}

type adoptedResendPayload struct {
	To      []string `json:"to"`
	Subject string   `json:"subject"`
	Text    string   `json:"text"`
}

type adoptedResendStub struct {
	server  *httptest.Server
	apiKey  string
	keyFile string
	caFile  string

	mu       sync.Mutex
	accepted map[string]adoptedResendPayload
}

func startAdoptedResendStub(t *testing.T) *adoptedResendStub {
	t.Helper()
	s := &adoptedResendStub{
		apiKey:   string(probe.Password()),
		accepted: map[string]adoptedResendPayload{},
	}
	s.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/emails" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+s.apiKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if key == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var payload adoptedResendPayload
		if err := json.UnmarshalRead(r.Body, &payload); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		if _, exists := s.accepted[key]; !exists {
			s.accepted[key] = payload
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"adopt-booking-1"}`)
	}))
	t.Cleanup(s.server.Close)
	dir := t.TempDir()
	s.keyFile = filepath.Join(dir, "resend_api_key")
	s.caFile = filepath.Join(dir, "resend_ca.pem")
	write(t, s.keyFile, []byte(s.apiKey+"\n"))
	write(t, s.caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.server.Certificate().Raw}))
	return s
}

func (s *adoptedResendStub) config(from string) resend.Config {
	return resend.Config{
		BaseURL:              s.server.URL,
		APIKeyFile:           s.keyFile,
		CAFile:               s.caFile,
		From:                 from,
		RequestTimeoutMillis: 2000,
	}
}

func (s *adoptedResendStub) byKey(key string) (adoptedResendPayload, bool, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.accepted[key]
	return p, ok, len(s.accepted)
}

func copyBookingBase(t *testing.T, root, dir string) {
	t.Helper()
	for _, file := range []string{"LICENSE", "go.mod", "go.sum", "deploy/postgres.sql"} {
		write(t, filepath.Join(dir, file), read(t, filepath.Join(root, file)))
	}
	for _, pkg := range []string{"bearerapi", "endpoint", "idempotency", "regfile", "runtime", "secretfile", "tlsroots", "pgapi", "postgres", "proc", "telemetry", "web", "identity/bearer"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
	}
	dst := filepath.Join(dir, bookingProductApp)
	src := filepath.Join(root, "examples", "booking")
	for _, file := range []string{"booking.go", "booking_unit_test.go"} {
		write(t, filepath.Join(dst, file), read(t, filepath.Join(src, file)))
	}
	for _, sub := range []string{"api", "cmd", "schema", "internal/app", "internal/handler", "internal/svc"} {
		check(t, os.CopyFS(filepath.Join(dst, sub), os.DirFS(filepath.Join(src, sub))))
	}
}

func copyBookingJobs(t *testing.T, root, dir string) {
	t.Helper()
	for _, pkg := range []string{"jobs", "mail", "mailjob", "worker"} {
		check(t, os.CopyFS(filepath.Join(dir, "internal", "platform", pkg), os.DirFS(filepath.Join(root, "internal", "platform", pkg))))
	}
	check(t, os.CopyFS(filepath.Join(dir, bookingProductApp, "jobs"), os.DirFS(filepath.Join(root, "examples", "booking", "jobs"))))
}

func runAdoptedMigrate(t *testing.T, binary, workdir string, cfg postgres.Config, expect string) {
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
		t.Fatalf("%s got %q (err=%v), want %q", filepath.Base(binary), got, err, expect)
	}
}

func cleanPGEnv(env []string) []string {
	return slices.DeleteFunc(slices.Clone(env), func(entry string) bool {
		return strings.HasPrefix(entry, "PG")
	})
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	addr := ln.Addr().String()
	check(t, ln.Close())
	return addr
}

type bookingTLSConfig struct {
	CertFile string `yaml:"CertFile"`
	KeyFile  string `yaml:"KeyFile"`
}

type bookingIdentityConfig struct {
	Issuer   string `yaml:"Issuer"`
	CAFile   string `yaml:"CAFile"`
	ClientID string `yaml:"ClientID"`
	Audience string `yaml:"Audience"`
}

type bookingAPIConfig struct {
	ListenOn           string                `yaml:"ListenOn"`
	TimeoutMillis      int64                 `yaml:"TimeoutMillis"`
	ShutdownWaitMillis int64                 `yaml:"ShutdownWaitMillis"`
	MaxBytes           int64                 `yaml:"MaxBytes"`
	MaxConcurrent      int                   `yaml:"MaxConcurrent"`
	TLS                bookingTLSConfig      `yaml:"TLS"`
	Identity           bookingIdentityConfig `yaml:"Identity"`
	Postgres           postgres.Config       `yaml:"Postgres"`
}

func writeBookingAPIConfig(t *testing.T, path, listenOn, certDir, issuerCA, issuerURL string, pg postgres.Config) {
	t.Helper()
	pg.MaxConns = 4
	raw, err := yaml.Marshal(bookingAPIConfig{
		ListenOn:           listenOn,
		TimeoutMillis:      2000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      8,
		TLS: bookingTLSConfig{
			CertFile: certDir + "/server.crt",
			KeyFile:  certDir + "/server.key",
		},
		Identity: bookingIdentityConfig{
			Issuer:   issuerURL,
			CAFile:   issuerCA,
			ClientID: "booking-web",
			Audience: "booking-api",
		},
		Postgres: pg,
	})
	check(t, err)
	write(t, path, raw)
}

func bookingRequest(t *testing.T, ctx context.Context, baseURL, token, key, room string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/reservations", strings.NewReader(fmt.Sprintf(`{"room":%q}`, room)))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	return req
}

func contendForRoom(t *testing.T, admin *pgx.Conn, client *http.Client, a, b *http.Request) (probe.HTTPResult, probe.HTTPResult) {
	t.Helper()
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := admin.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	_, err = tx.Exec(ctx, "LOCK TABLE app.reservations IN SHARE MODE")
	check(t, err)
	var first, second probe.HTTPResult
	wg.Go(func() { first = probe.SendWith(client, a, 4096) })
	wg.Go(func() { second = probe.SendWith(client, b, 4096) })
	pgtest.AwaitSQL(t, admin, time.Second, 5*time.Millisecond, `SELECT count(*)=2 FROM pg_locks
		WHERE relation='app.reservations'::regclass AND mode='RowExclusiveLock' AND NOT granted`)
	check(t, tx.Commit(ctx))
	wg.Wait()
	return first, second
}

func createdBookingID(t *testing.T, resp probe.HTTPResult) string {
	t.Helper()
	check(t, resp.Err)
	if resp.Status != http.StatusCreated {
		t.Fatalf("POST /v1/reservations = %d body=%s, want 201", resp.Status, resp.Body)
	}
	var out struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(resp.Body, &out))
	if out.ID == "" || resp.Header.Get("Location") != "/v1/reservations/"+out.ID {
		t.Fatalf("unexpected created response body=%s location=%q", resp.Body, resp.Header.Get("Location"))
	}
	return out.ID
}
