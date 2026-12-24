//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/app"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mailtest"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestInvitationCheckedInYAMLConfigs(t *testing.T) {
	apiCfg, err := app.LoadConfig([]string{"-f", "../cmd/api/invitations.yaml"})
	check(t, err)
	check(t, apiCfg.Validate())
	if apiCfg.Postgres.Database != "invitations" || apiCfg.Postgres.User != "invitations_app" ||
		apiCfg.Identity.ClientID != "team-web" || apiCfg.Identity.Audience != "team-api" {
		t.Fatalf("unexpected invitations.yaml config: %+v", apiCfg)
	}

	var workerCfg resendworker.Config
	check(t, local.LoadWithOptional("../jobs/cmd/worker/worker.yaml", &workerCfg))
	if workerCfg.Postgres.Database != "invitations" || workerCfg.Postgres.User != "invitations_worker" ||
		workerCfg.Mail.AccountID != "invitations-local" || workerCfg.Mail.BaseURL != "https://127.0.0.1:9444" {
		t.Fatalf("unexpected jobs worker.yaml config: %+v", workerCfg)
	}

	var sourceCfg struct {
		Postgres postgres.Config
		RPC      struct {
			Server       local.Server
			TLS          peer.TLS
			AllowedPeers []string
		}
	}
	check(t, local.LoadWithOptional("../events/cmd/mail-source/source.yaml", &sourceCfg))
	if sourceCfg.Postgres.User != "invitations_app" || len(sourceCfg.RPC.AllowedPeers) != 1 {
		t.Fatalf("unexpected mail-source source.yaml config: %+v", sourceCfg)
	}

	var splitWorkerCfg struct {
		Postgres postgres.Config
		Source   struct {
			Target        string
			ServerName    string
			TimeoutMillis int64
		}
		WorkloadTLS peer.TLS
		Mail        resend.Config
	}
	check(t, local.LoadWithOptional("../events/mail/cmd/worker/worker.yaml", &splitWorkerCfg))
	if splitWorkerCfg.Postgres.User != "mail_worker" || splitWorkerCfg.Source.ServerName != "invitations-mail.backend.internal" {
		t.Fatalf("unexpected split mail worker.yaml config: %+v", splitWorkerCfg)
	}
}

func TestInvitationTrustConfigAndLifecycle(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "invitations", "app,worker")

	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	t.Cleanup(cancel)

	admin, err := pgx.Connect(ctx, cluster.AdminDSN("invitations"))
	check(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	_, err = admin.Exec(ctx, "REVOKE CONNECT ON DATABASE invitations FROM invitations_app, invitations_worker")
	check(t, err)
	if out, err := cluster.MigrationFrom(t, "../jobs", "..", "invitations").CombinedOutput(); err != nil {
		t.Fatalf("migrate Invitations Jobs: %v\n%s", err, out)
	}
	_, err = admin.Exec(ctx, "GRANT CONNECT ON DATABASE invitations TO invitations_app, invitations_worker")
	check(t, err)

	dir := t.TempDir()
	check(t, mtls.Write(dir, "other"))
	wrongDir := t.TempDir()
	check(t, mtls.Write(wrongDir))

	serverCert, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	check(t, err)
	provider := identitytest.New(t, "team-web", "team-api", "invitations.get invitations.create")
	issuerSrv := httptest.NewUnstartedServer(provider)
	issuerSrv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS13}
	issuerSrv.StartTLS()
	t.Cleanup(issuerSrv.Close)
	issuerURL := issuerSrv.URL + "/realms/test"

	const teamID = "10000000-0000-4000-8000-000000000001"
	const accountID = "20000000-0000-4000-8000-000000000001"

	mailSrv := mailtest.Start(t)

	binDir := t.TempDir()
	apiBin := filepath.Join(binDir, "invitations-api")
	workerBin := filepath.Join(binDir, "invitations-worker")
	recoverBin := filepath.Join(binDir, "invitations-mail-recover")
	for _, b := range []struct {
		out string
		pkg string
	}{
		{apiBin, "../jobs/cmd/api"},
		{workerBin, "../jobs/cmd/worker"},
		{recoverBin, "../jobs/cmd/mail-recover"},
	} {
		if out, err := exec.CommandContext(ctx, "go", "build", "-o", b.out, b.pkg).CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", b.pkg, err, out)
		}
	}

	freeAddr := func(tb *testing.T) string {
		tb.Helper()
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		check(tb, err)
		addr := l.Addr().String()
		check(tb, l.Close())
		return addr
	}

	apiAddr := freeAddr(t)
	validAPICfg := app.Config{
		ListenOn:           apiAddr,
		TimeoutMillis:      2000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      8,
		TLS: web.TLS{
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		TeamID:   teamID,
		Postgres: cluster.Config("invitations_app"),
	}
	validAPICfg.Identity.Issuer = issuerURL
	validAPICfg.Identity.CAFile = filepath.Join(dir, "ca.pem")
	validAPICfg.Identity.ClientID = "team-web"
	validAPICfg.Identity.Audience = "team-api"

	workerKeyPath := filepath.Join(dir, "mutable_mail_api_key")
	check(t, os.WriteFile(workerKeyPath, []byte(mailSrv.APIKey+"\n"), 0o600))
	validWorkerMailCfg := mailSrv.Config("Invitations <no-reply@example.test>")
	validWorkerMailCfg.APIKeyFile = workerKeyPath
	validWorkerCfg := resendworker.Config{
		Postgres: cluster.Config("invitations_worker"),
		Mail:     validWorkerMailCfg,
	}

	badPassFile := filepath.Join(dir, "wrong_pg_password")
	check(t, os.WriteFile(badPassFile, []byte("wrong-password-canary-881\n"), 0o600))

	assertNoSecretLeak := func(tb *testing.T, text string, extra ...string) {
		tb.Helper()
		secrets := []string{
			dir,
			wrongDir,
			mailSrv.APIKey,
			mailSrv.OperatorAPIKey,
			"wrong-password-canary-881",
			"provider-error-canary",
			"PRIVATE KEY",
			"@example.test",
		}
		secrets = append(secrets, extra...)
		for _, s := range secrets {
			if s != "" && strings.Contains(text, s) {
				tb.Fatalf("diagnostic output leaked sensitive value %q:\n%s", s, text)
			}
		}
	}

	writeJSON := func(tb *testing.T, name string, v any) string {
		tb.Helper()
		raw, err := json.Marshal(v)
		check(tb, err)
		p := filepath.Join(tb.TempDir(), name)
		check(tb, os.WriteFile(p, raw, 0o600))
		return p
	}

	countRows := func(tb *testing.T, table string) int {
		tb.Helper()
		var n int
		check(tb, admin.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n))
		return n
	}

	t.Run("startupRefusalsBeforeServingOrClaiming", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			mutate    func(*app.Config)
			wantCause string
		}{
			{
				name:      "leading_zero_issuer_port",
				mutate:    func(c *app.Config) { c.Identity.Issuer = "https://127.0.0.1:09443/realms/test" },
				wantCause: "configuration_invalid",
			},
			{
				name:      "missing_issuer_ca_file",
				mutate:    func(c *app.Config) { c.Identity.CAFile = filepath.Join(dir, "absent_issuer.pem") },
				wantCause: "identity_config",
			},
			{
				name:      "wrong_issuer_ca",
				mutate:    func(c *app.Config) { c.Identity.CAFile = filepath.Join(wrongDir, "ca.pem") },
				wantCause: "trust_unavailable",
			},
			{
				name:      "cold_jwks_outage",
				mutate:    func(*app.Config) { provider.Down(true) },
				wantCause: "trust_unavailable",
			},
			{
				name:      "wrong_postgres_ca",
				mutate:    func(c *app.Config) { c.Postgres.CAFile = filepath.Join(wrongDir, "ca.pem") },
				wantCause: "postgres_unavailable",
			},
			{
				name:      "wrong_postgres_password",
				mutate:    func(c *app.Config) { c.Postgres.PasswordFile = badPassFile },
				wantCause: "postgres_unavailable",
			},
		} {
			t.Run("api/"+tc.name, func(t *testing.T) {
				cfg := validAPICfg
				t.Cleanup(func() { provider.Down(false) })
				tc.mutate(&cfg)
				cfgPath := writeJSON(t, "invitations.yaml", cfg)
				runCtx, stop := context.WithTimeout(ctx, 5*time.Second)
				defer stop()
				out, err := exec.CommandContext(runCtx, apiBin, "-f", cfgPath).CombinedOutput()
				logs := string(out)
				assertNoSecretLeak(t, logs)
				exit, ok := errors.AsType[*exec.ExitError](err)
				if !ok || exit.ExitCode() != 1 || !strings.Contains(logs, "invitations phase=startup outcome=failed cause="+tc.wantCause+"\n") {
					t.Fatalf("api %s: err=%v logs=%q, want exit 1 with cause=%s", tc.name, err, logs, tc.wantCause)
				}
			})
		}

		for _, tc := range []struct {
			name   string
			mutate func(*resendworker.Config)
		}{
			{
				name:   "http_mail_base_url",
				mutate: func(c *resendworker.Config) { c.Mail.BaseURL = "http://127.0.0.1:9444" },
			},
			{
				name:   "missing_mail_key_file",
				mutate: func(c *resendworker.Config) { c.Mail.APIKeyFile = filepath.Join(dir, "absent_key") },
			},
		} {
			t.Run("worker/"+tc.name, func(t *testing.T) {
				cfg := validWorkerCfg
				tc.mutate(&cfg)
				cfgPath := writeJSON(t, "worker.yaml", cfg)
				runCtx, stop := context.WithTimeout(ctx, 5*time.Second)
				defer stop()
				out, err := exec.CommandContext(runCtx, workerBin, "-f", cfgPath).CombinedOutput()
				logs := string(out)
				assertNoSecretLeak(t, logs)
				exit, ok := errors.AsType[*exec.ExitError](err)
				if !ok || exit.ExitCode() != 1 || !strings.Contains(logs, "worker_config_invalid") {
					t.Fatalf("worker %s: err=%v logs=%q, want exit 1 with worker_config_invalid", tc.name, err, logs)
				}
			})
		}

		if countRows(t, "app.invitations") != 0 || countRows(t, "app.mail_deliveries") != 0 || mailSrv.Calls() != 0 {
			t.Fatalf("failed startups created side effects: invitations=%d deliveries=%d calls=%d",
				countRows(t, "app.invitations"), countRows(t, "app.mail_deliveries"), mailSrv.Calls())
		}
	})

	apiCfgPath := writeJSON(t, "invitations.yaml", validAPICfg)
	apiLogs := &lockedBuffer{}
	apiCmd := exec.CommandContext(ctx, apiBin, "-f", apiCfgPath)
	apiCmd.Stdout, apiCmd.Stderr = apiLogs, apiLogs
	check(t, apiCmd.Start())
	apiDone := make(chan error, 1)
	go func() { apiDone <- apiCmd.Wait() }()
	stopAPI := func() {
		if apiCmd.Process == nil {
			return
		}
		_ = apiCmd.Process.Signal(syscall.SIGTERM)
		select {
		case err := <-apiDone:
			apiCmd.Process = nil
			if err != nil {
				t.Fatalf("invitations API exited with error: %v\n%s", err, apiLogs.String())
			}
		case <-time.After(8 * time.Second):
			_ = apiCmd.Process.Kill()
			t.Fatalf("invitations API did not stop cleanly\n%s", apiLogs.String())
		}
	}
	t.Cleanup(func() {
		if apiCmd.Process != nil {
			_ = apiCmd.Process.Signal(syscall.SIGTERM)
			if err := <-apiDone; err != nil {
				t.Errorf("cleanup invitations API exit: %v", err)
			}
		}
	})

	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid server CA")
	}
	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		},
	}
	defer client.CloseIdleConnections()

	apiBase := "https://" + apiAddr
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		resp, err := client.Get(apiBase + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("API never became ready:\n%s", apiLogs.String())
		}
	}

	probeStatus := func(tb *testing.T, path string) int {
		tb.Helper()
		resp, err := client.Get(apiBase + path)
		check(tb, err)
		defer resp.Body.Close()
		return resp.StatusCode
	}
	if probeStatus(t, "/livez") != http.StatusOK || probeStatus(t, "/readyz") != http.StatusOK {
		t.Fatal("expected /livez and /readyz to return 200")
	}

	postInvitation := func(tb *testing.T, token, idemKey, email string) (int, http.Header, []byte) {
		tb.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBase+"/v1/invitations",
			strings.NewReader(`{"email":"`+email+`"}`))
		check(tb, err)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+idemKey+`"`)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := client.Do(req)
		check(tb, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		check(tb, err)
		return resp.StatusCode, resp.Header, body
	}

	wrongAudTok := provider.SignAccess(t, map[string]any{"iss": issuerURL, "aud": "wrong-api"})
	wrongTypTok := provider.SignID(t, map[string]any{
		"iss": issuerURL, "sub": "employee", "aud": "team-api",
		"client_id": "team-web", "jti": "jti-wrong-typ", "scope": "invitations.create",
	})
	readOnlyTok := provider.SignAccess(t, map[string]any{"iss": issuerURL, "scope": "invitations.get"})
	validTok := provider.SignAccess(t, map[string]any{"iss": issuerURL})

	checkWrites := func(want int) {
		t.Helper()
		for _, table := range []string{"app.invitations", "app.request_receipt", "app.mail_deliveries", "app.river_job"} {
			if got := countRows(t, table); got != want {
				t.Fatalf("%s rows = %d, want %d", table, got, want)
			}
		}
	}
	key := uuid.NewString()
	code, _, body := postInvitation(t, validTok, key, "alice@example.test")
	if code != http.StatusForbidden {
		t.Fatalf("unlinked account: got %d (%s), want 403", code, body)
	}
	checkWrites(0)
	_, err = admin.Exec(ctx, `WITH linked AS (
		INSERT INTO app.invitation_accounts (issuer, subject, account_id) VALUES ($1, 'employee', $2)
		RETURNING account_id
	) INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
		SELECT $3, account_id, true, true, true FROM linked`, issuerURL, accountID, teamID)
	check(t, err)

	for _, tc := range []struct {
		name       string
		token      string
		wantStatus int
		wantAuth   string
	}{
		{"wrong_audience", wrongAudTok, http.StatusUnauthorized, "Bearer"},
		{"wrong_typ_jwt", wrongTypTok, http.StatusUnauthorized, "Bearer"},
		{"missing_scope", readOnlyTok, http.StatusForbidden, ""},
	} {
		code, hdr, body := postInvitation(t, tc.token, uuid.NewString(), "denied@example.test")
		if code != tc.wantStatus {
			t.Fatalf("%s: got %d (%s), want %d", tc.name, code, body, tc.wantStatus)
		}
		if tc.wantAuth != "" && hdr.Get("WWW-Authenticate") != tc.wantAuth {
			t.Fatalf("%s: WWW-Authenticate = %q, want %q", tc.name, hdr.Get("WWW-Authenticate"), tc.wantAuth)
		}
	}
	checkWrites(0)

	code, _, body = postInvitation(t, validTok, key, "alice@example.test")
	if code != http.StatusCreated {
		t.Fatalf("authorized create: got %d (%s), want 201", code, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(body, &created))
	var delivery1 string
	checkWrites(1)
	check(t, admin.QueryRow(ctx, `SELECT d.delivery_id::text FROM app.mail_deliveries d
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.source_id=$1 AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail'`, created.ID).Scan(&delivery1))

	runRecover := func(tb *testing.T, cfg resendcmd.Config, approval mailrecover.Approval) mailrecover.Report {
		tb.Helper()
		appPath := writeJSON(tb, "approval.json", approval)
		cfg.ApprovalFile = appPath
		cfgPath := writeJSON(tb, "recover.yaml", cfg)
		var stdout, stderr bytes.Buffer
		cmd := exec.CommandContext(ctx, recoverBin, "-f", cfgPath)
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil {
			tb.Fatalf("mail-recover failed: %v stdout=%q stderr=%q", err, stdout.String(), stderr.String())
		}
		assertNoSecretLeak(tb, stderr.String(), validTok)
		assertNoSecretLeak(tb, stdout.String(), validTok)
		var report mailrecover.Report
		check(tb, json.Unmarshal(stdout.Bytes(), &report))
		return report
	}

	inspectApproval := mailrecover.Approval{
		ID:         uuid.NewString(),
		DeliveryID: delivery1,
		Action:     mailrecover.ActionInspect,
		Actor:      "oncall-1",
		Reason:     "verify read-only inspection",
	}
	repNoMail := runRecover(t, resendcmd.Config{
		Postgres: cluster.Config("invitations_worker"),
		Operator: "oncall-1",
	}, inspectApproval)
	if repNoMail.Status != "pending" || mailSrv.Calls() != 0 || mailSrv.RetrieveCalls() != 0 {
		t.Fatalf("inspect without Mail triggered HTTP or wrong status: report=%+v calls=%d retrieves=%d",
			repNoMail, mailSrv.Calls(), mailSrv.RetrieveCalls())
	}
	repWithMail := runRecover(t, resendcmd.Config{
		Postgres: cluster.Config("invitations_worker"),
		Operator: "oncall-1",
		Mail:     &validWorkerMailCfg,
	}, inspectApproval)
	if repWithMail.Status != "pending" || repWithMail.Eligible == nil || !*repWithMail.Eligible ||
		mailSrv.Calls() != 0 || mailSrv.RetrieveCalls() != 0 {
		t.Fatalf("inspect with Mail triggered HTTP or wrong eligibility: report=%+v calls=%d retrieves=%d",
			repWithMail, mailSrv.Calls(), mailSrv.RetrieveCalls())
	}

	workerCfgPath := writeJSON(t, "worker.yaml", validWorkerCfg)
	type runningWorker struct {
		cmd  *exec.Cmd
		logs *lockedBuffer
		done chan error
	}
	startWorker := func(tb *testing.T) *runningWorker {
		tb.Helper()
		logs := &lockedBuffer{}
		cmd := exec.CommandContext(ctx, workerBin, "-f", workerCfgPath)
		cmd.Stdout, cmd.Stderr = logs, logs
		check(tb, cmd.Start())
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		w := &runningWorker{cmd: cmd, logs: logs, done: done}
		tb.Cleanup(func() {
			if w.cmd.Process != nil {
				_ = w.cmd.Process.Signal(syscall.SIGTERM)
				if err := <-w.done; err != nil {
					tb.Errorf("cleanup invitations worker exit: %v", err)
				}
			}
		})
		return w
	}
	stopWorker := func(tb *testing.T, w *runningWorker, extraSecrets ...string) {
		tb.Helper()
		check(tb, w.cmd.Process.Signal(syscall.SIGTERM))
		select {
		case err := <-w.done:
			w.cmd.Process = nil
			if err != nil {
				tb.Fatalf("worker stop error: %v\n%s", err, w.logs.String())
			}
		case <-time.After(10 * time.Second):
			_ = w.cmd.Process.Kill()
			tb.Fatalf("worker did not stop cleanly\n%s", w.logs.String())
		}
		assertNoSecretLeak(tb, w.logs.String(), append([]string{validTok}, extraSecrets...)...)
	}
	waitDB := func(tb *testing.T, query string, args ...any) {
		tb.Helper()
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			var ok bool
			check(tb, admin.QueryRow(ctx, query, args...).Scan(&ok))
			if ok {
				return
			}
			if time.Now().After(deadline) {
				tb.Fatalf("timed out waiting for DB condition: %s", query)
			}
		}
	}

	worker1 := startWorker(t)
	waitDB(t, `SELECT count(*)=1 FROM app.mail_deliveries d
		JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1 AND d.status='accepted' AND j.state='completed'`, delivery1)
	if mailSrv.Calls() != 1 || mailSrv.RetrieveCalls() != 0 {
		t.Fatalf("normal send expected 1 POST and 0 GET, got calls=%d retrieves=%d", mailSrv.Calls(), mailSrv.RetrieveCalls())
	}
	var scope1 string
	check(t, admin.QueryRow(ctx, "SELECT dedupe_scope FROM app.mail_deliveries WHERE delivery_id=$1", delivery1).Scan(&scope1))

	rotatedKey := mailSrv.RotateAPIKey(t)
	check(t, os.WriteFile(workerKeyPath, []byte(rotatedKey+"\n"), 0o600))

	code, _, body = postInvitation(t, validTok, uuid.NewString(), "bob@example.test")
	if code != http.StatusCreated {
		t.Fatalf("second create: got %d (%s), want 201", code, body)
	}
	check(t, json.Unmarshal(body, &created))
	var delivery2 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", created.ID).Scan(&delivery2))

	waitDB(t, `SELECT status='retryable' AND last_error_code='mail_auth_or_domain' AND attempt_count>=1 AND uncertain_since IS NULL
		FROM app.mail_deliveries WHERE delivery_id=$1`, delivery2)
	stopWorker(t, worker1, rotatedKey)

	worker2 := startWorker(t)
	waitDB(t, `SELECT count(*)=1 FROM app.mail_deliveries d
		JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1 AND d.status='accepted' AND j.state='completed'`, delivery2)
	var scope2 string
	check(t, admin.QueryRow(ctx, "SELECT dedupe_scope FROM app.mail_deliveries WHERE delivery_id=$1", delivery2).Scan(&scope2))
	if scope2 != scope1 {
		t.Fatalf("dedupe_scope changed across key rotation: before=%q after=%q", scope1, scope2)
	}
	stopWorker(t, worker2, rotatedKey)

	code, _, body = postInvitation(t, validTok, uuid.NewString(), "carol@example.test")
	if code != http.StatusCreated {
		t.Fatalf("third create: got %d (%s), want 201", code, body)
	}
	check(t, json.Unmarshal(body, &created))
	var delivery3 string
	check(t, admin.QueryRow(ctx, "SELECT delivery_id::text FROM app.mail_deliveries WHERE source_id=$1", created.ID).Scan(&delivery3))
	mailSrv.QueueFor(delivery3, mailtest.Action{DropAfterAccept: true})

	worker3 := startWorker(t)
	waitDB(t, `SELECT status='uncertain' AND uncertain_since IS NOT NULL FROM app.mail_deliveries WHERE delivery_id=$1`, delivery3)
	stopWorker(t, worker3, rotatedKey)

	stored, ok := mailSrv.ByKey(delivery3)
	if !ok {
		t.Fatal("expected provider to have accepted delivery3 before reply drop")
	}
	callsBeforeConfirm := mailSrv.Calls()
	var d3Attempt int64
	var d3JobState string
	var d3JobAttempt int
	check(t, admin.QueryRow(ctx, `SELECT d.attempt_count, j.state::text, j.attempt
		FROM app.mail_deliveries d JOIN app.river_job j ON j.id=d.river_job_id
		WHERE d.delivery_id=$1`, delivery3).Scan(&d3Attempt, &d3JobState, &d3JobAttempt))

	opMailCfg := mailSrv.OperatorConfig("Invitations <no-reply@example.test>")
	confirmRep := runRecover(t, resendcmd.Config{
		Postgres:     cluster.Config("invitations_worker"),
		Operator:     "oncall-1",
		OperatorMail: &opMailCfg,
	}, mailrecover.Approval{
		ID:                   uuid.NewString(),
		DeliveryID:           delivery3,
		Action:               mailrecover.ActionConfirmAccepted,
		Actor:                "oncall-1",
		Reason:               "verify operator key confirms acceptance without sending key",
		EvidenceRef:          "provider-dashboard:" + stored.ID,
		ExpectedStatus:       "uncertain",
		ExpectedAttempt:      d3Attempt,
		ExpectedJobState:     d3JobState,
		ExpectedJobAttempt:   d3JobAttempt,
		ProviderName:         "resend",
		ProviderMessageID:    stored.ID,
		RequireProviderCheck: true,
	})
	if confirmRep.Status != "accepted" || confirmRep.ProviderMessageID != stored.ID ||
		mailSrv.Calls() != callsBeforeConfirm || mailSrv.RetrieveCalls() != 1 {
		t.Fatalf("operator confirm_accepted mismatch: report=%+v calls=%d/%d retrieves=%d",
			confirmRep, mailSrv.Calls(), callsBeforeConfirm, mailSrv.RetrieveCalls())
	}

	_, err = admin.Exec(ctx, "REVOKE INSERT(created_by) ON app.invitations FROM invitations_app")
	check(t, err)
	if probeStatus(t, "/livez") != http.StatusOK || probeStatus(t, "/readyz") != http.StatusServiceUnavailable {
		t.Fatal("revoking DB column grant must flip /readyz to 503 while keeping /livez 200")
	}
	_, err = admin.Exec(ctx, "GRANT INSERT(created_by) ON app.invitations TO invitations_app")
	check(t, err)
	if probeStatus(t, "/readyz") != http.StatusOK {
		t.Fatal("restoring DB column grant must restore /readyz to 200 without restart")
	}

	stopAPI()
	assertNoSecretLeak(t, apiLogs.String(), validTok, rotatedKey)
}
