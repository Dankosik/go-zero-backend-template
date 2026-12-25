//go:build integration

package integration_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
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
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/internal/platform/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestInvitationTrustConfigAndLifecycle(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "invitations", "app,worker")

	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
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
	issuerSrv := httptest.NewTestServer(t, provider)
	issuerSrv.TLS = &tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS13}
	issuerSrv.StartTLS()
	issuerURL := issuerSrv.URL + "/realms/test"

	const (
		teamID    = "10000000-0000-4000-8000-000000000001"
		accountID = "20000000-0000-4000-8000-000000000001"
	)

	apiBin := filepath.Join(t.TempDir(), "invitations-api")
	if out, err := exec.CommandContext(ctx, "go", "build", "-o", apiBin, "../jobs/cmd/api").CombinedOutput(); err != nil {
		t.Fatalf("build ../jobs/cmd/api: %v\n%s", err, out)
	}

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	apiAddr := ln.Addr().String()
	check(t, ln.Close())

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

	writeJSON := func(tb *testing.T, name string, v any) string {
		tb.Helper()
		raw, err := json.Marshal(v)
		check(tb, err)
		p := filepath.Join(tb.TempDir(), name)
		check(tb, os.WriteFile(p, raw, 0o600))
		return p
	}
	assertNoSecretLeak := func(tb *testing.T, text string, extra ...string) {
		tb.Helper()
		for _, s := range append([]string{dir, wrongDir, "PRIVATE KEY", "@example.test"}, extra...) {
			if s != "" && strings.Contains(text, s) {
				tb.Fatalf("diagnostic output leaked sensitive value %q:\n%s", s, text)
			}
		}
	}

	t.Run("startupTrustRefusal", func(t *testing.T) {
		cfg := validAPICfg
		cfg.Identity.CAFile = filepath.Join(wrongDir, "ca.pem")
		cfgPath := writeJSON(t, "invitations.yaml", cfg)
		runCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		out, err := exec.CommandContext(runCtx, apiBin, "-f", cfgPath).CombinedOutput()
		logs := string(out)
		assertNoSecretLeak(t, logs)
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok || exit.ExitCode() != 1 || !strings.Contains(logs, "invitations phase=startup outcome=failed cause=trust_unavailable\n") {
			t.Fatalf("wrong issuer CA: err=%v logs=%q, want exit 1 with trust_unavailable", err, logs)
		}
	})

	apiCfgPath := writeJSON(t, "invitations.yaml", validAPICfg)
	apiLogs := &probe.SyncBuffer{}
	apiCtx, stopAPI := context.WithCancel(ctx)
	apiCmd := exec.CommandContext(apiCtx, apiBin, "-f", apiCfgPath)
	apiCmd.Stdout, apiCmd.Stderr = apiLogs, apiLogs
	apiCmd.Cancel = func() error { return apiCmd.Process.Signal(syscall.SIGTERM) }
	apiCmd.WaitDelay = 8 * time.Second
	check(t, apiCmd.Start())
	waitAPI := sync.OnceValue(func() error {
		stopAPI()
		return apiCmd.Wait()
	})
	t.Cleanup(func() {
		if err := waitAPI(); err != nil && (!errors.Is(err, context.Canceled) || apiCmd.ProcessState == nil || !apiCmd.ProcessState.Success()) {
			t.Errorf("cleanup invitations API exit: %v", err)
		}
	})

	roots, err := tlsroots.LoadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13},
		},
	}
	defer client.CloseIdleConnections()

	apiBase := "https://" + apiAddr
	readyCtx, stopReady := context.WithTimeout(ctx, 10*time.Second)
	_, err = backoff.Retry(readyCtx, func() (struct{}, error) {
		resp, err := client.Get(apiBase + "/readyz")
		if err != nil {
			return struct{}{}, err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return struct{}{}, errors.New("not ready")
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	stopReady()
	if err != nil {
		t.Fatalf("API never became ready:\n%s", apiLogs.String())
	}

	_, err = admin.Exec(ctx, `WITH linked AS (
		INSERT INTO app.invitation_accounts (issuer, subject, account_id) VALUES ($1, 'employee', $2)
		RETURNING account_id
	) INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations)
		SELECT $3, account_id, true, true, true FROM linked`, issuerURL, accountID, teamID)
	check(t, err)

	validTok := provider.SignAccess(t, map[string]any{"iss": issuerURL})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiBase+"/v1/invitations", strings.NewReader(`{"email":"alice@example.test"}`))
	check(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+uuid.New().String()+`"`)
	req.Header.Set("Authorization", "Bearer "+validTok)
	resp, err := client.Do(req)
	check(t, err)
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	check(t, err)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("authorized create: got %d (%s), want 201", resp.StatusCode, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	check(t, json.Unmarshal(body, &created))
	var deliveryID string
	check(t, admin.QueryRow(ctx, `SELECT d.delivery_id::text FROM app.mail_deliveries d
		JOIN app.river_job j ON j.args->>'delivery_id'=d.delivery_id::text
		WHERE d.source_id=$1 AND d.status='pending' AND j.kind='mail_send_v1' AND j.queue='mail'`, created.ID).Scan(&deliveryID))
	if deliveryID == "" {
		t.Fatal("missing enqueued mail delivery")
	}

	if err := waitAPI(); err != nil && (!errors.Is(err, context.Canceled) || apiCmd.ProcessState == nil || !apiCmd.ProcessState.Success()) {
		t.Fatalf("invitations API did not stop cleanly: %v\n%s", err, apiLogs.String())
	}
	assertNoSecretLeak(t, apiLogs.String(), validTok)
}
