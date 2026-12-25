//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestRunClosesPoolOnBindFailure(t *testing.T) {
	db := startDB(t)
	dir := t.TempDir()
	check(t, mtls.Write(dir, "other"))
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c := app.Config{
		ListenOn: listener.Addr().String(), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		Postgres: db.Cluster.Config("invitations_app"),
		TLS:      web.TLS{CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"},
	}
	hasSession := func() bool {
		t.Helper()
		var active bool
		err := db.Admin.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE usename = 'invitations_app')`).Scan(&active)
		if err != nil {
			t.Errorf("inspect application sessions: %T", err)
		}
		return active
	}
	if hasSession() {
		t.Fatal("expected an isolated application login")
	}
	c.TeamID = "10000000-0000-4000-8000-000000000001"
	c.Identity.ClientID, c.Identity.Audience = "team-web", "team-api"
	c.Identity.CAFile = dir + "/ca.pem"
	cert, err := tls.LoadX509KeyPair(c.TLS.CertFile, c.TLS.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	provider := identitytest.New(t, c.Identity.ClientID, c.Identity.Audience, "invitations.get")
	var connected atomic.Bool
	var connections atomic.Int32
	var jwksHits atomic.Int32
	issuer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jwksHits.Add(1)
		connected.Store(hasSession())
		provider.ServeHTTP(w, r)
	}))
	issuer.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	issuer.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			connections.Add(1)
		case http.StateClosed:
			connections.Add(-1)
		default:
		}
	}
	issuer.StartTLS()
	defer issuer.Close()
	c.Identity.Issuer = issuer.URL + "/realms/test"
	assertClosed := func(t *testing.T) {
		t.Helper()
		waitCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		pending := errors.New("still open")
		if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			if hasSession() || connections.Load() != 0 {
				return struct{}{}, pending
			}
			return struct{}{}, nil
		}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatal("PostgreSQL or issuer connection survived startup failure")
		}
	}
	for _, tc := range []struct {
		name, key string
		failure   error
	}{
		{"missingKey", dir + "/missing.key", web.ErrTrust},
		{"wrongKey", dir + "/other.key", web.ErrTrust},
		{"bind", c.TLS.KeyFile, web.ErrListen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := c
			cfg.TLS.KeyFile = tc.key
			connected.Store(false)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err := app.Run(ctx, cfg, nil)
			if !errors.Is(err, tc.failure) || !connected.Load() {
				t.Fatalf("expected a session before %v, got %v", tc.failure, err)
			}
			assertClosed(t)
		})
	}
	for _, tc := range []struct {
		name   string
		budget time.Duration
		cause  string
	}{
		{"startupDeadline", 250 * time.Millisecond, "startup_timeout"},
		{"connectionDeadline", 3 * time.Second, "postgres_timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gate := db.Cluster.Gate(t, "invitations_app")
			gate.Hold()
			defer gate.Drop()
			cfg := c
			cfg.Postgres = gate.Config
			startup, cancel := local.Startup(tc.budget)
			defer cancel()
			err := app.Run(startup, cfg, nil)
			gate.Wait(t)
			phase, cause := app.Failure(err)
			if phase != "startup" || cause != tc.cause || (startup.Err() != nil) != (tc.cause == "startup_timeout") {
				t.Fatalf("got %s/%s with startup=%v, want %s", phase, cause, startup.Err(), tc.cause)
			}
			assertClosed(t)
		})
	}
	bin := dir + "/api"
	check(t, exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../cmd/api").Run())
	t.Run("identityConfigVsProviderOutage", func(t *testing.T) {
		badPEM := dir + "/bad_issuer.pem"
		check(t, os.WriteFile(badPEM, []byte("not pem"), 0o600))
		for _, tc := range []struct {
			name, caFile string
		}{
			{"missingCA", dir + "/missing_issuer.pem"},
			{"invalidPEM", badPEM},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := c
				cfg.Identity.CAFile = tc.caFile
				jwksHits.Store(0)
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				err := app.Run(ctx, cfg, nil)
				if !errors.Is(err, identity.ErrConfig) || errors.Is(err, web.ErrTrust) {
					t.Fatalf("app.Run(%s) = %v, want identity.ErrConfig", tc.name, err)
				}
				assertClosed(t)
				refuseStartup(t, bin, cfg, "identity_config", nil)
				assertClosed(t)
				if jwksHits.Load() != 0 {
					t.Fatalf("%s contacted issuer %d times", tc.name, jwksHits.Load())
				}
			})
		}

		t.Run("providerOutageAndRecovery", func(t *testing.T) {
			provider.Down(true)
			defer provider.Down(false)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err := app.Run(ctx, c, nil)
			if !errors.Is(err, web.ErrTrust) || errors.Is(err, identity.ErrConfig) {
				t.Fatalf("app.Run(outage) = %v, want web.ErrTrust", err)
			}
			assertClosed(t)
			refuseStartup(t, bin, c, "trust_unavailable", nil)
			assertClosed(t)

			provider.Down(false)
			freeLn, err := net.Listen("tcp4", "127.0.0.1:0")
			check(t, err)
			listenOn := freeLn.Addr().String()
			check(t, freeLn.Close())
			liveCfg := c
			liveCfg.ListenOn = listenOn
			cfgBytes, err := json.Marshal(liveCfg)
			check(t, err)
			cfgFile := filepath.Join(t.TempDir(), "live.yaml")
			check(t, os.WriteFile(cfgFile, cfgBytes, 0o600))
			cmdCtx, cmdCancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cmdCancel()
			cmd := exec.CommandContext(cmdCtx, bin, "-f", cfgFile)
			out := &probe.SyncBuffer{}
			cmd.Stdout, cmd.Stderr = out, out
			check(t, cmd.Start())
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Signal(syscall.SIGTERM)
					_ = cmd.Wait()
				}
			}()
			roots, err := tlsroots.LoadFile(dir + "/ca.pem")
			check(t, err)
			apiClient := &http.Client{
				Timeout: 2 * time.Second,
				Transport: &http.Transport{
					TLSClientConfig: &tls.Config{
						MinVersion: tls.VersionTLS13,
						RootCAs:    roots,
					},
				},
			}
			defer apiClient.CloseIdleConnections()
			baseURL := "https://" + listenOn
			readyCtx, stopReady := context.WithTimeout(t.Context(), 5*time.Second)
			defer stopReady()
			pending := errors.New("not ready")
			if _, err := backoff.Retry(readyCtx, func() (struct{}, error) {
				req, err := http.NewRequestWithContext(readyCtx, http.MethodGet, baseURL+"/readyz", http.NoBody)
				if err != nil {
					return struct{}{}, backoff.Permanent(err)
				}
				resp, err := apiClient.Do(req)
				if err != nil {
					return struct{}{}, err
				}
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return struct{}{}, nil
				}
				return struct{}{}, pending
			}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
				t.Fatalf("invitations API did not recover after provider came back: %s", out.String())
			}
			const (
				accountID = "20000000-0000-4000-8000-000000000001"
				invID     = "30000000-0000-4000-8000-000000000001"
			)
			_, err = db.Admin.Exec(t.Context(), `INSERT INTO app.invitation_accounts (issuer, subject, account_id) VALUES ($1, 'employee', $2) ON CONFLICT DO NOTHING`, c.Identity.Issuer, accountID)
			check(t, err)
			_, err = db.Admin.Exec(t.Context(), `INSERT INTO app.team_members (team_id, account_id, active, can_invite, can_read_invitations) VALUES ($1, $2, true, true, true) ON CONFLICT DO NOTHING`, c.TeamID, accountID)
			check(t, err)
			_, err = db.Admin.Exec(t.Context(), `INSERT INTO app.invitations (team_id, id, created_by, email) VALUES ($1, $2, $3, 'alex@example.test') ON CONFLICT DO NOTHING`, c.TeamID, invID, accountID)
			check(t, err)
			unauthResp, err := apiClient.Get(baseURL + "/v1/invitations/" + invID)
			check(t, err)
			_ = unauthResp.Body.Close()
			if unauthResp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("unauthenticated GET = %d, want 401", unauthResp.StatusCode)
			}
			tok := provider.SignAccess(t, map[string]any{"iss": c.Identity.Issuer, "sub": "employee", "scope": "invitations.get"})
			authReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/invitations/"+invID, http.NoBody)
			check(t, err)
			authReq.Header.Set("Authorization", "Bearer "+tok)
			authResp, err := apiClient.Do(authReq)
			check(t, err)
			_ = authResp.Body.Close()
			if authResp.StatusCode != http.StatusOK {
				t.Fatalf("authorized GET = %d, want 200", authResp.StatusCode)
			}
			check(t, cmd.Process.Signal(syscall.SIGTERM))
			check(t, cmd.Wait())
			assertClosed(t)
		})
	})
	t.Run("term", func(t *testing.T) {
		gate := db.Cluster.Gate(t, "invitations_app")
		gate.Hold()
		defer gate.Drop()
		cfg := c
		cfg.Postgres = gate.Config
		refuseStartup(t, bin, cfg, "startup_canceled", gate)
		assertClosed(t)
	})
	t.Run("postgres", func(t *testing.T) {
		refuse := func(cfg app.Config, cause string) {
			t.Helper()
			refuseStartup(t, bin, cfg, cause, nil)
			assertClosed(t)
		}
		cfg := c
		cfg.Postgres.User = "invitations_migrator"
		refuse(cfg, "postgres_config")
		cfg = c
		cfg.Postgres.CAFile = c.Identity.CAFile
		refuse(cfg, "postgres_unavailable")
		cfg = c
		cfg.Postgres.PasswordFile = dir + "/wrong"
		check(t, os.WriteFile(cfg.Postgres.PasswordFile, probe.Password(), 0o600))
		refuse(cfg, "postgres_unavailable")
		execSQL := func(sql string) {
			t.Helper()
			_, err := db.Admin.Exec(t.Context(), sql)
			check(t, err)
		}
		execSQL("GRANT CREATE ON SCHEMA app TO invitations_app")
		refuse(c, "postgres_target")
		execSQL("REVOKE CREATE ON SCHEMA app FROM invitations_app")
		execSQL("REVOKE CONNECT ON DATABASE invitations FROM invitations_app")
		refuse(c, "postgres_unavailable")
		execSQL("GRANT CONNECT ON DATABASE invitations TO invitations_app")
		execSQL("ALTER TABLE app.invitations ALTER COLUMN email DROP NOT NULL")
		refuse(c, "postgres_target")
		execSQL("ALTER TABLE app.invitations ALTER COLUMN email SET NOT NULL")
		tx, err := db.Admin.Begin(t.Context())
		check(t, err)
		defer func() { check(t, tx.Rollback(t.Context())) }()
		_, err = tx.Exec(t.Context(), "LOCK TABLE app.team_members IN ACCESS EXCLUSIVE MODE")
		check(t, err)
		refuse(c, "postgres_unavailable")
	})
}

func refuseStartup(t *testing.T, bin string, cfg app.Config, cause string, gate *pgtest.Gate) {
	t.Helper()
	dir := t.TempDir()
	data, err := json.Marshal(cfg)
	check(t, err)
	check(t, os.WriteFile(dir+"/service.yaml", data, 0o600))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-f", dir+"/service.yaml")
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	check(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	if gate != nil {
		gate.Wait(t)
		check(t, cmd.Process.Signal(syscall.SIGTERM))
	}
	err = cmd.Wait()
	logs := output.String()
	for _, private := range []string{probe.Marker, dir, cfg.Postgres.Address, cfg.Postgres.PasswordFile, cfg.TLS.KeyFile, cfg.Identity.CAFile, "127.0.0.1", "PRIVATE KEY"} {
		if strings.Contains(logs, private) {
			t.Fatal("private startup diagnostic")
		}
	}
	if err == nil || cmd.ProcessState.ExitCode() != 1 || !strings.Contains(logs, "phase=startup outcome=failed cause="+cause+"\n") ||
		(cause != "postgres_config" && !strings.Contains(logs, "postgres_closed")) || strings.Contains(logs, "users_done") {
		t.Fatalf("expected bounded startup failure %s, got %v: %s", cause, err, logs)
	}
}
