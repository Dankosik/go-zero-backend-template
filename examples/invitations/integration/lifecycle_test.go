//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/pgapi"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/proc"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/telemetry"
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
	issuer := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	drain := func(t *testing.T, complete bool) {
		t.Helper()
		oteltest.IsolateGlobals(t)
		trust, err := identity.OpenTrust(c.Identity.TrustSource)
		check(t, err)
		var closed atomic.Int32
		defer func() {
			if closed.Load() == 0 {
				trust.Close()
			}
		}()
		check(t, trust.Ready(t.Context()))
		cfg := c.Server
		cfg.ListenOn = freeAddress(t)
		cfg.TimeoutMillis, cfg.ShutdownWaitMillis = 500, 2500
		base := "http://" + cfg.ListenOn
		var wg sync.WaitGroup
		defer wg.Wait()
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		entered := make(chan struct{})
		done := make(chan error, 1)
		var pool *pgxpool.Pool
		wg.Go(func() {
			done <- pgapi.Run(ctx, pgapi.Options{
				Owner: "invitations", ServiceName: "invitations", Postgres: c.Postgres, StartupTimeout: time.Second,
			}, func(_ context.Context, p *pgxpool.Pool) (*web.Server, func(), error) {
				pool = p
				t.Cleanup(pool.Close)
				s, err := web.New(cfg, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					conn, err := p.Acquire(r.Context())
					if err != nil {
						t.Errorf("acquire: %T", err)
						return
					}
					defer conn.Release()
					close(entered)
					<-release
				}))
				return s, func() {
					closed.Add(1)
					if p.Stat().AcquiredConns() != 0 {
						t.Error("closing resources before handler finished")
					}
					trust.Close()
				}, err
			})
		})
		if got := probe.WaitReady(ctx, base, 200, 4096); got.Status != 200 {
			t.Fatalf("readiness: %d %v", got.Status, got.Err)
		}
		wg.Go(func() { probe.Get(t.Context(), base+"/hold", 4096) })
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("request did not acquire a connection")
		}
		cancel()
		if got := probe.Get(t.Context(), base+"/readyz", 4096); got.Status != 503 || closed.Load() != 0 {
			t.Fatalf("drain readiness %d, resource closes %d", got.Status, closed.Load())
		}
		if complete {
			unblock()
		}
		select {
		case err := <-done:
			if complete {
				if err != nil || closed.Load() != 1 || trust.Ready(t.Context()) == nil {
					t.Fatalf("graceful shutdown error %v, closes %d", err, closed.Load())
				}
				return
			}
			if !errors.Is(err, web.ErrDrainTimeout) || pool.Stat().AcquiredConns() != 1 {
				t.Fatalf("expected drain timeout with active lease, got %v", err)
			}
		case <-time.After(time.Duration(cfg.ShutdownWaitMillis) * time.Millisecond):
			t.Fatal("shutdown blocked on an active request")
		}
		check(t, trust.Ready(t.Context()))
		check(t, pool.Ping(t.Context()))
	}
	t.Run("drainTimeout", func(t *testing.T) { drain(t, false) })
	t.Run("drainComplete", func(t *testing.T) { drain(t, true) })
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
			var released int
			err := bearerapi.Run(ctx, app.Options(), cfg, func(mux *http.ServeMux, pool *pgxpool.Pool, config app.Config, extra *proc.Scope) (bearerapi.Checks, error) {
				if err := extra.OnClose(func() { released++ }); err != nil {
					return bearerapi.Checks{}, err
				}
				return app.Mount(svc.NoDelivery)(mux, pool, config, extra)
			})
			if released != 1 {
				t.Fatalf("release count %d", released)
			}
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
			startup, cancel := context.WithTimeout(t.Context(), tc.budget)
			defer cancel()
			err := bearerapi.Run(startup, app.Options(), cfg, app.Mount(svc.NoDelivery))
			gate.Wait(t)
			phase, cause := bearerapi.Failure(err)
			if phase != "startup" || cause != tc.cause || (startup.Err() != nil) != (tc.cause == "startup_timeout") {
				t.Fatalf("got %s/%s with startup=%v, want %s", phase, cause, startup.Err(), tc.cause)
			}
			assertClosed(t)
		})
	}
	bin := buildBinary(t, dir, "api", "../cmd/api")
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
				err := bearerapi.Run(ctx, app.Options(), cfg, app.Mount(svc.NoDelivery))
				if !errors.Is(err, identity.ErrConfig) || errors.Is(err, web.ErrTrust) {
					t.Fatalf("bearerapi.Run(%s) = %v, want identity.ErrConfig", tc.name, err)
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
			err := bearerapi.Run(ctx, app.Options(), c, app.Mount(svc.NoDelivery))
			if !errors.Is(err, web.ErrTrust) || errors.Is(err, identity.ErrConfig) {
				t.Fatalf("bearerapi.Run(outage) = %v, want web.ErrTrust", err)
			}
			assertClosed(t)
			refuseStartup(t, bin, c, "trust_unavailable", nil)
			assertClosed(t)

			provider.Down(false)
			listenOn := freeAddress(t)
			liveCfg := c
			liveCfg.ListenOn = listenOn
			var finalPoolSnapshot atomic.Bool
			collector := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/metrics" {
					body, err := io.ReadAll(r.Body)
					if err == nil && bytes.Contains(body, []byte("db_pool_connections")) && hasSession() && connections.Load() == 0 {
						finalPoolSnapshot.Store(true)
					}
				}
				w.WriteHeader(http.StatusOK)
			}))
			collector.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
			collector.StartTLS()
			liveCfg.Telemetry = &telemetry.Config{
				Enabled: true, Endpoint: collector.Listener.Addr().String(), CAFile: c.Identity.CAFile,
				SampleRatio: 1, ExportIntervalMs: 60000,
			}
			cfgFile := writeJSONFile(t, t.TempDir(), "live.yaml", liveCfg)
			proc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 8 * time.Second}, bin, "-f", cfgFile)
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
				select {
				case <-proc.Done():
					return struct{}{}, backoff.Permanent(fmt.Errorf("API exited early: %w", proc.Wait()))
				default:
				}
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
				t.Fatalf("invitations API did not recover after provider came back: %v\n%s", err, proc.Output())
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
			if connections.Load() == 0 || !hasSession() {
				t.Fatal("expected live issuer and application connections before shutdown")
			}
			check(t, proc.Stop())
			collector.Close()
			if !finalPoolSnapshot.Load() {
				t.Fatal("missing final pool metrics between issuer disconnect and PostgreSQL close")
			}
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
		execRestore := func(sql string) {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			if _, err := db.Admin.Exec(cleanCtx, sql); err != nil {
				t.Errorf("restore test database: %v", err)
			}
		}
		execSQL("GRANT CREATE ON SCHEMA app TO invitations_app")
		defer execRestore("REVOKE CREATE ON SCHEMA app FROM invitations_app")
		refuse(c, "postgres_target")
		execSQL("REVOKE CREATE ON SCHEMA app FROM invitations_app")
		execSQL("REVOKE CONNECT ON DATABASE invitations FROM invitations_app")
		defer execRestore("GRANT CONNECT ON DATABASE invitations TO invitations_app")
		refuse(c, "postgres_unavailable")
		execSQL("GRANT CONNECT ON DATABASE invitations TO invitations_app")
		execSQL("ALTER TABLE app.invitations ALTER COLUMN email DROP NOT NULL")
		defer execRestore("ALTER TABLE app.invitations ALTER COLUMN email SET NOT NULL")
		refuse(c, "postgres_target")
		execSQL("ALTER TABLE app.invitations ALTER COLUMN email SET NOT NULL")
		tx, err := db.Admin.Begin(t.Context())
		check(t, err)
		defer func() {
			cleanCtx, cancel := cleanupCtx(t)
			defer cancel()
			check(t, postgres.Rollback(cleanCtx, tx))
		}()
		_, err = tx.Exec(t.Context(), "LOCK TABLE app.team_members IN ACCESS EXCLUSIVE MODE")
		check(t, err)
		refuse(c, "postgres_unavailable")
	})
}

func refuseStartup(t *testing.T, bin string, cfg app.Config, cause string, gate *pgtest.Gate) {
	t.Helper()
	dir := t.TempDir()
	cfgPath := writeJSONFile(t, dir, "service.yaml", cfg)
	proc := probe.StartProcess(t, probe.ProcessConfig{WaitDelay: 5 * time.Second}, bin, "-f", cfgPath)
	if gate != nil {
		gate.Wait(t)
		check(t, proc.Signal(syscall.SIGTERM))
	}
	waitCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := proc.WaitContext(waitCtx)
	logs := proc.Output()
	for _, private := range []string{probe.Marker, dir, cfg.Postgres.Address, cfg.Postgres.PasswordFile, cfg.TLS.KeyFile, cfg.Identity.CAFile, "127.0.0.1", "PRIVATE KEY"} {
		if strings.Contains(logs, private) {
			t.Fatal("private startup diagnostic")
		}
	}
	code, exited := proc.ExitCode()
	if err == nil || !exited || code != 1 || !strings.Contains(logs, "phase=startup outcome=failed cause="+cause+"\n") ||
		(cause != "postgres_config" && !strings.Contains(logs, "postgres_closed")) || strings.Contains(logs, "users_done") {
		t.Fatalf("expected bounded startup failure %s, got err=%v exited=%t code=%d: %s", cause, err, exited, code, logs)
	}
}
