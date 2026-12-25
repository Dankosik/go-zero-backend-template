//go:build integration

package booking_test

import (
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
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/booking/internal/app"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

func TestBookingTrustLifecycle(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner: "booking", Roles: []string{"app"},
		Dir: "../migrations", VerifyFile: "../verify.sql",
		Config: cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 2 {
		t.Fatalf("applied %d booking migrations, want 2", applied)
	}

	adminCtx, adminCancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer adminCancel()
	admin, err := pgx.Connect(adminCtx, cluster.AdminDSN("booking"))
	check(t, err)
	defer admin.Close(context.Background())

	dir := t.TempDir()
	check(t, mtls.Write(dir, "other"))
	otherDir := t.TempDir()
	check(t, mtls.Write(otherDir))
	occupied, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer occupied.Close()

	hasSession := func() bool {
		t.Helper()
		var active bool
		err := admin.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename = 'booking_app')`).Scan(&active)
		if err != nil {
			t.Errorf("inspect booking sessions: %T", err)
		}
		return active
	}
	if hasSession() {
		t.Fatal("expected isolated booking_app login")
	}

	c := app.Config{
		ListenOn: occupied.Addr().String(), TimeoutMillis: 2000, MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000,
		Postgres: cluster.Config("booking_app"),
		TLS:      web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
	}
	c.Identity.Profile = identity.Profile{ClientID: "booking-web", Audience: "booking-api"}
	c.Identity.CAFile = filepath.Join(dir, "ca.pem")

	cert, err := tls.LoadX509KeyPair(c.TLS.CertFile, c.TLS.KeyFile)
	check(t, err)
	provider := identitytest.New(t, c.Identity.ClientID, c.Identity.Audience, "booking.read booking.write")
	var connected atomic.Bool
	var connections atomic.Int32
	var jwksHits atomic.Int32
	issuerSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jwksHits.Add(1)
		connected.Store(hasSession())
		provider.ServeHTTP(w, r)
	}))
	issuerSrv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	issuerSrv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			connections.Add(1)
		case http.StateClosed:
			connections.Add(-1)
		default:
		}
	}
	issuerSrv.StartTLS()
	defer issuerSrv.Close()
	c.Identity.Issuer = issuerSrv.URL + "/realms/test"

	_, err = admin.Exec(adminCtx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1'], '{}'::text[] FROM person`, c.Identity.Issuer)
	check(t, err)

	assertClosed := func(t *testing.T) {
		t.Helper()
		for deadline := time.Now().Add(time.Second); hasSession() || connections.Load() != 0; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("booking_app session=%v or issuer conns=%d survived exit", hasSession(), connections.Load())
			}
		}
	}

	bin := filepath.Join(dir, "booking-api")
	check(t, exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../cmd/api").Run())

	runFailBin := func(t *testing.T, cfg app.Config, wantCause string) {
		t.Helper()
		cfgDir := t.TempDir()
		cfgPath := filepath.Join(cfgDir, "booking.yaml")
		raw, err := json.Marshal(cfg)
		check(t, err)
		check(t, os.WriteFile(cfgPath, raw, 0o600))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, bin, "-f", cfgPath).CombinedOutput()
		logs := string(out)
		for _, private := range []string{dir, cfgDir, cfg.Postgres.Address, cfg.Postgres.PasswordFile, cfg.TLS.KeyFile, cfg.Identity.CAFile, "127.0.0.1", "PRIVATE KEY"} {
			if strings.Contains(logs, private) {
				t.Fatalf("private startup diagnostic leaked %q in %s", private, logs)
			}
		}
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok || exit.ExitCode() != 1 || !strings.Contains(logs, "booking phase=startup outcome=failed cause="+wantCause+"\n") ||
			!strings.Contains(logs, "postgres_closed") || strings.Contains(logs, "users_done") {
			t.Fatalf("binary got err=%v out=%s, want exit 1 with cause=%s", err, logs, wantCause)
		}
		assertClosed(t)
	}

	t.Run("partialStartupClosesResources", func(t *testing.T) {
		for _, tc := range []struct {
			name, key string
			want      error
		}{
			{"missingKey", filepath.Join(dir, "missing.key"), web.ErrTrust},
			{"wrongKey", filepath.Join(dir, "other.key"), web.ErrTrust},
			{"bind", c.TLS.KeyFile, web.ErrListen},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := c
				cfg.TLS.KeyFile = tc.key
				connected.Store(false)
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				err := app.Run(ctx, cfg, nil)
				if !errors.Is(err, tc.want) || !connected.Load() {
					t.Fatalf("app.Run(%s) = %v connected=%v, want %v", tc.name, err, connected.Load(), tc.want)
				}
				assertClosed(t)
			})
		}
	})

	t.Run("invalidIdentityConfigRejectedDistinctFromOutage", func(t *testing.T) {
		badPEM := filepath.Join(dir, "bad.pem")
		check(t, os.WriteFile(badPEM, []byte("not pem"), 0o600))
		before := jwksHits.Load()
		for _, tc := range []struct {
			name, ca string
		}{
			{"missingCA", filepath.Join(dir, "missing.pem")},
			{"invalidPEM", badPEM},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := c
				cfg.Identity.CAFile = tc.ca
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				err := app.Run(ctx, cfg, nil)
				if !errors.Is(err, identity.ErrConfig) || errors.Is(err, web.ErrTrust) {
					t.Fatalf("app.Run(%s) = %v, want identity.ErrConfig", tc.name, err)
				}
				assertClosed(t)
				runFailBin(t, cfg, "identity_config")
			})
		}
		if jwksHits.Load() != before {
			t.Fatalf("invalid CA config contacted issuer %d times", jwksHits.Load()-before)
		}
	})

	t.Run("wrongCAAndProviderOutageReportTrustUnavailable", func(t *testing.T) {
		before := jwksHits.Load()
		wrongCA := c
		wrongCA.Identity.CAFile = filepath.Join(otherDir, "ca.pem")
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := app.Run(ctx, wrongCA, nil); !errors.Is(err, web.ErrTrust) || errors.Is(err, identity.ErrConfig) {
			t.Fatalf("wrong CA = %v, want web.ErrTrust", err)
		}
		assertClosed(t)
		runFailBin(t, wrongCA, "trust_unavailable")
		if jwksHits.Load() != before {
			t.Fatalf("untrusted issuer received %d HTTP requests", jwksHits.Load()-before)
		}

		provider.Down(true)
		defer provider.Down(false)
		outageCtx, outageCancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer outageCancel()
		if err := app.Run(outageCtx, c, nil); !errors.Is(err, web.ErrTrust) || errors.Is(err, identity.ErrConfig) {
			t.Fatalf("provider outage = %v, want web.ErrTrust", err)
		}
		assertClosed(t)
		runFailBin(t, c, "trust_unavailable")
	})

	t.Run("recoversAndServesWithValidConfig", func(t *testing.T) {
		provider.Down(false)
		freeLn, err := net.Listen("tcp4", "127.0.0.1:0")
		check(t, err)
		listenOn := freeLn.Addr().String()
		check(t, freeLn.Close())

		liveCfg := c
		liveCfg.ListenOn = listenOn
		cfgPath := filepath.Join(t.TempDir(), "booking_live.yaml")
		raw, err := json.Marshal(liveCfg)
		check(t, err)
		check(t, os.WriteFile(cfgPath, raw, 0o600))

		logs := &probe.SyncBuffer{}
		cmdCtx, cmdCancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cmdCancel()
		cmd := exec.CommandContext(cmdCtx, bin, "-f", cfgPath)
		cmd.Stdout, cmd.Stderr = logs, logs
		check(t, cmd.Start())
		defer func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Signal(syscall.SIGTERM)
				_ = cmd.Wait()
			}
		}()

		roots, err := tlsroots.LoadFile(filepath.Join(dir, "ca.pem"))
		check(t, err)
		client := &http.Client{
			Timeout: 2 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
			},
		}
		defer client.CloseIdleConnections()

		baseURL := "https://" + listenOn
		readyCtx, stopReady := context.WithTimeout(t.Context(), 5*time.Second)
		defer stopReady()
		pending := errors.New("not ready")
		if _, err := backoff.Retry(readyCtx, func() (struct{}, error) {
			req, err := http.NewRequestWithContext(readyCtx, http.MethodGet, baseURL+"/readyz", http.NoBody)
			if err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				return struct{}{}, err
			}
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return struct{}{}, nil
			}
			return struct{}{}, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatalf("booking API did not become ready: %s", logs.String())
		}

		unauth, err := client.Get(baseURL + "/v1/reservations/count")
		check(t, err)
		_ = unauth.Body.Close()
		if unauth.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET = %d, want 401", unauth.StatusCode)
		}

		tok := provider.SignAccess(t, map[string]any{"iss": c.Identity.Issuer, "sub": "employee", "scope": "booking.read"})
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/reservations/count", http.NoBody)
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := client.Do(req)
		check(t, err)
		var out struct {
			Count int `json:"count"`
		}
		check(t, json.UnmarshalRead(resp.Body, &out))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || out.Count != 0 {
			t.Fatalf("authorized GET = (%d, %+v), want (200, count=0)", resp.StatusCode, out)
		}

		check(t, cmd.Process.Signal(syscall.SIGTERM))
		check(t, cmd.Wait())
		assertClosed(t)
		text := logs.String()
		prev := -1
		for _, phase := range []string{
			"booking phase=stopping",
			"booking phase=users_done acquired=0",
			"booking phase=postgres_closed",
			"booking phase=trust_closed",
			"booking phase=logger_closing",
		} {
			idx := strings.Index(text, phase)
			if idx < 0 || idx <= prev {
				t.Fatalf("missing or out-of-order phase %q in:\n%s", phase, text)
			}
			prev = idx
		}
	})
}
