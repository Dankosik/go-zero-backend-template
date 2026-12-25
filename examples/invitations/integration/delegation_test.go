//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	invitationsrpc "example.com/backend/examples/invitations/rpc"
	"example.com/backend/examples/invitations/rpc/gen/invitationsv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
)

const portalExchangeSecret = "portal-secret-canary"

type childProc struct {
	cmd  *exec.Cmd
	logs bytes.Buffer
}

func (p *childProc) stop(t *testing.T) string {
	t.Helper()
	if p.cmd == nil || p.cmd.Process == nil {
		return p.logs.String()
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	return p.wait(t)
}

func (p *childProc) wait(t *testing.T) string {
	t.Helper()
	guard := time.AfterFunc(6*time.Second, func() { _ = p.cmd.Process.Kill() })
	defer guard.Stop()
	err := p.cmd.Wait()
	p.cmd = nil
	if err != nil {
		t.Fatalf("child process exited with error: %v\n%s", err, p.logs.String())
	}
	return p.logs.String()
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func loadTrustFromFile(t *testing.T, issuerURL, caFile string) *identity.Trust {
	t.Helper()
	roots, err := tlsroots.LoadFile(caFile)
	check(t, err)
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots,
		RefreshInterval: 100 * time.Millisecond, MaxAge: 500 * time.Millisecond,
		Timeout: time.Second, MaxBytes: 64 << 10,
	})
	check(t, err)
	return trust
}

func serveInvitationsRPCChild(t *testing.T) {
	t.Helper()
	dir := os.Getenv("TEST_DELEG_DIR")
	dbJSON, err := os.ReadFile(os.Getenv("TEST_DELEG_DB"))
	check(t, err)
	var dbCfg postgres.Config
	check(t, json.Unmarshal(dbJSON, &dbCfg))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := postgres.NewPool(ctx, "invitations", dbCfg)
	check(t, err)
	defer pool.Close()

	trust := loadTrustFromFile(t, os.Getenv("TEST_DELEG_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()

	inv := svc.Invitations{DB: pool}
	if armURL := os.Getenv("TEST_DELEG_ARM_URL"); armURL != "" {
		inv.AfterCreate = func(ctx context.Context, _ pgx.Tx, _ string) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, armURL, http.NoBody)
			if err != nil {
				return err
			}
			resp, err := (&http.Client{Timeout: time.Second}).Do(req)
			if err != nil {
				return err
			}
			_ = resp.Body.Close()
			return nil
		}
	}

	maxConcurrent := 8
	if raw := os.Getenv("TEST_DELEG_MAX_CONCURRENT"); raw != "" {
		n, err := strconv.Atoi(raw)
		check(t, err)
		maxConcurrent = n
	}

	server, err := invitationsrpc.NewServer(ctx, invitationsrpc.ServerConfig{
		Server: local.Server{
			ListenOn: os.Getenv("TEST_DELEG_LISTEN"), TimeoutMillis: 2500,
			MaxBytes: 4096, MaxConcurrent: maxConcurrent, ShutdownWaitMillis: 5000,
		},
		TLS: peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		TeamID:   os.Getenv("TEST_DELEG_TEAM"),
		Audience: "invitations-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "portal-api",
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName:                               delegation.ServiceOnly,
					invitationsv1.InvitationsService_CreateInvitation_FullMethodName: delegation.RequiresUser,
					invitationsv1.InvitationsService_GetInvitation_FullMethodName:    delegation.RequiresUser,
				},
			},
			"other.test": {
				ClientID: "other-api",
				Methods: map[string]delegation.Grant{
					invitationsv1.InvitationsService_CreateInvitation_FullMethodName: delegation.RequiresUser,
					invitationsv1.InvitationsService_GetInvitation_FullMethodName:    delegation.RequiresUser,
				},
			},
			"probe.test": {
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName: delegation.ServiceOnly,
				},
			},
		},
	}, trust, inv)
	check(t, err)
	defer server.Stop()
	check(t, server.Serve(t.Context()))
}

func servePortalChild(t *testing.T) {
	t.Helper()
	dir := os.Getenv("TEST_DELEG_DIR")
	trust := loadTrustFromFile(t, os.Getenv("TEST_DELEG_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()

	srvCfg := local.Server{
		ListenOn: os.Getenv("TEST_DELEG_LISTEN"), TimeoutMillis: 3000,
		MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 6000,
	}
	conn, err := rpcclient.ConnectTLS("invitations",
		rpcclient.Caller{ListenOn: srvCfg.ListenOn, TimeoutMillis: srvCfg.TimeoutMillis, MaxBytes: srvCfg.MaxBytes},
		rpcclient.Target{Target: os.Getenv("TEST_DELEG_TARGET"), TimeoutMillis: 2000},
		peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "portal.test.pem"),
			KeyFile:  filepath.Join(dir, "portal.test.key"),
		}, "server.test")
	check(t, err)
	defer conn.Close()

	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "portal-api", ClientSecret: portalExchangeSecret, Timeout: 800 * time.Millisecond, MaxBytes: 64 << 10,
		Targets: map[string]delegation.Target{"invitations": {Audience: "invitations-rpc"}},
	})
	check(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server, err := invitationsrpc.MountPortal(ctx, invitationsrpc.PortalConfig{
		Server:     srvCfg,
		TLS:        web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
		Profile:    identity.Profile{ClientID: "frontend-web", Audience: "portal-api"},
		TargetName: "invitations",
		Ready:      func(ctx context.Context) bool { return rpcclient.Ready(ctx, conn) },
	}, trust, ex, invitationsv1.NewInvitationsServiceClient(conn))
	check(t, err)
	defer server.Routes.Stop()
	check(t, server.Serve(t.Context()))
}

func TestInvitationsDelegation(t *testing.T) {
	switch os.Getenv("TEST_DELEG_ROLE") {
	case "invitations":
		serveInvitationsRPCChild(t)
		return
	case "portal":
		servePortalChild(t)
		return
	}

	site := newSite(t)
	site.issuer = identitytest.New(t, "frontend-web", "portal-api", "invitations.get invitations.create")
	site.issuer.EnableTokenExchange("portal-api", portalExchangeSecret, 90*time.Second, "invitations-rpc")
	site.exec(t, "DELETE FROM app.invitation_accounts")
	site.exec(t, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", site.issuer.Issuer, site.account)

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "probe.test", "other.test", "stranger.test"))
	check(t, os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: site.issuer.Certificate().Raw}), 0o600))

	writeDB := func(name string, cfg postgres.Config) string {
		path := filepath.Join(dir, name)
		data, err := json.Marshal(cfg)
		check(t, err)
		check(t, os.WriteFile(path, data, 0o600))
		return path
	}

	gate := site.Cluster.Gate(t, "invitations_app")
	defer gate.Drop()
	var holdGate atomic.Bool
	armSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if holdGate.Load() {
			gate.Hold()
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer armSrv.Close()

	db1 := writeDB("db1.json", gate.Config)
	db2 := writeDB("db2.json", site.Cluster.Config("invitations_app"))

	startChild := func(t *testing.T, env ...string) *childProc {
		p := &childProc{cmd: exec.Command(os.Args[0], "-test.run=^TestInvitationsDelegation$")}
		p.cmd.Env = append(os.Environ(), env...)
		p.cmd.Stdout, p.cmd.Stderr = &p.logs, &p.logs
		check(t, p.cmd.Start())
		t.Cleanup(func() {
			if p.cmd != nil {
				p.stop(t)
			}
		})
		return p
	}

	rpc1Addr := freeAddress(t)
	inv1 := startChild(t,
		"TEST_DELEG_ROLE=invitations",
		"TEST_DELEG_LISTEN="+rpc1Addr,
		"TEST_DELEG_DIR="+dir,
		"TEST_DELEG_DB="+db1,
		"TEST_DELEG_ISSUER="+site.issuer.Issuer,
		"TEST_DELEG_TEAM="+site.team,
		"TEST_DELEG_ARM_URL="+armSrv.URL,
	)

	portal1Addr := freeAddress(t)
	portal1 := startChild(t,
		"TEST_DELEG_ROLE=portal",
		"TEST_DELEG_LISTEN="+portal1Addr,
		"TEST_DELEG_TARGET="+rpc1Addr,
		"TEST_DELEG_DIR="+dir,
		"TEST_DELEG_ISSUER="+site.issuer.Issuer,
	)

	roots, err := tlsroots.LoadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	httpsClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	defer httpsClient.CloseIdleConnections()

	waitPortal := func(t *testing.T, addr string, want int) {
		t.Helper()
		waitCtx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		pending := errors.New("unexpected readiness status")
		if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
			req, err := http.NewRequestWithContext(waitCtx, http.MethodGet, "https://"+addr+"/readyz", http.NoBody)
			if err != nil {
				return struct{}{}, backoff.Permanent(err)
			}
			resp, err := httpsClient.Do(req)
			if err != nil {
				return struct{}{}, err
			}
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return struct{}{}, nil
			}
			return struct{}{}, pending
		}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
			t.Fatalf("portal %s did not report readiness status %d: %v", addr, want, err)
		}
	}
	waitPortal(t, portal1Addr, http.StatusOK)

	dialRPC := func(addr, role string) *grpc.ClientConn {
		t.Helper()
		c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		files := peer.TLS{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, role+".pem"), KeyFile: filepath.Join(dir, role+".key")}
		conn, err := rpcclient.ConnectTLS("invitations", c, rpcclient.Target{Target: addr, TimeoutMillis: 2000}, files, "server.test")
		check(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}

	portalPost := func(addr, token, opKey, body string) (int, http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+addr+"/v1/invitations", strings.NewReader(body))
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", opKey)
		resp, err := httpsClient.Do(req)
		check(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		return resp.StatusCode, resp.Header, raw
	}

	portalGet := func(addr, token, path string) (int, http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+addr+path, http.NoBody)
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := httpsClient.Do(req)
		check(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		return resp.StatusCode, resp.Header, raw
	}

	checkProblem := func(t *testing.T, status int, h http.Header, body []byte, wantStatus int, wantCode string, hidden ...string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if status != wantStatus || json.Unmarshal(body, &p) != nil || p.Status != wantStatus || p.Code != wantCode ||
			h.Get("Cache-Control") != "no-store" || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" {
			t.Fatalf("got HTTP %d %s (loc=%q), want %d %s", status, string(body), h.Get("Location"), wantStatus, wantCode)
		}
		for _, secret := range hidden {
			if secret != "" && (strings.Contains(string(body), secret) || strings.Contains(h.Get("Location"), secret)) {
				t.Fatalf("response exposed %q", secret)
			}
		}
	}

	userToken := site.issuer.Access(t, "admin", "sess-1", "portal-api")

	t.Run("S02_ServiceOnlyAndRefusals", func(t *testing.T) {
		probeConn := dialRPC(rpc1Addr, "probe.test")
		if resp, err := health.NewHealthClient(probeConn).Check(t.Context(), &health.HealthCheckRequest{}); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
			t.Fatalf("S02 ServiceOnly health failed: %v, %v", resp, err)
		}
		validExchanged := site.issuer.SignAccess(t, map[string]any{
			"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
			"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get invitations.create",
		})
		delegCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+validExchanged))
		if _, err := health.NewHealthClient(dialRPC(rpc1Addr, "portal.test")).Check(delegCtx, &health.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("ServiceOnly health accepted delegated token: %v", err)
		}
		rpcReq := &invitationsv1.CreateInvitationRequest{IdempotencyKey: new(uuid.New().String()), Email: new(email)}
		if _, err := invitationsv1.NewInvitationsServiceClient(dialRPC(rpc1Addr, "portal.test")).CreateInvitation(t.Context(), rpcReq); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("RequiresUser without token returned %v, want PermissionDenied", err)
		}
		if _, err := invitationsv1.NewInvitationsServiceClient(probeConn).CreateInvitation(delegCtx, rpcReq); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("probe without grant returned %v, want PermissionDenied", err)
		}
		site.count(t, 0)
	})

	t.Run("S03b_WrongAudiencePeerMismatchAndForgedClaims", func(t *testing.T) {
		portalClient := invitationsv1.NewInvitationsServiceClient(dialRPC(rpc1Addr, "portal.test"))
		rpcReq := &invitationsv1.CreateInvitationRequest{IdempotencyKey: new(uuid.New().String()), Email: new(email)}
		portalExchanged := site.issuer.SignAccess(t, map[string]any{
			"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
			"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get invitations.create",
		})
		for name, md := range map[string]metadata.MD{
			"raw_user_token": metadata.Pairs("authorization", "Bearer "+userToken),
			"wrong_aud": metadata.Pairs("authorization", "Bearer "+site.issuer.SignAccess(t, map[string]any{
				"sub": "admin", "sid": "sess-1", "aud": "other-rpc", "client_id": "portal-api", "azp": "portal-api",
			})),
			"missing_sid": metadata.Pairs("authorization", "Bearer "+site.issuer.SignAccess(t, map[string]any{
				"sub": "admin", "sid": nil, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
			})),
			"forged_headers": metadata.Pairs("authorization", "Bearer "+portalExchanged, "x-user-id", site.account, "x-delegator", "portal.test"),
			"idempotency_md": metadata.Pairs("authorization", "Bearer "+portalExchanged, "idempotency-key", uuid.New().String()),
		} {
			if _, err := portalClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), md), rpcReq); status.Code(err) != codes.Unauthenticated {
				t.Fatalf("%s returned %v, want Unauthenticated", name, err)
			}
		}
		readOnlyDeleg := site.issuer.SignAccess(t, map[string]any{
			"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
			"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get",
		})
		if _, err := portalClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+readOnlyDeleg)), rpcReq); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("read-only delegated token on owner RPC returned %v, want PermissionDenied", err)
		}
		otherClient := invitationsv1.NewInvitationsServiceClient(dialRPC(rpc1Addr, "other.test"))
		if _, err := otherClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+portalExchanged)), rpcReq); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("mismatched peer replaying portal token returned %v, want Unauthenticated", err)
		}
		strangerClient := invitationsv1.NewInvitationsServiceClient(dialRPC(rpc1Addr, "stranger.test"))
		if _, err := strangerClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+portalExchanged)), rpcReq); status.Code(err) != codes.Unavailable {
			t.Fatalf("unlisted mTLS peer returned %v, want Unavailable", err)
		}
		site.count(t, 0)
	})

	var firstID string
	k1 := `"` + uuid.New().String() + `"`
	readOnlyToken := site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "sid": "sess-ro", "aud": "portal-api", "scope": "invitations.get",
	})
	t.Run("S03a_AllowedDelegatedCreateAndReadLocation", func(t *testing.T) {
		st, h, body := portalPost(portal1Addr, userToken, k1, payload)
		if st != http.StatusCreated || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("S03a HTTP %d: %s", st, string(body))
		}
		var created types.Created
		check(t, json.Unmarshal(body, &created))
		location := h.Get("Location")
		if created.ID == "" || location != collection+"/"+created.ID {
			t.Fatalf("unexpected created response: %+v loc=%q", created, location)
		}
		firstID = created.ID
		site.count(t, 1)

		for _, tok := range []string{userToken, readOnlyToken} {
			st, h, body = portalGet(portal1Addr, tok, location)
			var got types.Invitation
			if st != http.StatusOK || h.Get("Cache-Control") != "no-store" ||
				json.Unmarshal(body, &got) != nil || got.ID != firstID || got.Email != email {
				t.Fatalf("GET Location HTTP %d %s", st, string(body))
			}
		}

		site.exec(t, "UPDATE app.team_members SET can_invite=false")
		st, h, body = portalPost(portal1Addr, userToken, `"`+uuid.New().String()+`"`, payload)
		checkProblem(t, st, h, body, http.StatusForbidden, "forbidden", firstID, email)
		st, h, body = portalGet(portal1Addr, userToken, location)
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("GET after revoking can_invite only returned HTTP %d: %s", st, string(body))
		}
		site.exec(t, "UPDATE app.team_members SET can_invite=true")

		site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", firstID)
		st, h, body = portalGet(portal1Addr, userToken, location)
		checkProblem(t, st, h, body, http.StatusNotFound, "not_found", firstID, email)
		site.exec(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", firstID)

		site.exec(t, "UPDATE app.team_members SET active=false")
		st, h, body = portalGet(portal1Addr, userToken, location)
		checkProblem(t, st, h, body, http.StatusForbidden, "forbidden", firstID, email)
		portalDeleg := site.issuer.SignAccess(t, map[string]any{
			"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
			"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get invitations.create",
		})
		directClient := invitationsv1.NewInvitationsServiceClient(dialRPC(rpc1Addr, "portal.test"))
		delegCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+portalDeleg))
		if _, err := directClient.CreateInvitation(delegCtx, &invitationsv1.CreateInvitationRequest{IdempotencyKey: new("bad"), Email: new("bad")}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("owner CreateInvitation for inactive member with bad input returned %v, want PermissionDenied", err)
		}
		if _, err := directClient.GetInvitation(delegCtx, &invitationsv1.GetInvitationRequest{Id: new("bad")}); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("owner GetInvitation for inactive member with bad ID returned %v, want PermissionDenied", err)
		}
		beforeExchanges := site.issuer.TokenExchanges()
		st, h, body = portalPost(portal1Addr, userToken, "bad", "{")
		checkProblem(t, st, h, body, http.StatusBadRequest, "invalid_request", firstID, email)
		st, h, body = portalGet(portal1Addr, userToken, collection+"/invalid-id")
		checkProblem(t, st, h, body, http.StatusBadRequest, "invalid_request", firstID, email)
		if site.issuer.TokenExchanges() != beforeExchanges {
			t.Fatal("portal syntax checks unexpectedly contacted token exchange")
		}
		site.exec(t, "UPDATE app.team_members SET active=true")
		st, h, body = portalGet(portal1Addr, userToken, location)
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("GET after restore returned HTTP %d: %s", st, string(body))
		}
	})

	t.Run("S03e_WriteBudgetAndPreCommitTimeout", func(t *testing.T) {
		for _, timeout := range []int64{500, svc.WriteReserve.Milliseconds()} {
			if _, err := invitationsrpc.NewServer(t.Context(), invitationsrpc.ServerConfig{
				Server: local.Server{
					ListenOn: freeAddress(t), TimeoutMillis: timeout,
					MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000,
				},
				TLS: peer.TLS{
					CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key"),
				},
				TeamID: site.team, Audience: "invitations-rpc",
				Peers: map[string]delegation.PeerPolicy{
					"probe.test": {Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly}},
				},
			}, nil, svc.Invitations{DB: site.Admin}); err == nil {
				t.Fatalf("NewServer accepted TimeoutMillis=%d <= WriteReserve=%d", timeout, svc.WriteReserve.Milliseconds())
			}
		}

		site.exec(t, `CREATE FUNCTION app.fail_57014() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'canceling statement due to statement timeout' USING ERRCODE = '57014';
		END $$;
		CREATE TRIGGER trg_fail_57014 BEFORE INSERT ON app.invitations
		FOR EACH ROW EXECUTE FUNCTION app.fail_57014()`)
		k57014 := `"` + uuid.New().String() + `"`
		st, h, body := portalPost(portal1Addr, userToken, k57014, payload)
		checkProblem(t, st, h, body, http.StatusGatewayTimeout, "timeout", firstID, email)
		site.count(t, 1)

		site.exec(t, `DROP TRIGGER trg_fail_57014 ON app.invitations; DROP FUNCTION app.fail_57014()`)
		st, h, body = portalPost(portal1Addr, userToken, k57014, payload)
		var created types.Created
		if st != http.StatusCreated || json.Unmarshal(body, &created) != nil || created.ID == "" || h.Get("Location") != collection+"/"+created.ID {
			t.Fatalf("retry after 57014 HTTP %d %s", st, string(body))
		}
		site.count(t, 2)
		st, h, body = portalGet(portal1Addr, userToken, h.Get("Location"))
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("GET after 57014 recovery HTTP %d: %s", st, string(body))
		}
	})

	k2 := `"` + uuid.New().String() + `"`
	var committedID string
	t.Run("S03d_LostCommitReplyAndReplicaReplayAfterRevocation", func(t *testing.T) {
		holdGate.Store(true)
		done := make(chan struct{})
		var st int
		var h http.Header
		var body []byte
		go func() {
			defer close(done)
			st, h, body = portalPost(portal1Addr, userToken, k2, payload)
		}()
		gate.Wait(t)
		site.count(t, 3)
		gate.Drop()
		<-done
		check(t, site.Admin.QueryRow(t.Context(), `SELECT response->>'id' FROM app.request_receipt
			WHERE tenant_id=$1 AND principal_id=$2 AND idempotency_key=$3`,
			site.team, site.account, strings.Trim(k2, `"`)).Scan(&committedID))
		checkProblem(t, st, h, body, http.StatusInternalServerError, "outcome_unknown", committedID, email)

		inv1Logs := inv1.stop(t)
		portal1Logs := portal1.stop(t)
		ref := idempotency.Scope{
			TenantID: site.team, PrincipalID: site.account, Operation: string(svc.CreateInvitation), Key: strings.Trim(k2, `"`),
		}.Ref()
		requireRPCOutcome(t, inv1Logs, ref, "unknown")
		for _, private := range []string{portalExchangeSecret, userToken, site.account, site.team, committedID, email, strings.Trim(k2, `"`)} {
			if strings.Contains(inv1Logs, private) || strings.Contains(portal1Logs, private) {
				t.Fatalf("logs exposed private marker %q", private)
			}
		}

		rpc2Addr := freeAddress(t)
		inv2 := startChild(t,
			"TEST_DELEG_ROLE=invitations",
			"TEST_DELEG_LISTEN="+rpc2Addr,
			"TEST_DELEG_DIR="+dir,
			"TEST_DELEG_DB="+db2,
			"TEST_DELEG_ISSUER="+site.issuer.Issuer,
			"TEST_DELEG_TEAM="+site.team,
		)
		portal2Addr := freeAddress(t)
		portal2 := startChild(t,
			"TEST_DELEG_ROLE=portal",
			"TEST_DELEG_LISTEN="+portal2Addr,
			"TEST_DELEG_TARGET="+rpc2Addr,
			"TEST_DELEG_DIR="+dir,
			"TEST_DELEG_ISSUER="+site.issuer.Issuer,
		)
		waitPortal(t, portal2Addr, http.StatusOK)

		site.exec(t, "UPDATE app.team_members SET active=false")
		for _, reqBody := range []string{payload, changed} {
			st, h, body := portalPost(portal2Addr, userToken, k2, reqBody)
			checkProblem(t, st, h, body, http.StatusForbidden, "forbidden", committedID, email)
		}
		site.exec(t, "UPDATE app.team_members SET active=true")
		site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", committedID)
		for _, reqBody := range []string{payload, changed} {
			st, h, body := portalPost(portal2Addr, userToken, k2, reqBody)
			checkProblem(t, st, h, body, http.StatusForbidden, "forbidden", committedID, email)
		}

		site.issuer.RevokeSession("sess-1")
		st, h, body = portalPost(portal2Addr, userToken, k2, payload)
		checkProblem(t, st, h, body, http.StatusUnauthorized, "unauthorized", committedID, email)
		if h.Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("missing Bearer challenge on revoked session: %q", h.Get("WWW-Authenticate"))
		}

		site.exec(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", committedID)
		renewedToken := site.issuer.Access(t, "admin", "sess-2", "portal-api")
		for _, opKey := range []string{`"` + uuid.New().String() + `"`, k2} {
			st, h, body = portalPost(portal2Addr, renewedToken, opKey, `{"email":"alex@outside.test"}`)
			checkProblem(t, st, h, body, http.StatusForbidden, "forbidden", committedID, email)
		}
		st, h, body = portalPost(portal2Addr, renewedToken, k2, payload)
		var recovered types.Created
		if st != http.StatusCreated || json.Unmarshal(body, &recovered) != nil || recovered.ID != committedID || h.Get("Location") != collection+"/"+committedID {
			t.Fatalf("replica recovery returned HTTP %d %s (loc=%q), want %s", st, string(body), h.Get("Location"), committedID)
		}
		st, h, body = portalGet(portal2Addr, renewedToken, h.Get("Location"))
		var gotRecovered types.Invitation
		if st != http.StatusOK || json.Unmarshal(body, &gotRecovered) != nil || gotRecovered.ID != committedID || gotRecovered.Email != email {
			t.Fatalf("replica GET Location HTTP %d %s", st, string(body))
		}
		st, h, body = portalPost(portal2Addr, renewedToken, k2, changed)
		checkProblem(t, st, h, body, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", committedID, email)
		site.count(t, 3)

		site.exec(t, "REVOKE SELECT (active) ON app.team_members FROM invitations_app")
		st, h, body = portalPost(portal2Addr, renewedToken, k2, payload)
		checkProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", committedID, email)
		if rpcclient.Ready(t.Context(), dialRPC(rpc2Addr, "probe.test")) {
			t.Fatal("invitations RPC reported ready without team_members SELECT")
		}
		site.exec(t, "GRANT SELECT (active) ON app.team_members TO invitations_app")
		if !rpcclient.Ready(t.Context(), dialRPC(rpc2Addr, "probe.test")) {
			t.Fatal("invitations RPC did not recover readiness")
		}

		site.issuer.Down(true)
		st, h, body = portalPost(portal2Addr, renewedToken, k2, payload)
		checkProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", committedID, email)
		site.issuer.Down(false)

		inv2Logs := inv2.stop(t)
		portal2Logs := portal2.stop(t)
		requireRPCOutcome(t, inv2Logs, ref, "replayed")
		requireRPCOutcome(t, inv2Logs, ref, "mismatch")
		for _, private := range []string{portalExchangeSecret, renewedToken, site.account, site.team, committedID, email, "second@example.test", strings.Trim(k2, `"`)} {
			if strings.Contains(inv2Logs, private) || strings.Contains(portal2Logs, private) {
				t.Fatalf("replica logs exposed private marker %q", private)
			}
		}
		if !strings.Contains(inv2Logs, `"caller_kind":"delegated"`) || !strings.Contains(inv2Logs, `"access_reason":"replay_denied"`) || !strings.Contains(inv2Logs, `"access_reason":"action_denied"`) || !strings.Contains(inv2Logs, `"access_reason":"resource_denied"`) {
			t.Fatalf("missing expected access reasons in inv2 logs:\n%s", inv2Logs)
		}
	})

	startSingleSlotPair := func(t *testing.T) (string, *childProc, *childProc) {
		t.Helper()
		rpcBusyAddr := freeAddress(t)
		invBusy := startChild(t,
			"TEST_DELEG_ROLE=invitations",
			"TEST_DELEG_LISTEN="+rpcBusyAddr,
			"TEST_DELEG_DIR="+dir,
			"TEST_DELEG_DB="+db2,
			"TEST_DELEG_ISSUER="+site.issuer.Issuer,
			"TEST_DELEG_TEAM="+site.team,
			"TEST_DELEG_MAX_CONCURRENT=1",
		)
		portalBusyAddr := freeAddress(t)
		portalBusy := startChild(t,
			"TEST_DELEG_ROLE=portal",
			"TEST_DELEG_LISTEN="+portalBusyAddr,
			"TEST_DELEG_TARGET="+rpcBusyAddr,
			"TEST_DELEG_DIR="+dir,
			"TEST_DELEG_ISSUER="+site.issuer.Issuer,
		)
		waitPortal(t, portalBusyAddr, http.StatusOK)
		return portalBusyAddr, invBusy, portalBusy
	}

	t.Run("S03f_OverloadConfirmedUncommitted", func(t *testing.T) {
		portalBusyAddr, invBusy, portalBusy := startSingleSlotPair(t)
		busyToken := site.issuer.Access(t, "admin", "sess-3", "portal-api")
		tx, err := site.Admin.Begin(t.Context())
		check(t, err)
		defer func() { _ = postgres.Rollback(t.Context(), tx) }()
		_, err = tx.Exec(t.Context(), "SELECT FROM app.team_members WHERE team_id=$1 AND account_id=$2 FOR UPDATE", site.team, site.account)
		check(t, err)

		firstDone := make(chan struct{})
		var firstSt int
		var firstH http.Header
		var firstBody []byte
		go func() {
			defer close(firstDone)
			firstSt, firstH, firstBody = portalPost(portalBusyAddr, busyToken, `"`+uuid.New().String()+`"`, payload)
		}()
		for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			var waiting bool
			check(t, tx.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM pg_locks
				WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&waiting))
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("first request did not reach the membership lock")
			}
		}

		st, h, body := portalPost(portalBusyAddr, busyToken, `"`+uuid.New().String()+`"`, payload)
		checkProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", email)

		check(t, tx.Commit(t.Context()))
		<-firstDone
		if firstSt != http.StatusCreated || firstH.Get("Location") == "" {
			t.Fatalf("held first request HTTP %d %s", firstSt, string(firstBody))
		}
		site.count(t, 4)
		invBusy.stop(t)
		portalBusy.stop(t)
	})

	t.Run("S03g_DrainRefusesWriteAndReplicaAcceptsSameKey", func(t *testing.T) {
		addr, draining, portal := startSingleSlotPair(t)
		token := site.issuer.Access(t, "admin", "sess-drain", "portal-api")
		id := uuid.New().String()
		opKey := `"` + id + `"`
		const request = `{"email":"drain@example.test"}`
		assertStored := func(want int) {
			t.Helper()
			var invites, receipts int
			check(t, site.Admin.QueryRow(t.Context(), `SELECT
				(SELECT count(*) FROM app.invitations WHERE email='drain@example.test'),
				(SELECT count(*) FROM app.request_receipt WHERE idempotency_key=$1)`, id).Scan(&invites, &receipts))
			if invites != want || receipts != want {
				t.Fatalf("invitations=%d receipts=%d, want %d each", invites, receipts, want)
			}
		}

		check(t, draining.cmd.Process.Signal(syscall.SIGTERM))
		waitPortal(t, addr, http.StatusServiceUnavailable)
		st, h, body := portalPost(addr, token, opKey, request)
		checkProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", id)
		draining.wait(t)
		portal.stop(t)
		assertStored(0)

		otherAddr, replica, otherPortal := startSingleSlotPair(t)
		st, h, body = portalPost(otherAddr, token, opKey, request)
		if st != http.StatusCreated || h.Get("Location") == "" {
			t.Fatalf("replica create after drain HTTP %d %s", st, body)
		}
		replayed, replayHeader, replayBody := portalPost(otherAddr, token, opKey, request)
		if replayed != st || replayHeader.Get("Location") != h.Get("Location") || !bytes.Equal(replayBody, body) {
			t.Fatalf("replica replay after drain HTTP %d %s", replayed, replayBody)
		}
		assertStored(1)
		otherPortal.stop(t)
		replica.stop(t)
	})
}

func requireRPCOutcome(t *testing.T, logs, ref, outcome string) {
	t.Helper()
	for line := range strings.Lines(logs) {
		var event struct {
			Content string `json:"content"`
			Ref     string `json:"op_ref"`
			Outcome string `json:"op_outcome"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Content == "rpc" && ref != "" && event.Ref == ref && event.Outcome == outcome {
			return
		}
	}
	t.Fatalf("missing RPC outcome %q for the original operation", outcome)
}
