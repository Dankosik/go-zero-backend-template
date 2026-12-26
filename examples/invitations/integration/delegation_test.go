//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/internal/svc"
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
	"example.com/backend/tests/fixtures/pgtest"
	"example.com/backend/tests/fixtures/probe"
)

const portalExchangeSecret = "portal-secret-canary"

type portalPostResult struct {
	status int
	header http.Header
	body   []byte
	err    error
}

type delegationSuite struct {
	site        *invitationSite
	dir         string
	dbPlainPath string
	rpc1Addr    string
	portal1Addr string
	httpsClient *http.Client
	userToken   string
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
	slog.SetDefault(local.NewLogger(os.Stdout))
	dir := os.Getenv("TEST_DELEG_DIR")
	dbJSON, err := os.ReadFile(os.Getenv("TEST_DELEG_DB"))
	check(t, err)
	var dbCfg postgres.Config
	check(t, json.Unmarshal(dbJSON, &dbCfg))
	pool := openPool(t, "invitations", dbCfg)

	trust := loadTrustFromFile(t, os.Getenv("TEST_DELEG_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()

	var beforeCommit svc.EnqueueTx
	if armURL := os.Getenv("TEST_DELEG_ARM_URL"); armURL != "" {
		armClient := &http.Client{Timeout: time.Second}
		defer armClient.CloseIdleConnections()
		beforeCommit = func(ctx context.Context, _ pgx.Tx, _ string) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, armURL, http.NoBody)
			if err != nil {
				return err
			}
			resp, err := armClient.Do(req)
			if err != nil {
				return err
			}
			_ = resp.Body.Close()
			return nil
		}
	}

	opened := openInvitations(t, pool, true, beforeCommit)
	maxConcurrent := 8
	if raw := os.Getenv("TEST_DELEG_MAX_CONCURRENT"); raw != "" {
		n, err := strconv.Atoi(raw)
		check(t, err)
		maxConcurrent = n
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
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
	}, trust, opened)
	check(t, err)
	defer server.Stop()
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	check(t, server.Serve(runCtx))
}

func servePortalChild(t *testing.T) {
	t.Helper()
	slog.SetDefault(local.NewLogger(os.Stdout))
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
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	check(t, server.Serve(runCtx))
}

func newDelegationSuite(t *testing.T) *delegationSuite {
	t.Helper()
	site := newMailSite(t)
	site.issuer = identitytest.New(t, "frontend-web", "portal-api", "invitations.get invitations.create")
	site.issuer.EnableTokenExchange("portal-api", portalExchangeSecret, 90*time.Second, "invitations-rpc")
	site.exec(t, "DELETE FROM app.invitation_accounts")
	site.exec(t, "INSERT INTO app.invitation_accounts VALUES ($1,'admin',$2)", site.issuer.Issuer, site.account)

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "probe.test", "other.test", "stranger.test"))
	check(t, os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: site.issuer.Certificate().Raw}), 0o600))

	roots, err := tlsroots.LoadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	httpsClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	t.Cleanup(httpsClient.CloseIdleConnections)

	s := &delegationSuite{
		site:        site,
		dir:         dir,
		dbPlainPath: writeJSONFile(t, dir, "db_plain.json", site.Cluster.Config("invitations_app")),
		httpsClient: httpsClient,
		userToken:   site.issuer.Access(t, "admin", "sess-1", "portal-api"),
	}
	s.rpc1Addr, s.portal1Addr, _, _ = s.startPair(t, s.dbPlainPath, "", 0)
	return s
}

func (*delegationSuite) startChild(t *testing.T, env ...string) *probe.Process {
	t.Helper()
	return probe.StartProcess(t, probe.ProcessConfig{
		Env:       append(os.Environ(), env...),
		WaitDelay: 6 * time.Second,
	}, os.Args[0], "-test.run=^TestInvitationsDelegation$")
}

func (*delegationSuite) stopChild(t *testing.T, p *probe.Process) string {
	t.Helper()
	if err := p.Stop(); err != nil {
		t.Fatalf("child process exited with error: %v\n%s", err, p.Output())
	}
	return p.Output()
}

func (s *delegationSuite) startPair(t *testing.T, dbPath, armURL string, maxConcurrent int) (rpcAddr, portalAddr string, invProc, portalProc *probe.Process) {
	t.Helper()
	rpcAddr = freeAddress(t)
	invEnv := []string{
		"TEST_DELEG_ROLE=invitations",
		"TEST_DELEG_LISTEN=" + rpcAddr,
		"TEST_DELEG_DIR=" + s.dir,
		"TEST_DELEG_DB=" + dbPath,
		"TEST_DELEG_ISSUER=" + s.site.issuer.Issuer,
		"TEST_DELEG_TEAM=" + s.site.team,
	}
	if armURL != "" {
		invEnv = append(invEnv, "TEST_DELEG_ARM_URL="+armURL)
	}
	if maxConcurrent > 0 {
		invEnv = append(invEnv, "TEST_DELEG_MAX_CONCURRENT="+strconv.Itoa(maxConcurrent))
	}
	invProc = s.startChild(t, invEnv...)

	portalAddr = freeAddress(t)
	portalProc = s.startChild(t,
		"TEST_DELEG_ROLE=portal",
		"TEST_DELEG_LISTEN="+portalAddr,
		"TEST_DELEG_TARGET="+rpcAddr,
		"TEST_DELEG_DIR="+s.dir,
		"TEST_DELEG_ISSUER="+s.site.issuer.Issuer,
	)
	s.waitPortal(t, portalProc, portalAddr, http.StatusOK)
	return rpcAddr, portalAddr, invProc, portalProc
}

func (s *delegationSuite) waitPortal(t *testing.T, proc *probe.Process, addr string, want int) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	pending := errors.New("unexpected readiness status")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		if proc != nil {
			select {
			case <-proc.Done():
				return struct{}{}, backoff.Permanent(fmt.Errorf("portal exited early: %w\n%s", proc.Wait(), proc.Output()))
			default:
			}
		}
		req, err := http.NewRequestWithContext(waitCtx, http.MethodGet, "https://"+addr+"/readyz", http.NoBody)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		resp, err := s.httpsClient.Do(req)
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

func (s *delegationSuite) dialRPC(t *testing.T, addr, role string) *grpc.ClientConn {
	t.Helper()
	c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
	files := peer.TLS{
		CAFile:   filepath.Join(s.dir, "ca.pem"),
		CertFile: filepath.Join(s.dir, role+".pem"),
		KeyFile:  filepath.Join(s.dir, role+".key"),
	}
	conn, err := rpcclient.ConnectTLS("invitations", c, rpcclient.Target{Target: addr, TimeoutMillis: 2000}, files, "server.test")
	check(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (s *delegationSuite) doPortalPost(ctx context.Context, addr, token, opKey, body string) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/v1/invitations", strings.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", opKey)
	resp, err := s.httpsClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	return resp.StatusCode, resp.Header, raw, nil
}

func (s *delegationSuite) portalPost(t *testing.T, addr, token, opKey, body string) (int, http.Header, []byte) {
	t.Helper()
	st, h, raw, err := s.doPortalPost(t.Context(), addr, token, opKey, body)
	check(t, err)
	return st, h, raw
}

func (s *delegationSuite) portalGet(t *testing.T, addr, token, path string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+addr+path, http.NoBody)
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := s.httpsClient.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, resp.Header, raw
}

func (s *delegationSuite) execRestore(t *testing.T, sql string, args ...any) {
	t.Helper()
	cleanCtx, cancel := cleanupCtx(t)
	defer cancel()
	if _, err := s.site.Admin.Exec(cleanCtx, sql, args...); err != nil {
		t.Errorf("restore test database: %v", err)
	}
}

func checkDelegationProblem(t *testing.T, statusCode int, h http.Header, body []byte, wantStatus int, wantCode string, hidden ...string) {
	t.Helper()
	var p struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if statusCode != wantStatus || json.Unmarshal(body, &p) != nil || p.Status != wantStatus || p.Code != wantCode ||
		h.Get("Cache-Control") != "no-store" || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" {
		t.Fatalf("got HTTP %d %s (loc=%q), want %d %s", statusCode, string(body), h.Get("Location"), wantStatus, wantCode)
	}
	for _, secret := range hidden {
		if secret == "" {
			continue
		}
		if strings.Contains(string(body), secret) {
			t.Fatal("response body exposed a private value")
		}
		for name, values := range h {
			for _, value := range values {
				if strings.Contains(value, secret) {
					t.Fatalf("response header %s exposed a private value", name)
				}
			}
		}
	}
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

	s := newDelegationSuite(t)
	t.Run("S02_ServiceOnlyAndRefusals", s.testS02ServiceOnlyAndRefusals)
	t.Run("DeliveryReadiness", s.testDeliveryReadiness)
	t.Run("S03b_WrongAudiencePeerMismatchAndForgedClaims", s.testS03bWrongAudiencePeerMismatchAndForgedClaims)
	t.Run("S03a_AllowedDelegatedCreateAndReadLocation", s.testS03aAllowedDelegatedCreateAndReadLocation)
	t.Run("DirectAndDelegatedWrite", s.testDirectAndDelegatedWrite)
	t.Run("S03d_LostCommitReplyAndReplicaReplayAfterRevocation", s.testS03dLostCommitReplyAndReplicaReplayAfterRevocation)
	t.Run("S03f_OverloadConfirmedUncommitted", s.testS03fOverloadConfirmedUncommitted)
	t.Run("S03g_DrainRefusesWriteAndReplicaAcceptsSameKey", s.testS03gDrainRefusesWriteAndReplicaAcceptsSameKey)
}

func (s *delegationSuite) testDeliveryReadiness(t *testing.T) {
	conn := s.dialRPC(t, s.rpc1Addr, "probe.test")
	if !rpcclient.Ready(t.Context(), conn) {
		t.Fatal("RPC not ready with all grants")
	}
	for _, permission := range []string{"INSERT (email) ON app.invitations", "INSERT ON app.request_receipt", "INSERT (send_by) ON app.mail_deliveries", "INSERT (args) ON app.river_job"} {
		s.site.exec(t, "REVOKE "+permission+" FROM invitations_app")
		ready := rpcclient.Ready(t.Context(), conn)
		opened := openInvitations(t, s.site.App, true, nil)
		startup := opened.CheckStartup(t.Context())
		s.site.exec(t, "GRANT "+permission+" TO invitations_app")
		if ready || !errors.Is(startup, postgres.ErrTarget) || !rpcclient.Ready(t.Context(), conn) {
			t.Fatalf("RPC did not follow revocation and restoration of %s: ready=%t, startup=%v", permission, ready, startup)
		}
		check(t, opened.CheckStartup(t.Context()))
	}
}

func (s *delegationSuite) testDirectAndDelegatedWrite(t *testing.T) {
	before := s.site.countNow(t)
	direct := s.site.mount(t, s.site.App, s.site.team)
	defer direct.Close()
	token := s.site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "client_id": "team-web", "aud": "team-api", "scope": "invitations.get invitations.create",
	})
	opKey := `"` + uuid.New().String() + `"`
	request := func() *http.Request {
		r := post(t, direct.Server, payload)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Idempotency-Key", opKey)
		return r
	}
	s.site.exec(t, "ALTER TABLE app.invitations ADD CONSTRAINT private_failure CHECK (false) NOT VALID")
	send(t, direct.Server, request(), http.StatusInternalServerError, "internal")
	st, h, body := s.portalPost(t, s.portal1Addr, s.userToken, opKey, payload)
	checkDelegationProblem(t, st, h, body, http.StatusInternalServerError, "internal", "private_failure", email, strings.Trim(opKey, `"`))
	s.site.count(t, before)

	s.site.exec(t, "ALTER TABLE app.invitations DROP CONSTRAINT private_failure")
	id := create(t, direct.Server, request())
	st, h, body = s.portalPost(t, s.portal1Addr, s.userToken, opKey, payload)
	var replay api.Created
	if st != http.StatusCreated || h.Get("Location") != collection+"/"+id || json.Unmarshal(body, &replay) != nil || replay.ID != id {
		t.Fatalf("delegated replay HTTP %d %s, want direct result %s", st, body, id)
	}
	s.site.count(t, before+1)
}

func (s *delegationSuite) testS02ServiceOnlyAndRefusals(t *testing.T) {
	before := s.site.countNow(t)
	probeConn := s.dialRPC(t, s.rpc1Addr, "probe.test")
	if resp, err := health.NewHealthClient(probeConn).Check(t.Context(), &health.HealthCheckRequest{}); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("S02 ServiceOnly health failed: %v, %v", resp, err)
	}
	validExchanged := s.site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
		"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get invitations.create",
	})
	delegCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+validExchanged))
	if _, err := health.NewHealthClient(s.dialRPC(t, s.rpc1Addr, "portal.test")).Check(delegCtx, &health.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("ServiceOnly health accepted delegated token: %v", err)
	}
	rpcReq := &invitationsv1.CreateInvitationRequest{IdempotencyKey: new(uuid.New().String()), Email: new(email)}
	if _, err := invitationsv1.NewInvitationsServiceClient(s.dialRPC(t, s.rpc1Addr, "portal.test")).CreateInvitation(t.Context(), rpcReq); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("RequiresUser without token returned %v, want PermissionDenied", err)
	}
	if _, err := invitationsv1.NewInvitationsServiceClient(probeConn).CreateInvitation(delegCtx, rpcReq); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("probe without grant returned %v, want PermissionDenied", err)
	}
	s.site.count(t, before)
}

func (s *delegationSuite) testS03bWrongAudiencePeerMismatchAndForgedClaims(t *testing.T) {
	before := s.site.countNow(t)
	portalClient := invitationsv1.NewInvitationsServiceClient(s.dialRPC(t, s.rpc1Addr, "portal.test"))
	rpcReq := &invitationsv1.CreateInvitationRequest{IdempotencyKey: new(uuid.New().String()), Email: new(email)}
	portalExchanged := s.site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
		"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get invitations.create",
	})
	for name, md := range map[string]metadata.MD{
		"raw_user_token": metadata.Pairs("authorization", "Bearer "+s.userToken),
		"wrong_aud": metadata.Pairs("authorization", "Bearer "+s.site.issuer.SignAccess(t, map[string]any{
			"sub": "admin", "sid": "sess-1", "aud": "other-rpc", "client_id": "portal-api", "azp": "portal-api",
		})),
		"missing_sid": metadata.Pairs("authorization", "Bearer "+s.site.issuer.SignAccess(t, map[string]any{
			"sub": "admin", "sid": nil, "aud": "invitations-rpc", "client_id": "portal-api", "azp": "portal-api",
		})),
		"forged_headers": metadata.Pairs("authorization", "Bearer "+portalExchanged, "x-user-id", s.site.account, "x-delegator", "portal.test"),
		"idempotency_md": metadata.Pairs("authorization", "Bearer "+portalExchanged, "idempotency-key", uuid.New().String()),
	} {
		if _, err := portalClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), md), rpcReq); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("%s returned %v, want Unauthenticated", name, err)
		}
	}
	readOnlyDeleg := s.site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
		"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get",
	})
	if _, err := portalClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+readOnlyDeleg)), rpcReq); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("read-only delegated token on owner RPC returned %v, want PermissionDenied", err)
	}
	otherClient := invitationsv1.NewInvitationsServiceClient(s.dialRPC(t, s.rpc1Addr, "other.test"))
	if _, err := otherClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+portalExchanged)), rpcReq); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("mismatched peer replaying portal token returned %v, want Unauthenticated", err)
	}
	strangerClient := invitationsv1.NewInvitationsServiceClient(s.dialRPC(t, s.rpc1Addr, "stranger.test"))
	if _, err := strangerClient.CreateInvitation(metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+portalExchanged)), rpcReq); status.Code(err) != codes.Unavailable {
		t.Fatalf("unlisted mTLS peer returned %v, want Unavailable", err)
	}
	s.site.count(t, before)
}

func (s *delegationSuite) testS03aAllowedDelegatedCreateAndReadLocation(t *testing.T) {
	s.site.exec(t, "REVOKE UPDATE (requested_at) ON app.invitation_resends FROM invitations_app")
	defer s.execRestore(t, "GRANT UPDATE (requested_at) ON app.invitation_resends TO invitations_app")
	if !rpcclient.Ready(t.Context(), s.dialRPC(t, s.rpc1Addr, "probe.test")) {
		t.Fatal("Create/Get RPC requires HTTP resend privileges")
	}
	_, portalAddr, replica, portal := s.startPair(t, s.dbPlainPath, "", 0)
	defer s.stopChild(t, replica)
	defer s.stopChild(t, portal)
	before := s.site.countNow(t)
	k1 := `"` + uuid.New().String() + `"`
	readOnlyToken := s.site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "sid": "sess-ro", "aud": "portal-api", "scope": "invitations.get",
	})
	st, h, body := s.portalPost(t, portalAddr, s.userToken, k1, payload)
	if st != http.StatusCreated || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("S03a HTTP %d: %s", st, string(body))
	}
	var created api.Created
	check(t, json.Unmarshal(body, &created))
	location := h.Get("Location")
	if created.ID == "" || location != collection+"/"+created.ID {
		t.Fatalf("unexpected created response: %+v loc=%q", created, location)
	}
	firstID := created.ID
	s.site.count(t, before+1)

	for _, tok := range []string{s.userToken, readOnlyToken} {
		st, h, body = s.portalGet(t, s.portal1Addr, tok, location)
		var got api.Invitation
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" ||
			json.Unmarshal(body, &got) != nil || got.ID != firstID || got.Email != email {
			t.Fatalf("GET Location HTTP %d %s", st, string(body))
		}
	}

	s.site.exec(t, "UPDATE app.team_members SET can_invite=false")
	defer s.execRestore(t, "UPDATE app.team_members SET can_invite=true")
	st, h, body = s.portalPost(t, s.portal1Addr, s.userToken, `"`+uuid.New().String()+`"`, payload)
	checkDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", firstID, email)
	st, h, body = s.portalGet(t, s.portal1Addr, s.userToken, location)
	if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("GET after revoking can_invite only returned HTTP %d: %s", st, string(body))
	}
	s.site.exec(t, "UPDATE app.team_members SET can_invite=true")

	s.site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", firstID)
	defer s.execRestore(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", firstID)
	st, h, body = s.portalGet(t, s.portal1Addr, s.userToken, location)
	checkDelegationProblem(t, st, h, body, http.StatusNotFound, "not_found", firstID, email)
	s.site.exec(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", firstID)

	s.site.exec(t, "UPDATE app.team_members SET active=false")
	defer s.execRestore(t, "UPDATE app.team_members SET active=true")
	st, h, body = s.portalGet(t, s.portal1Addr, s.userToken, location)
	checkDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", firstID, email)
	portalDeleg := s.site.issuer.SignAccess(t, map[string]any{
		"sub": "admin", "sid": "sess-1", "aud": "invitations-rpc",
		"client_id": "portal-api", "azp": "portal-api", "scope": "invitations.get invitations.create",
	})
	directClient := invitationsv1.NewInvitationsServiceClient(s.dialRPC(t, s.rpc1Addr, "portal.test"))
	delegCtx := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+portalDeleg))
	if _, err := directClient.CreateInvitation(delegCtx, &invitationsv1.CreateInvitationRequest{IdempotencyKey: new("bad"), Email: new("bad")}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("owner CreateInvitation for inactive member with bad input returned %v, want PermissionDenied", err)
	}
	if _, err := directClient.GetInvitation(delegCtx, &invitationsv1.GetInvitationRequest{Id: new("bad")}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("owner GetInvitation for inactive member with bad ID returned %v, want PermissionDenied", err)
	}
	beforeExchanges := s.site.issuer.TokenExchanges()
	st, h, body = s.portalPost(t, s.portal1Addr, s.userToken, "bad", "{")
	checkDelegationProblem(t, st, h, body, http.StatusBadRequest, "invalid_request", firstID, email)
	st, h, body = s.portalGet(t, s.portal1Addr, s.userToken, collection+"/invalid-id")
	checkDelegationProblem(t, st, h, body, http.StatusBadRequest, "invalid_request", firstID, email)
	if s.site.issuer.TokenExchanges() != beforeExchanges {
		t.Fatal("portal syntax checks unexpectedly contacted token exchange")
	}
	s.site.exec(t, "UPDATE app.team_members SET active=true")
	for _, badCreate := range []*invitationsv1.CreateInvitationRequest{
		{IdempotencyKey: new("not-a-uuid"), Email: new(email)},
		{IdempotencyKey: new(uuid.New().String()), Email: new("not-an-email")},
		{IdempotencyKey: new(uuid.New().String()), Email: new("Alice <" + email + ">")},
	} {
		if _, err := directClient.CreateInvitation(delegCtx, badCreate); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("active direct CreateInvitation(%q, %q) = %v, want InvalidArgument", badCreate.GetIdempotencyKey(), badCreate.GetEmail(), err)
		}
	}
	if _, err := directClient.GetInvitation(delegCtx, &invitationsv1.GetInvitationRequest{Id: new("not-a-uuid")}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("active direct GetInvitation(not-a-uuid) = %v, want InvalidArgument", err)
	}
	s.site.count(t, before+1)
	st, h, body = s.portalGet(t, s.portal1Addr, s.userToken, location)
	if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("GET after restore returned HTTP %d: %s", st, string(body))
	}
}

func (s *delegationSuite) testS03dLostCommitReplyAndReplicaReplayAfterRevocation(t *testing.T) {
	before := s.site.countNow(t)
	gate := s.site.Cluster.Gate(t, "invitations_app")
	var holdGate atomic.Bool
	armSrv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if holdGate.Load() {
			gate.Hold()
		}
		w.WriteHeader(http.StatusOK)
	}))
	armSrv.Start()
	dbGatedPath := writeJSONFile(t, t.TempDir(), "db_gated.json", gate.Config)
	_, gatedPortalAddr, gatedInv, gatedPortal := s.startPair(t, dbGatedPath, armSrv.URL, 0)

	s03dToken := s.site.issuer.Access(t, "admin", "sess-s03d-1", "portal-api")
	k2 := `"` + uuid.New().String() + `"`
	holdGate.Store(true)
	postCtx, cancelPost := context.WithTimeout(t.Context(), 10*time.Second)
	resCh := make(chan portalPostResult, 1)
	var postWG sync.WaitGroup
	postWG.Go(func() {
		st, h, body, err := s.doPortalPost(postCtx, gatedPortalAddr, s03dToken, k2, payload)
		resCh <- portalPostResult{status: st, header: h, body: body, err: err}
	})
	defer func() {
		cancelPost()
		gate.Drop()
		postWG.Wait()
	}()

	gate.Wait(t)
	s.site.count(t, before+1)
	gate.Drop()
	postWG.Wait()
	res := <-resCh
	check(t, res.err)
	var committedID string
	check(t, s.site.Admin.QueryRow(t.Context(), `SELECT response->>'id' FROM app.request_receipt
		WHERE tenant_id=$1 AND principal_id=$2 AND idempotency_key=$3`,
		s.site.team, s.site.account, strings.Trim(k2, `"`)).Scan(&committedID))
	checkDelegationProblem(t, res.status, res.header, res.body, http.StatusInternalServerError, "outcome_unknown", committedID, email)

	inv1Logs := s.stopChild(t, gatedInv)
	portal1Logs := s.stopChild(t, gatedPortal)
	ref := idempotency.Scope{
		TenantID: s.site.team, PrincipalID: s.site.account, Operation: string(svc.CreateInvitation), Key: strings.Trim(k2, `"`),
	}.Ref()
	requireInvitationOutcomes(t, inv1Logs, ref, "unknown")
	for _, private := range []string{portalExchangeSecret, s03dToken, s.site.account, s.site.team, committedID, email, strings.Trim(k2, `"`)} {
		if strings.Contains(inv1Logs, private) || strings.Contains(portal1Logs, private) {
			t.Fatalf("logs exposed private marker %q", private)
		}
	}

	rpc2Addr, portal2Addr, inv2, portal2 := s.startPair(t, s.dbPlainPath, "", 0)

	s.site.exec(t, "UPDATE app.team_members SET active=false")
	defer s.execRestore(t, "UPDATE app.team_members SET active=true")
	for _, reqBody := range []string{payload, changed} {
		st, h, body := s.portalPost(t, portal2Addr, s03dToken, k2, reqBody)
		checkDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", committedID, email)
	}
	s.site.exec(t, "UPDATE app.team_members SET active=true")

	s.site.exec(t, "UPDATE app.invitations SET access_revoked=true WHERE id=$1", committedID)
	defer s.execRestore(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", committedID)
	for _, reqBody := range []string{payload, changed} {
		st, h, body := s.portalPost(t, portal2Addr, s03dToken, k2, reqBody)
		checkDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", committedID, email)
	}

	s.site.issuer.RevokeSession("sess-s03d-1")
	st, h, body := s.portalPost(t, portal2Addr, s03dToken, k2, payload)
	checkDelegationProblem(t, st, h, body, http.StatusUnauthorized, "unauthorized", committedID, email)
	if h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("missing Bearer challenge on revoked session: %q", h.Get("WWW-Authenticate"))
	}

	s.site.exec(t, "UPDATE app.invitations SET access_revoked=false WHERE id=$1", committedID)
	renewedToken := s.site.issuer.Access(t, "admin", "sess-s03d-2", "portal-api")
	s.site.exec(t, "REVOKE SELECT ON app.request_receipt FROM invitations_app")
	defer s.execRestore(t, "GRANT SELECT ON app.request_receipt TO invitations_app")
	for _, opKey := range []string{`"` + uuid.New().String() + `"`, k2} {
		st, h, body = s.portalPost(t, portal2Addr, renewedToken, opKey, `{"email":"alex@outside.test"}`)
		checkDelegationProblem(t, st, h, body, http.StatusForbidden, "forbidden", committedID, email)
	}
	st, h, body = s.portalPost(t, portal2Addr, renewedToken, k2, payload)
	checkDelegationProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", committedID, email)
	s.site.exec(t, "GRANT SELECT ON app.request_receipt TO invitations_app")
	st, h, body = s.portalPost(t, portal2Addr, renewedToken, k2, payload)
	var recovered api.Created
	if st != http.StatusCreated || json.Unmarshal(body, &recovered) != nil || recovered.ID != committedID || h.Get("Location") != collection+"/"+committedID {
		t.Fatalf("replica recovery returned HTTP %d %s (loc=%q), want %s", st, string(body), h.Get("Location"), committedID)
	}
	st, _, body = s.portalGet(t, portal2Addr, renewedToken, h.Get("Location"))
	var gotRecovered api.Invitation
	if st != http.StatusOK || json.Unmarshal(body, &gotRecovered) != nil || gotRecovered.ID != committedID || gotRecovered.Email != email {
		t.Fatalf("replica GET Location HTTP %d %s", st, string(body))
	}
	st, h, body = s.portalPost(t, portal2Addr, renewedToken, k2, changed)
	checkDelegationProblem(t, st, h, body, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", committedID, email)
	s.site.count(t, before+1)

	s.site.exec(t, "REVOKE SELECT (active) ON app.team_members FROM invitations_app")
	defer s.execRestore(t, "GRANT SELECT (active) ON app.team_members TO invitations_app")
	st, h, body = s.portalPost(t, portal2Addr, renewedToken, k2, payload)
	checkDelegationProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", committedID, email)
	if rpcclient.Ready(t.Context(), s.dialRPC(t, rpc2Addr, "probe.test")) {
		t.Fatal("invitations RPC reported ready without team_members SELECT")
	}
	s.site.exec(t, "GRANT SELECT (active) ON app.team_members TO invitations_app")
	if !rpcclient.Ready(t.Context(), s.dialRPC(t, rpc2Addr, "probe.test")) {
		t.Fatal("invitations RPC did not recover readiness")
	}

	s.site.issuer.Down(true)
	defer s.site.issuer.Down(false)
	st, h, body = s.portalPost(t, portal2Addr, renewedToken, k2, payload)
	checkDelegationProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", committedID, email)
	s.site.issuer.Down(false)

	inv2Logs := s.stopChild(t, inv2)
	portal2Logs := s.stopChild(t, portal2)
	requireInvitationOutcomes(t, inv2Logs, ref, "denied", "denied", "denied", "unavailable", "replayed", "mismatch")
	for _, private := range []string{portalExchangeSecret, renewedToken, s.site.account, s.site.team, committedID, email, "second@example.test", strings.Trim(k2, `"`)} {
		if strings.Contains(inv2Logs, private) || strings.Contains(portal2Logs, private) {
			t.Fatalf("replica logs exposed private marker %q", private)
		}
	}
	if !strings.Contains(inv2Logs, `"msg":"rpc"`) || !strings.Contains(inv2Logs, `"code":"PermissionDenied"`) || !strings.Contains(inv2Logs, `"code":"FailedPrecondition"`) || !strings.Contains(inv2Logs, `"code":"Unavailable"`) {
		t.Fatalf("missing expected RPC outcomes in inv2 logs:\n%s", inv2Logs)
	}
}

func (s *delegationSuite) testS03fOverloadConfirmedUncommitted(t *testing.T) {
	before := s.site.countNow(t)
	_, portalBusyAddr, invBusy, portalBusy := s.startPair(t, s.dbPlainPath, "", 1)
	busyToken := s.site.issuer.Access(t, "admin", "sess-3", "portal-api")
	tx, err := s.site.Admin.Begin(t.Context())
	check(t, err)
	rollbackOnce := sync.OnceFunc(func() {
		cleanCtx, cancel := cleanupCtx(t)
		defer cancel()
		_ = postgres.Rollback(cleanCtx, tx)
	})
	defer rollbackOnce()
	_, err = tx.Exec(t.Context(), "SELECT FROM app.team_members WHERE team_id=$1 AND account_id=$2 FOR UPDATE", s.site.team, s.site.account)
	check(t, err)

	firstCtx, cancelFirst := context.WithTimeout(t.Context(), 10*time.Second)
	firstResCh := make(chan portalPostResult, 1)
	var firstWG sync.WaitGroup
	firstWG.Go(func() {
		st, h, body, err := s.doPortalPost(firstCtx, portalBusyAddr, busyToken, `"`+uuid.New().String()+`"`, payload)
		firstResCh <- portalPostResult{status: st, header: h, body: body, err: err}
	})
	defer func() {
		cancelFirst()
		rollbackOnce()
		firstWG.Wait()
	}()

	pgtest.AwaitSQL(t, tx.Conn(), 3*time.Second, 10*time.Millisecond, `SELECT EXISTS (SELECT FROM pg_locks
		WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`)

	st, h, body := s.portalPost(t, portalBusyAddr, busyToken, `"`+uuid.New().String()+`"`, payload)
	checkDelegationProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", email)

	check(t, tx.Commit(t.Context()))
	firstWG.Wait()
	firstRes := <-firstResCh
	check(t, firstRes.err)
	if firstRes.status != http.StatusCreated || firstRes.header.Get("Location") == "" {
		t.Fatalf("held first request HTTP %d %s", firstRes.status, string(firstRes.body))
	}
	s.site.count(t, before+1)
	s.stopChild(t, invBusy)
	s.stopChild(t, portalBusy)
}

func (s *delegationSuite) testS03gDrainRefusesWriteAndReplicaAcceptsSameKey(t *testing.T) {
	_, addr, draining, portal := s.startPair(t, s.dbPlainPath, "", 1)
	token := s.site.issuer.Access(t, "admin", "sess-drain", "portal-api")
	id := uuid.New().String()
	opKey := `"` + id + `"`
	const reqBody = `{"email":"drain@example.test"}`
	assertStored := func(want int) {
		t.Helper()
		var invites, receipts int
		check(t, s.site.Admin.QueryRow(t.Context(), `SELECT
			(SELECT count(*) FROM app.invitations WHERE email='drain@example.test'),
			(SELECT count(*) FROM app.request_receipt WHERE idempotency_key=$1)`, id).Scan(&invites, &receipts))
		if invites != want || receipts != want {
			t.Fatalf("invitations=%d receipts=%d, want %d each", invites, receipts, want)
		}
	}

	check(t, draining.Signal(syscall.SIGTERM))
	s.waitPortal(t, nil, addr, http.StatusServiceUnavailable)
	st, h, body := s.portalPost(t, addr, token, opKey, reqBody)
	checkDelegationProblem(t, st, h, body, http.StatusServiceUnavailable, "dependency_unavailable", id)
	if err := draining.Wait(); err != nil {
		t.Fatalf("draining child exited with error: %v\n%s", err, draining.Output())
	}
	s.stopChild(t, portal)
	assertStored(0)

	_, otherAddr, replicaProc, otherPortal := s.startPair(t, s.dbPlainPath, "", 1)
	st, h, body = s.portalPost(t, otherAddr, token, opKey, reqBody)
	if st != http.StatusCreated || h.Get("Location") == "" {
		t.Fatalf("replica create after drain HTTP %d %s", st, body)
	}
	replayed, replayHeader, replayBody := s.portalPost(t, otherAddr, token, opKey, reqBody)
	if replayed != st || replayHeader.Get("Location") != h.Get("Location") || !bytes.Equal(replayBody, body) {
		t.Fatalf("replica replay after drain HTTP %d %s", replayed, replayBody)
	}
	assertStored(1)
	s.stopChild(t, otherPortal)
	s.stopChild(t, replicaProc)
}
