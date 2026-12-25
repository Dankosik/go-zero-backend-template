//go:build keycloak

package keycloak_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	bookingportal "example.com/backend/examples/booking/rpc/portal"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

type kcChild struct {
	cmd    *exec.Cmd
	cancel context.CancelFunc
	logs   probe.SyncBuffer
}

func (p *kcChild) stop(t *testing.T) string {
	t.Helper()
	if p.cmd == nil || p.cmd.Process == nil {
		return p.logs.String()
	}
	p.cancel()
	cmd := p.cmd
	err := cmd.Wait()
	p.cmd = nil
	if err != nil && (!errors.Is(err, context.Canceled) || cmd.ProcessState == nil || !cmd.ProcessState.Success()) {
		t.Fatalf("child process exited with error: %v\n%s", err, p.logs.String())
	}
	return p.logs.String()
}

func kcFreeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func loadKCTrust(t *testing.T, issuerURL, caFile string) *identity.Trust {
	t.Helper()
	caPEM, err := os.ReadFile(caFile)
	check(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid Keycloak CA")
	}
	trust, err := identity.NewTrust(identity.Config{
		Issuer: issuerURL, Roots: roots,
		RefreshInterval: 500 * time.Millisecond, MaxAge: time.Minute,
		Timeout: 3 * time.Second, MaxBytes: 1 << 18,
	})
	check(t, err)
	return trust
}

func serveKCBookingRPC(t *testing.T) {
	t.Helper()
	dir := os.Getenv("TEST_KC_DIR")
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_KC_DSN"))
	check(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("TEST_KC_SCHEMA")
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer pool.Close()

	trust := loadKCTrust(t, os.Getenv("TEST_KC_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()

	server, err := bookingrpc.NewServer(ctx, bookingrpc.ServerConfig{
		Server: local.Server{
			ListenOn: os.Getenv("TEST_KC_LISTEN"), TimeoutMillis: 3000,
			MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 6000,
		},
		TLS: peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		Audience: "booking-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "booking-portal",
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName:                        delegation.ServiceOnly,
					bookingv1.BookingService_CreateReservation_FullMethodName: delegation.RequiresUser,
					bookingv1.BookingService_GetReservation_FullMethodName:    delegation.RequiresUser,
				},
			},
			"other.test": {
				ClientID: "other-portal",
				Methods: map[string]delegation.Grant{
					bookingv1.BookingService_CreateReservation_FullMethodName: delegation.RequiresUser,
					bookingv1.BookingService_GetReservation_FullMethodName:    delegation.RequiresUser,
				},
			},
			"probe.test": {
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName: delegation.ServiceOnly,
				},
			},
		},
	}, trust, pool)
	check(t, err)
	defer server.Stop()
	check(t, server.Serve(t.Context()))
}

func serveKCPortal(t *testing.T) {
	t.Helper()
	dir := os.Getenv("TEST_KC_DIR")
	trust := loadKCTrust(t, os.Getenv("TEST_KC_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()

	srvCfg := local.Server{
		ListenOn: os.Getenv("TEST_KC_LISTEN"), TimeoutMillis: 4000,
		MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 7000,
	}
	conn, err := rpcclient.ConnectTLS("booking",
		rpcclient.Caller{ListenOn: srvCfg.ListenOn, TimeoutMillis: srvCfg.TimeoutMillis, MaxBytes: srvCfg.MaxBytes},
		rpcclient.Target{Target: os.Getenv("TEST_KC_TARGET"), TimeoutMillis: 2500},
		peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "portal.test.pem"),
			KeyFile:  filepath.Join(dir, "portal.test.key"),
		}, "server.test")
	check(t, err)
	defer conn.Close()

	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "booking-portal", ClientSecret: os.Getenv("TEST_KC_PORTAL_SECRET"),
		Timeout: 2 * time.Second, MaxBytes: 64 << 10,
		Targets: map[string]delegation.Target{
			"booking": {Audience: "booking-rpc", AudienceScope: "aud-booking-rpc"},
		},
	})
	check(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	server, err := bookingportal.Mount(ctx, bookingportal.Config{
		Server:     srvCfg,
		TLS:        web.TLS{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server.key")},
		Profile:    identity.Profile{ClientID: "booking-web", Audience: "booking-portal"},
		TargetName: "booking",
		Ready:      func(ctx context.Context) bool { return rpcclient.Ready(ctx, conn) },
	}, trust, ex, bookingv1.NewBookingServiceClient(conn))
	check(t, err)
	defer server.Routes.Stop()
	check(t, server.Serve(t.Context()))
}

type delegationRealm struct {
	issuer       string
	userID       string
	webSecret    string
	portalSecret string
	svcSecret    string
}

func provisionDelegationRealm(t *testing.T, k *realm) delegationRealm {
	t.Helper()
	webSecret := rand.Text()
	portalSecret := rand.Text()
	svcSecret := rand.Text()

	k.api(t, "POST", "", object{
		"id": "p16", "realm": "p16", "enabled": true, "accessTokenLifespan": 120,
		"users": []object{{
			"username": "alex", "enabled": true, "email": "alex@example.test", "emailVerified": true,
			"firstName": "Alex", "lastName": "Test",
			"credentials": []object{{"type": "password", "value": k.password, "temporary": false}},
		}},
	}, nil)

	for _, name := range []string{"booking.read", "booking.write"} {
		k.api(t, "POST", "/p16/client-scopes", object{
			"name": name, "protocol": "openid-connect",
			"attributes": object{"include.in.token.scope": "true"},
		}, nil)
	}
	for scopeName, targetClient := range map[string]string{
		"aud-booking-portal": "booking-portal",
		"aud-booking-rpc":    "booking-rpc",
		"aud-other-rpc":      "other-rpc",
	} {
		k.api(t, "POST", "/p16/client-scopes", object{
			"name": scopeName, "protocol": "openid-connect",
			"attributes": object{"include.in.token.scope": "false"},
			"protocolMappers": []object{{
				"name": "aud-" + targetClient, "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
				"config": object{
					"included.client.audience": targetClient,
					"access.token.claim":       "true",
					"id.token.claim":           "false",
				},
			}},
		}, nil)
	}

	clientIDMapper := func(clientID string) object {
		return object{
			"name": "client_id", "protocol": "openid-connect", "protocolMapper": "oidc-hardcoded-claim-mapper",
			"config": object{
				"claim.name": "client_id", "claim.value": clientID,
				"jsonType.label": "String", "access.token.claim": "true", "id.token.claim": "false",
			},
		}
	}

	for _, target := range []string{"booking-rpc", "other-rpc"} {
		k.api(t, "POST", "/p16/clients", object{
			"clientId": target, "secret": rand.Text(), "enabled": true, "protocol": "openid-connect",
			"publicClient": false, "standardFlowEnabled": false, "implicitFlowEnabled": false,
			"directAccessGrantsEnabled": false, "serviceAccountsEnabled": false, "fullScopeAllowed": false,
		}, nil)
	}

	k.api(t, "POST", "/p16/clients", object{
		"clientId": "booking-portal", "secret": portalSecret, "enabled": true, "protocol": "openid-connect",
		"publicClient": false, "standardFlowEnabled": false, "implicitFlowEnabled": false,
		"directAccessGrantsEnabled": false, "serviceAccountsEnabled": false, "fullScopeAllowed": false,
		"attributes": object{
			"standard.token.exchange.enabled":  "true",
			"access.token.header.type.rfc9068": "true",
			"access.token.lifespan":            "30",
		},
		"defaultClientScopes":  []string{"basic"},
		"optionalClientScopes": []string{"booking.read", "booking.write", "aud-booking-rpc", "aud-other-rpc"},
		"protocolMappers":      []object{clientIDMapper("booking-portal")},
	}, nil)

	k.api(t, "POST", "/p16/clients", object{
		"clientId": "booking-web", "secret": webSecret, "enabled": true, "protocol": "openid-connect",
		"publicClient": false, "standardFlowEnabled": false, "implicitFlowEnabled": false,
		"directAccessGrantsEnabled": true, "serviceAccountsEnabled": false, "fullScopeAllowed": false,
		"attributes":           object{"access.token.header.type.rfc9068": "true"},
		"defaultClientScopes":  []string{"basic", "booking.read", "aud-booking-portal"},
		"optionalClientScopes": []string{"booking.write"},
		"protocolMappers":      []object{clientIDMapper("booking-web")},
	}, nil)

	k.api(t, "POST", "/p16/clients", object{
		"clientId": "svc-caller", "secret": svcSecret, "enabled": true, "protocol": "openid-connect",
		"publicClient": false, "standardFlowEnabled": false, "implicitFlowEnabled": false,
		"directAccessGrantsEnabled": false, "serviceAccountsEnabled": true, "fullScopeAllowed": false,
		"attributes":          object{"access.token.header.type.rfc9068": "true"},
		"defaultClientScopes": []string{"basic", "booking.read", "booking.write", "aud-booking-portal"},
		"protocolMappers":     []object{clientIDMapper("svc-caller")},
	}, nil)

	var users []struct {
		ID string `json:"id"`
	}
	k.api(t, "GET", "/p16/users?username=alex&exact=true", nil, &users)
	if len(users) != 1 || users[0].ID == "" {
		t.Fatal("missing p16 test user")
	}
	return delegationRealm{
		issuer:       k.URL + "/realms/p16",
		userID:       users[0].ID,
		webSecret:    webSecret,
		portalSecret: portalSecret,
		svcSecret:    svcSecret,
	}
}

func tokenForm(t *testing.T, k *realm, issuer string, values url.Values) (int, map[string]any) {
	t.Helper()
	res, err := k.Client().PostForm(issuer+"/protocol/openid-connect/token", values)
	check(t, err)
	defer res.Body.Close()
	var parsed map[string]any
	check(t, json.UnmarshalRead(res.Body, &parsed))
	return res.StatusCode, parsed
}

func TestKeycloakDelegation(t *testing.T) {
	switch os.Getenv("TEST_KC_ROLE") {
	case "booking":
		serveKCBookingRPC(t)
		return
	case "portal":
		serveKCPortal(t)
		return
	}

	if os.Getenv("P15_DATABASE_URL") == "" {
		t.Fatal("set P15_DATABASE_URL for a disposable database")
	}
	ctx := t.Context()
	pool := identitytest.Pool(t)
	identitytest.Apply(t, pool, "examples/booking/migrations/00001_booking.sql")
	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]

	k := start(t, http.NotFoundHandler())
	dr := provisionDelegationRealm(t, k)

	var accountID uuid.UUID
	check(t, pool.QueryRow(ctx, "INSERT INTO customers (issuer, subject) VALUES ($1, $2) RETURNING account_id",
		dr.issuer, dr.userID).Scan(&accountID))
	_, err := pool.Exec(ctx, "INSERT INTO office_staff (customer_id, office, rooms, manages) VALUES ($1, 'west', '{R1,R2}', '{}')", accountID)
	check(t, err)

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "probe.test", "other.test", "stranger.test"))
	check(t, os.WriteFile(filepath.Join(dir, "oidc-ca.pem"),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: k.TLS.Certificates[0].Certificate[0]}), 0o600))

	startChild := func(env ...string) *kcChild {
		childCtx, cancel := context.WithCancel(t.Context())
		cmd := exec.CommandContext(childCtx, os.Args[0], "-test.run=^TestKeycloakDelegation$")
		cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
		cmd.WaitDelay = 6 * time.Second
		p := &kcChild{cmd: cmd, cancel: cancel}
		p.cmd.Env = append(os.Environ(), env...)
		p.cmd.Stdout, p.cmd.Stderr = &p.logs, &p.logs
		check(t, p.cmd.Start())
		t.Cleanup(func() {
			if p.cmd != nil {
				p.stop(t)
			}
			cancel()
		})
		return p
	}

	rpcAddr := kcFreeAddr(t)
	rpcProc := startChild(
		"TEST_KC_ROLE=booking",
		"TEST_KC_LISTEN="+rpcAddr,
		"TEST_KC_DIR="+dir,
		"TEST_KC_DSN="+os.Getenv("P15_DATABASE_URL"),
		"TEST_KC_SCHEMA="+schema,
		"TEST_KC_ISSUER="+dr.issuer,
	)

	portalAddr := kcFreeAddr(t)
	portalProc := startChild(
		"TEST_KC_ROLE=portal",
		"TEST_KC_LISTEN="+portalAddr,
		"TEST_KC_TARGET="+rpcAddr,
		"TEST_KC_DIR="+dir,
		"TEST_KC_ISSUER="+dr.issuer,
		"TEST_KC_PORTAL_SECRET="+dr.portalSecret,
	)

	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid mTLS CA")
	}
	httpsClient := &http.Client{
		Timeout:   6 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	defer httpsClient.CloseIdleConnections()

	readyCtx, readyCancel := context.WithTimeout(ctx, 10*time.Second)
	defer readyCancel()
	pending := errors.New("portal not ready")
	_, err = backoff.Retry(readyCtx, func() (struct{}, error) {
		req, err := http.NewRequestWithContext(readyCtx, http.MethodGet, "https://"+portalAddr+"/readyz", http.NoBody)
		if err != nil {
			return struct{}{}, backoff.Permanent(err)
		}
		resp, err := httpsClient.Do(req)
		if err != nil {
			return struct{}{}, err
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatal("Keycloak delegation portal did not become ready")
	}

	dialRPC := func(role string) *grpc.ClientConn {
		t.Helper()
		c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		files := peer.TLS{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, role+".pem"), KeyFile: filepath.Join(dir, role+".key")}
		conn, err := rpcclient.ConnectTLS("booking", c, rpcclient.Target{Target: rpcAddr, TimeoutMillis: 2500}, files, "server.test")
		check(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}

	userLogin := func(scope string) string {
		t.Helper()
		st, body := tokenForm(t, k, dr.issuer, url.Values{
			"grant_type":    {"password"},
			"client_id":     {"booking-web"},
			"client_secret": {dr.webSecret},
			"username":      {"alex"},
			"password":      {k.password},
			"scope":         {scope},
		})
		tok, _ := body["access_token"].(string)
		if st != http.StatusOK || tok == "" {
			t.Fatalf("Keycloak user login HTTP %d: %v", st, body["error"])
		}
		return tok
	}

	post := func(tok, key, room string) (int, http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+portalAddr+"/v1/reservations", strings.NewReader(`{"room":"`+room+`"}`))
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
		resp, err := httpsClient.Do(req)
		check(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		return resp.StatusCode, resp.Header, raw
	}

	checkProblem := func(st int, h http.Header, body []byte, wantStatus int, wantCode string) {
		t.Helper()
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if st != wantStatus || json.Unmarshal(body, &p) != nil || p.Status != wantStatus || p.Code != wantCode ||
			h.Get("Cache-Control") != "no-store" || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" {
			t.Fatalf("got HTTP %d %s (loc=%q), want %d %s", st, string(body), h.Get("Location"), wantStatus, wantCode)
		}
	}

	get := func(tok, path string) (int, http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+portalAddr+path, http.NoBody)
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := httpsClient.Do(req)
		check(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		return resp.StatusCode, resp.Header, raw
	}

	fullTok := userLogin("booking.read booking.write")
	readTok := userLogin("booking.read")

	key1 := uuid.New().String()
	st, h, body := post(fullTok, key1, "R1")
	if st != http.StatusCreated || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("Keycloak delegated create HTTP %d: %s", st, string(body))
	}
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	check(t, json.Unmarshal(body, &created))
	location := h.Get("Location")
	if created.ID == uuid.Nil() || location != "/v1/reservations/"+created.ID.String() {
		t.Fatalf("unexpected created response: %+v loc=%q", created, location)
	}
	resID := created.ID.String()

	for _, tok := range []string{fullTok, readTok} {
		st, h, body = get(tok, location)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" ||
			json.Unmarshal(body, &got) != nil || got.ID != resID || got.Room != "R1" {
			t.Fatalf("Keycloak GET Location HTTP %d %s", st, string(body))
		}
	}

	st, h, body = post(fullTok, uuid.New().String(), "R1")
	checkProblem(st, h, body, http.StatusConflict, "conflict")

	st, h, body = post(readTok, uuid.New().String(), "R2")
	checkProblem(st, h, body, http.StatusForbidden, "forbidden")

	trust := loadKCTrust(t, dr.issuer, filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()
	directEx, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "booking-portal", ClientSecret: dr.portalSecret, Timeout: 2 * time.Second, MaxBytes: 64 << 10,
		Targets: map[string]delegation.Target{
			"booking": {Audience: "booking-rpc", AudienceScope: "aud-booking-rpc"},
			"other":   {Audience: "other-rpc", AudienceScope: "aud-other-rpc"},
		},
	})
	check(t, err)
	readBearer, err := identity.Bearer(trust, identity.Profile{ClientID: "booking-web", Audience: "booking-portal"}, "booking.read")
	check(t, err)
	readCtxCh := make(chan context.Context, 1)
	{
		r := httptest.NewRequestWithContext(ctx, http.MethodPost, "https://portal.test/v1/reservations", http.NoBody)
		r.Header.Set("Authorization", "Bearer "+readTok)
		w := httptest.NewRecorder()
		readBearer.Middleware(func(_ http.ResponseWriter, r *http.Request) { readCtxCh <- r.Context() })(w, r)
	}
	if len(readCtxCh) == 0 {
		t.Fatal("readBearer rejected read-only token")
	}
	readCtx := <-readCtxCh
	if _, err := directEx.Exchange(readCtx, "booking", "booking.read", "booking.write"); !errors.Is(err, identity.ErrScopeDenied) {
		t.Fatalf("read-only token widening returned %v, want ErrScopeDenied", err)
	}

	st, otherBody := tokenForm(t, k, dr.issuer, url.Values{
		"grant_type":           {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"client_id":            {"booking-portal"},
		"client_secret":        {dr.portalSecret},
		"subject_token":        {fullTok},
		"subject_token_type":   {"urn:ietf:params:oauth:token-type:access_token"},
		"requested_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
		"audience":             {"other-rpc"},
		"scope":                {"booking.read booking.write aud-other-rpc"},
	})
	otherAudTok, _ := otherBody["access_token"].(string)
	if st != http.StatusOK || otherAudTok == "" {
		t.Fatalf("Keycloak exchange for other-rpc HTTP %d: %v", st, otherBody["error"])
	}
	rpcReq := &bookingv1.CreateReservationRequest{RequestKey: new(uuid.New().String()), Room: new("R2")}
	if _, err := bookingv1.NewBookingServiceClient(dialRPC("portal.test")).CreateReservation(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+otherAudTok)), rpcReq); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong audience token returned %v, want Unauthenticated", err)
	}

	st, goodBody := tokenForm(t, k, dr.issuer, url.Values{
		"grant_type":           {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"client_id":            {"booking-portal"},
		"client_secret":        {dr.portalSecret},
		"subject_token":        {fullTok},
		"subject_token_type":   {"urn:ietf:params:oauth:token-type:access_token"},
		"requested_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
		"audience":             {"booking-rpc"},
		"scope":                {"booking.read booking.write aud-booking-rpc"},
	})
	goodDelegTok, _ := goodBody["access_token"].(string)
	if st != http.StatusOK || goodDelegTok == "" {
		t.Fatalf("Keycloak exchange for booking-rpc HTTP %d: %v", st, goodBody["error"])
	}
	if resp, err := health.NewHealthClient(dialRPC("probe.test")).Check(ctx, &health.HealthCheckRequest{}); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
		t.Fatalf("ServiceOnly health failed: %v, %v", resp, err)
	}
	if _, err := health.NewHealthClient(dialRPC("portal.test")).Check(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+goodDelegTok)), &health.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("ServiceOnly health accepted real Keycloak delegated token: %v", err)
	}
	if _, err := bookingv1.NewBookingServiceClient(dialRPC("portal.test")).CreateReservation(ctx, rpcReq); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("RequiresUser without token returned %v, want PermissionDenied", err)
	}
	if _, err := bookingv1.NewBookingServiceClient(dialRPC("other.test")).CreateReservation(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+goodDelegTok)), rpcReq); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("mismatched peer replaying real Keycloak delegated token returned %v, want Unauthenticated", err)
	}

	st, svcResp := tokenForm(t, k, dr.issuer, url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {"svc-caller"},
		"client_secret": {dr.svcSecret},
	})
	svcTok, _ := svcResp["access_token"].(string)
	if st != http.StatusOK || svcTok == "" {
		t.Fatalf("client_credentials login HTTP %d: %v", st, svcResp["error"])
	}
	st, svcEx := tokenForm(t, k, dr.issuer, url.Values{
		"grant_type":           {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"client_id":            {"booking-portal"},
		"client_secret":        {dr.portalSecret},
		"subject_token":        {svcTok},
		"subject_token_type":   {"urn:ietf:params:oauth:token-type:access_token"},
		"requested_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
		"audience":             {"booking-rpc"},
		"scope":                {"booking.read booking.write aud-booking-rpc"},
	})
	svcDelegTok, _ := svcEx["access_token"].(string)
	if st != http.StatusOK || svcDelegTok == "" {
		t.Fatalf("expected Keycloak exchange of service-account token without sid to return 200, got HTTP %d: %v", st, svcEx["error"])
	}
	if _, err := bookingv1.NewBookingServiceClient(dialRPC("portal.test")).CreateReservation(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+svcDelegTok)), rpcReq); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("service-account exchanged token without sid returned %v, want Unauthenticated", err)
	}

	_, err = pool.Exec(ctx, "UPDATE office_staff SET rooms = '{R2}' WHERE customer_id = $1", accountID)
	check(t, err)
	for _, room := range []string{"R1", "R2"} {
		st, h, body = post(fullTok, key1, room)
		checkProblem(st, h, body, http.StatusForbidden, "forbidden")
	}
	st, h, body = get(fullTok, location)
	checkProblem(st, h, body, http.StatusNotFound, "not_found")
	_, err = pool.Exec(ctx, "UPDATE office_staff SET rooms = '{R1,R2}' WHERE customer_id = $1", accountID)
	check(t, err)
	st, h, body = get(fullTok, location)
	if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("Keycloak GET after restore HTTP %d: %s", st, string(body))
	}
	st, h, body = post(fullTok, key1, "R1")
	var replayed struct {
		ID string `json:"id"`
	}
	if st != http.StatusCreated || json.Unmarshal(body, &replayed) != nil || replayed.ID != resID || h.Get("Location") != "/v1/reservations/"+resID {
		t.Fatalf("restored replay HTTP %d %s (loc=%q), want %s", st, string(body), h.Get("Location"), resID)
	}
	st, h, body = post(fullTok, key1, "R2")
	checkProblem(st, h, body, http.StatusUnprocessableEntity, "idempotency_payload_mismatch")

	k.api(t, "POST", "/p16/users/"+dr.userID+"/logout", object{}, nil)
	st, h, body = post(fullTok, key1, "R1")
	checkProblem(st, h, body, http.StatusUnauthorized, "unauthorized")
	if h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("missing Bearer challenge after Keycloak logout: %q", h.Get("WWW-Authenticate"))
	}
	st, h, body = get(fullTok, location)
	checkProblem(st, h, body, http.StatusUnauthorized, "unauthorized")
	if h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("missing Bearer challenge on GET after Keycloak logout: %q", h.Get("WWW-Authenticate"))
	}

	freshTok := userLogin("booking.read booking.write")
	k.api(t, "PUT", "/p16/users/"+dr.userID, object{"enabled": false}, nil)
	st, h, body = post(freshTok, key1, "R1")
	checkProblem(st, h, body, http.StatusUnauthorized, "unauthorized")

	var count int
	check(t, pool.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&count))
	if count != 1 {
		t.Fatalf("got %d reservations, want 1", count)
	}

	rpcLogs := rpcProc.stop(t)
	portalLogs := portalProc.stop(t)
	for _, secret := range []string{dr.portalSecret, dr.webSecret, fullTok, freshTok, goodDelegTok, resID, key1} {
		if strings.Contains(rpcLogs, secret) || strings.Contains(portalLogs, secret) {
			t.Fatalf("Keycloak delegation logs exposed private marker")
		}
	}
}
