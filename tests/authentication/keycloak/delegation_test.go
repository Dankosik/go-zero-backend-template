//go:build keycloak

package keycloak_test

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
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
	identitytest "example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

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
	slog.SetDefault(local.NewLogger(os.Stdout))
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

	server, closeResources, err := bookingrpc.NewServer(ctx, bookingrpc.ServerConfig{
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
		},
	}, trust, pool)
	check(t, err)
	defer closeResources()
	defer server.Stop()
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	check(t, server.Serve(runCtx))
}

func serveKCPortal(t *testing.T) {
	t.Helper()
	slog.SetDefault(local.NewLogger(os.Stdout))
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
	runCtx, stop := signal.NotifyContext(t.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	check(t, server.Serve(runCtx))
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

type delegationEnv struct {
	pool       *pgxpool.Pool
	k          *realm
	dr         delegationRealm
	dir        string
	rpcAddr    string
	portalAddr string
	client     *http.Client
}

func (e *delegationEnv) dialRPC(t *testing.T, role string) *grpc.ClientConn {
	t.Helper()
	c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
	files := peer.TLS{
		CAFile:   filepath.Join(e.dir, "ca.pem"),
		CertFile: filepath.Join(e.dir, role+".pem"),
		KeyFile:  filepath.Join(e.dir, role+".key"),
	}
	conn, err := rpcclient.ConnectTLS("booking", c, rpcclient.Target{Target: e.rpcAddr, TimeoutMillis: 2500}, files, "server.test")
	check(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func (e *delegationEnv) userLogin(t *testing.T, scope string) string {
	t.Helper()
	st, body := tokenForm(t, e.k, e.dr.issuer, url.Values{
		"grant_type":    {"password"},
		"client_id":     {"booking-web"},
		"client_secret": {e.dr.webSecret},
		"username":      {"alex"},
		"password":      {e.k.password},
		"scope":         {scope},
	})
	tok, _ := body["access_token"].(string)
	if st != http.StatusOK || tok == "" {
		t.Fatalf("Keycloak user login HTTP %d: %v", st, body["error"])
	}
	return tok
}

func (e *delegationEnv) exchangeToken(t *testing.T, subjectToken, audience, scope string) string {
	t.Helper()
	st, body := tokenForm(t, e.k, e.dr.issuer, url.Values{
		"grant_type":           {"urn:ietf:params:oauth:grant-type:token-exchange"},
		"client_id":            {"booking-portal"},
		"client_secret":        {e.dr.portalSecret},
		"subject_token":        {subjectToken},
		"subject_token_type":   {"urn:ietf:params:oauth:token-type:access_token"},
		"requested_token_type": {"urn:ietf:params:oauth:token-type:access_token"},
		"audience":             {audience},
		"scope":                {scope},
	})
	tok, _ := body["access_token"].(string)
	if st != http.StatusOK || tok == "" {
		t.Fatalf("Keycloak exchange for %s HTTP %d: %v", audience, st, body["error"])
	}
	return tok
}

func (e *delegationEnv) postReservation(t *testing.T, tok, key, room string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+e.portalAddr+"/v1/reservations", strings.NewReader(`{"room":"`+room+`"}`))
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	resp, err := e.client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, resp.Header, raw
}

func (e *delegationEnv) getReservation(t *testing.T, tok, path string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+e.portalAddr+path, http.NoBody)
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := e.client.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, resp.Header, raw
}

func checkDelegationProblem(t *testing.T, st int, h http.Header, body []byte, wantStatus int, wantCode string) {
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

func (e *delegationEnv) testCreateAndRead(t *testing.T, fullTok, readTok, key1 string) (string, string) {
	t.Helper()
	st, h, body := e.postReservation(t, fullTok, key1, "R1")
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
		st, h, body = e.getReservation(t, tok, location)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" ||
			json.Unmarshal(body, &got) != nil || got.ID != resID || got.Room != "R1" {
			t.Fatalf("Keycloak GET Location HTTP %d %s", st, string(body))
		}
	}
	return resID, location
}

func (e *delegationEnv) testTokenExchangeBoundaries(t *testing.T, fullTok string) string {
	t.Helper()
	ctx := t.Context()
	rpcReq := &bookingv1.CreateReservationRequest{RequestKey: new(uuid.New().String()), Room: new("R2")}

	otherAudTok := e.exchangeToken(t, fullTok, "other-rpc", "booking.read booking.write aud-other-rpc")
	if _, err := bookingv1.NewBookingServiceClient(e.dialRPC(t, "portal.test")).CreateReservation(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+otherAudTok)), rpcReq); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong audience token returned %v, want Unauthenticated", err)
	}

	goodDelegTok := e.exchangeToken(t, fullTok, "booking-rpc", "booking.read booking.write aud-booking-rpc")
	if _, err := bookingv1.NewBookingServiceClient(e.dialRPC(t, "other.test")).CreateReservation(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+goodDelegTok)), rpcReq); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("mismatched peer replaying real Keycloak delegated token returned %v, want Unauthenticated", err)
	}

	st, svcResp := tokenForm(t, e.k, e.dr.issuer, url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {"svc-caller"},
		"client_secret": {e.dr.svcSecret},
	})
	svcTok, _ := svcResp["access_token"].(string)
	if st != http.StatusOK || svcTok == "" {
		t.Fatalf("client_credentials login HTTP %d: %v", st, svcResp["error"])
	}
	svcDelegTok := e.exchangeToken(t, svcTok, "booking-rpc", "booking.read booking.write aud-booking-rpc")
	if _, err := bookingv1.NewBookingServiceClient(e.dialRPC(t, "portal.test")).CreateReservation(
		metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+svcDelegTok)), rpcReq); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("service-account exchanged token without sid returned %v, want Unauthenticated", err)
	}
	return goodDelegTok
}

func (e *delegationEnv) testUserLogoutAndDisableRevocation(t *testing.T, fullTok, key1, location string) string {
	t.Helper()
	e.k.api(t, "POST", "/p16/users/"+e.dr.userID+"/logout", object{}, nil)
	st, h, body := e.postReservation(t, fullTok, key1, "R1")
	checkDelegationProblem(t, st, h, body, http.StatusUnauthorized, "unauthorized")
	if h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("missing Bearer challenge after Keycloak logout: %q", h.Get("WWW-Authenticate"))
	}
	st, h, body = e.getReservation(t, fullTok, location)
	checkDelegationProblem(t, st, h, body, http.StatusUnauthorized, "unauthorized")
	if h.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("missing Bearer challenge on GET after Keycloak logout: %q", h.Get("WWW-Authenticate"))
	}

	freshTok := e.userLogin(t, "booking.read booking.write")
	e.k.api(t, "PUT", "/p16/users/"+e.dr.userID, object{"enabled": false}, nil)
	st, h, body = e.postReservation(t, freshTok, key1, "R1")
	checkDelegationProblem(t, st, h, body, http.StatusUnauthorized, "unauthorized")
	return freshTok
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

	dsn := cmp.Or(os.Getenv("KEYCLOAK_DATABASE_URL"), os.Getenv("DATABASE_URL"))
	if dsn == "" {
		t.Fatal("set KEYCLOAK_DATABASE_URL or DATABASE_URL for a disposable database")
	}
	ctx := t.Context()
	pool := identitytest.Pool(t, dsn)
	identitytest.Apply(t, pool, "examples/booking/schema/migrations/00001_booking.sql")
	schema := pool.Config().ConnConfig.RuntimeParams["search_path"]

	k := start(t, http.NotFoundHandler())
	dr := provisionDelegationRealm(t, k)

	var accountID uuid.UUID
	check(t, pool.QueryRow(ctx, "INSERT INTO customers (issuer, subject) VALUES ($1, $2) RETURNING account_id",
		dr.issuer, dr.userID).Scan(&accountID))
	_, err := pool.Exec(ctx, "INSERT INTO office_staff (customer_id, office, rooms, manages) VALUES ($1, 'west', '{R1,R2}', '{}')", accountID)
	check(t, err)

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "other.test"))
	check(t, os.WriteFile(filepath.Join(dir, "oidc-ca.pem"),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: k.TLS.Certificates[0].Certificate[0]}), 0o600))

	startChild := func(env ...string) *probe.Process {
		return probe.StartProcess(t, probe.ProcessConfig{
			Env:       append(os.Environ(), env...),
			WaitDelay: 6 * time.Second,
		}, os.Args[0], "-test.run=^TestKeycloakDelegation$")
	}

	rpcAddr := kcFreeAddr(t)
	rpcProc := startChild(
		"TEST_KC_ROLE=booking",
		"TEST_KC_LISTEN="+rpcAddr,
		"TEST_KC_DIR="+dir,
		"TEST_KC_DSN="+dsn,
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
		select {
		case <-rpcProc.Done():
			return struct{}{}, backoff.Permanent(errors.New("booking RPC child exited before ready"))
		case <-portalProc.Done():
			return struct{}{}, backoff.Permanent(errors.New("portal child exited before ready"))
		default:
		}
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
		t.Fatalf("Keycloak delegation portal did not become ready: %v", err)
	}

	env := &delegationEnv{
		pool:       pool,
		k:          k,
		dr:         dr,
		dir:        dir,
		rpcAddr:    rpcAddr,
		portalAddr: portalAddr,
		client:     httpsClient,
	}

	fullTok := env.userLogin(t, "booking.read booking.write")
	readTok := env.userLogin(t, "booking.read")
	key1 := uuid.New().String()

	resID, location := env.testCreateAndRead(t, fullTok, readTok, key1)
	goodDelegTok := env.testTokenExchangeBoundaries(t, fullTok)
	freshTok := env.testUserLogoutAndDisableRevocation(t, fullTok, key1, location)

	var count int
	check(t, pool.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&count))
	if count != 1 {
		t.Fatalf("got %d reservations, want 1", count)
	}

	rpcErr := rpcProc.Stop()
	portalErr := portalProc.Stop()
	rpcLogs := rpcProc.Output()
	portalLogs := portalProc.Output()
	for _, secret := range []string{dr.portalSecret, dr.webSecret, fullTok, freshTok, goodDelegTok, resID, key1} {
		if strings.Contains(rpcLogs, secret) || strings.Contains(portalLogs, secret) {
			t.Fatalf("Keycloak delegation logs exposed private marker")
		}
	}
	if rpcErr != nil {
		t.Fatalf("booking RPC child exited with error: %v\n%s", rpcErr, rpcLogs)
	}
	if portalErr != nil {
		t.Fatalf("portal child exited with error: %v\n%s", portalErr, portalLogs)
	}
}
