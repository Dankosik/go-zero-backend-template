//go:build integration

package booking_test

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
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
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/tlsroots"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/probe"
)

const bookingPortalSecret = "booking-portal-secret-canary"

type bookingDelegationEnv struct {
	owner         *pgxpool.Pool
	provider      *identitytest.Provider
	role          string
	dir           string
	rpcAddr       string
	portalAddr    string
	rpcProc       *probe.Process
	portalProc    *probe.Process
	httpsClient   *http.Client
	empToken      string
	managerToken  string
	readOnlyToken string
	visitorToken  string
	inactiveToken string
	resID         string
}

func bookingFreeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func loadBookingTrust(t *testing.T, issuerURL, caFile string) *identity.Trust {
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

func waitBookingReady(t *testing.T, client *http.Client, addr string, rpc, portal *probe.Process) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	pending := errors.New("not ready")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
		if _, exited := rpc.ExitCode(); exited {
			return struct{}{}, backoff.Permanent(errors.New("booking RPC exited during startup"))
		}
		if _, exited := portal.ExitCode(); exited {
			return struct{}{}, backoff.Permanent(errors.New("booking portal exited during startup"))
		}
		req, err := http.NewRequestWithContext(waitCtx, http.MethodGet, "https://"+addr+"/readyz", http.NoBody)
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
	}, backoff.WithBackOff(backoff.NewConstantBackOff(50*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("booking portal %s did not become ready: %v", addr, err)
	}
}

func serveBookingRPCChild(t *testing.T) {
	t.Helper()
	slog.SetDefault(local.NewLogger(os.Stdout))
	dir := os.Getenv("TEST_BKG_DIR")
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_BKG_DSN"))
	check(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = os.Getenv("TEST_BKG_SCHEMA")
	cfg.ConnConfig.RuntimeParams["role"] = os.Getenv("TEST_BKG_DB_ROLE")
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	defer pool.Close()

	trust := loadBookingTrust(t, os.Getenv("TEST_BKG_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()

	server, closeResources, err := bookingrpc.NewServer(ctx, bookingrpc.ServerConfig{
		Server: local.Server{
			ListenOn: os.Getenv("TEST_BKG_LISTEN"), TimeoutMillis: 2500,
			MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 5000,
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
			"probe.test": {
				Methods: map[string]delegation.Grant{
					health.Health_Check_FullMethodName: delegation.ServiceOnly,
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

func serveBookingPortalChild(t *testing.T) {
	t.Helper()
	slog.SetDefault(local.NewLogger(os.Stdout))
	dir := os.Getenv("TEST_BKG_DIR")
	trust := loadBookingTrust(t, os.Getenv("TEST_BKG_ISSUER"), filepath.Join(dir, "oidc-ca.pem"))
	defer trust.Close()

	srvCfg := local.Server{
		ListenOn: os.Getenv("TEST_BKG_LISTEN"), TimeoutMillis: 3000,
		MaxBytes: 4096, MaxConcurrent: 8, ShutdownWaitMillis: 6000,
	}
	conn, err := rpcclient.ConnectTLS("booking",
		rpcclient.Caller{ListenOn: srvCfg.ListenOn, TimeoutMillis: srvCfg.TimeoutMillis, MaxBytes: srvCfg.MaxBytes},
		rpcclient.Target{Target: os.Getenv("TEST_BKG_TARGET"), TimeoutMillis: 2000},
		peer.TLS{
			CAFile:   filepath.Join(dir, "ca.pem"),
			CertFile: filepath.Join(dir, "portal.test.pem"),
			KeyFile:  filepath.Join(dir, "portal.test.key"),
		}, "server.test")
	check(t, err)
	defer conn.Close()

	ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
		ClientID: "booking-portal", ClientSecret: bookingPortalSecret, Timeout: 800 * time.Millisecond, MaxBytes: 64 << 10,
		Targets: map[string]delegation.Target{"booking": {Audience: "booking-rpc"}},
	})
	check(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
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

func newBookingDelegationEnv(t *testing.T) *bookingDelegationEnv {
	t.Helper()
	dsn := setupDatabase(t)
	ctx := t.Context()
	owner := identitytest.Pool(t, dsn)
	identitytest.Apply(t, owner, "examples/booking/schema/migrations/00001_booking.sql")

	provider := identitytest.New(t, "booking-web", "booking-portal", "booking.read booking.write")
	provider.EnableTokenExchange("booking-portal", bookingPortalSecret, 90*time.Second, "booking-rpc")

	_, err := owner.Exec(ctx, `WITH people AS (
		INSERT INTO customers (issuer, subject)
		SELECT $1, name FROM unnest('{employee,manager,visitor,inactive}'::text[]) name
		RETURNING account_id, subject
	) INSERT INTO office_staff (customer_id, office, rooms, manages)
		SELECT account_id, office, rooms, manages FROM people JOIN (VALUES
			('employee', 'west', '{R1,R2}'::text[], '{}'::text[]),
			('manager', 'west', '{R2}', '{R1}'),
			('visitor', 'east', '{R3}', '{R1}')
		) grants(subject, office, rooms, manages) USING (subject)`, provider.Issuer)
	check(t, err)

	schema := owner.Config().ConnConfig.RuntimeParams["search_path"]
	role := "booking_rpc_" + schema
	_, err = owner.Exec(ctx, "CREATE ROLE "+role+"; GRANT USAGE ON SCHEMA "+schema+" TO "+role+
		"; GRANT SELECT ON customers, office_staff, reservations TO "+role+
		"; GRANT UPDATE(lock_anchor) ON office_staff TO "+role+
		"; GRANT INSERT ON reservations TO "+role)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		_, err := owner.Exec(cleanCtx, "DROP OWNED BY "+role+"; DROP ROLE "+role)
		check(t, err)
	})

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "probe.test"))
	check(t, os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0o600))

	startChild := func(env ...string) *probe.Process {
		t.Helper()
		return probe.StartProcess(t, probe.ProcessConfig{
			Env:       append(os.Environ(), env...),
			WaitDelay: 6 * time.Second,
		}, os.Args[0], "-test.run=^TestBookingDelegation$")
	}

	rpcAddr := bookingFreeAddr(t)
	rpcProc := startChild(
		"TEST_BKG_ROLE=booking",
		"TEST_BKG_LISTEN="+rpcAddr,
		"TEST_BKG_DIR="+dir,
		"TEST_BKG_DSN="+dsn,
		"TEST_BKG_SCHEMA="+schema,
		"TEST_BKG_DB_ROLE="+role,
		"TEST_BKG_ISSUER="+provider.Issuer,
	)

	portalAddr := bookingFreeAddr(t)
	portalProc := startChild(
		"TEST_BKG_ROLE=portal",
		"TEST_BKG_LISTEN="+portalAddr,
		"TEST_BKG_TARGET="+rpcAddr,
		"TEST_BKG_DIR="+dir,
		"TEST_BKG_ISSUER="+provider.Issuer,
	)

	roots, err := tlsroots.LoadFile(filepath.Join(dir, "ca.pem"))
	check(t, err)
	httpsClient := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "server.test", MinVersion: tls.VersionTLS13}},
	}
	t.Cleanup(httpsClient.CloseIdleConnections)

	waitBookingReady(t, httpsClient, portalAddr, rpcProc, portalProc)

	return &bookingDelegationEnv{
		owner:         owner,
		provider:      provider,
		role:          role,
		dir:           dir,
		rpcAddr:       rpcAddr,
		portalAddr:    portalAddr,
		rpcProc:       rpcProc,
		portalProc:    portalProc,
		httpsClient:   httpsClient,
		empToken:      provider.Access(t, "employee", "sess-b1", "booking-portal"),
		managerToken:  provider.SignAccess(t, map[string]any{"sub": "manager", "sid": "sess-m1", "aud": "booking-portal", "scope": "booking.read"}),
		readOnlyToken: provider.SignAccess(t, map[string]any{"sub": "employee", "sid": "sess-ro", "aud": "booking-portal", "scope": "booking.read"}),
		visitorToken:  provider.Access(t, "visitor", "sess-v1", "booking-portal"),
		inactiveToken: provider.Access(t, "inactive", "sess-i1", "booking-portal"),
	}
}

func (e *bookingDelegationEnv) dialRPC(t *testing.T, clientRole string) *grpc.ClientConn {
	t.Helper()
	c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
	files := peer.TLS{
		CAFile:   filepath.Join(e.dir, "ca.pem"),
		CertFile: filepath.Join(e.dir, clientRole+".pem"),
		KeyFile:  filepath.Join(e.dir, clientRole+".key"),
	}
	conn, err := rpcclient.ConnectTLS("booking", c, rpcclient.Target{Target: e.rpcAddr, TimeoutMillis: 2000}, files, "server.test")
	check(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func (e *bookingDelegationEnv) postTo(t *testing.T, token, path, key, room string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://"+e.portalAddr+path, strings.NewReader(`{"room":"`+room+`"}`))
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	resp, err := e.httpsClient.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, resp.Header, raw
}

func (e *bookingDelegationEnv) post(t *testing.T, token, key, room string) (int, http.Header, []byte) {
	t.Helper()
	return e.postTo(t, token, reservations, key, room)
}

func (e *bookingDelegationEnv) get(t *testing.T, token, path string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+e.portalAddr+path, http.NoBody)
	check(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := e.httpsClient.Do(req)
	check(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	check(t, err)
	return resp.StatusCode, resp.Header, raw
}

func (e *bookingDelegationEnv) delegatedWriteCtx(t *testing.T) context.Context {
	t.Helper()
	tok := e.provider.SignAccess(t, map[string]any{
		"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
		"client_id": "booking-portal", "azp": "booking-portal", "scope": "booking.read booking.write",
	})
	return metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+tok))
}

func checkDelegatedProblem(t *testing.T, st int, h http.Header, body []byte, wantStatus int, wantCode string, hidden ...string) {
	t.Helper()
	var p struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if st != wantStatus || json.Unmarshal(body, &p) != nil || p.Status != wantStatus || p.Code != wantCode ||
		h.Get("Cache-Control") != "no-store" || h.Get("Content-Type") != "application/problem+json" || h.Get("Location") != "" {
		t.Fatalf("got HTTP %d %s (loc=%q), want %d %s", st, string(body), h.Get("Location"), wantStatus, wantCode)
	}
	for _, s := range hidden {
		if s != "" && (strings.Contains(string(body), s) || strings.Contains(h.Get("Location"), s)) {
			t.Fatalf("response exposed %q", s)
		}
	}
}

func stopChildCleanly(t *testing.T, p *probe.Process, label string) string {
	t.Helper()
	if err := p.Stop(); err != nil {
		t.Fatalf("%s exited with error: %v\n%s", label, err, p.Output())
	}
	return p.Output()
}

func (e *bookingDelegationEnv) testDelegationScopes(t *testing.T) {
	ctx := t.Context()
	rpcReq := &bookingv1.CreateReservationRequest{RequestKey: new(requestKey), Room: new("R1")}
	portalRPC := bookingv1.NewBookingServiceClient(e.dialRPC(t, "portal.test"))
	for _, scope := range []string{"booking.read", "booking.write"} {
		tok := e.provider.SignAccess(t, map[string]any{
			"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
			"client_id": "booking-portal", "azp": "booking-portal", "scope": scope,
		})
		if _, err := portalRPC.CreateReservation(
			metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+tok)), rpcReq,
		); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("delegated token with scope %q returned %v, want PermissionDenied", scope, err)
		}
	}
	var rows int
	check(t, e.owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&rows))
	if rows != 0 {
		t.Fatalf("missing-scope delegated RPC persisted %d rows", rows)
	}
}

func (e *bookingDelegationEnv) testPolicyAndRevocation(t *testing.T) {
	ctx := t.Context()
	beforeExchanges := e.provider.TokenExchanges()
	st, h, body := e.post(t, e.readOnlyToken, requestKey, "R1")
	checkDelegatedProblem(t, st, h, body, http.StatusForbidden, "forbidden")
	st, h, body = e.postTo(t, e.readOnlyToken, reservations+"?room=R2", requestKey, "R1")
	checkDelegatedProblem(t, st, h, body, http.StatusForbidden, "forbidden")
	if e.provider.TokenExchanges() != beforeExchanges {
		t.Fatal("read-only scope contacted token exchange")
	}

	st, h, body = e.postTo(t, e.empToken, reservations+"?room=R2", requestKey, "R1")
	var rows int
	check(t, e.owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&rows))
	if exchanges := e.provider.TokenExchanges() - beforeExchanges; rows != 0 || exchanges != 0 {
		t.Fatalf("POST with query returned HTTP %d, created %d reservations and exchanged %d tokens", st, rows, exchanges)
	}
	checkDelegatedProblem(t, st, h, body, http.StatusBadRequest, "invalid_request")

	st, h, body = e.post(t, e.empToken, requestKey, "R1")
	if exchanges := e.provider.TokenExchanges() - beforeExchanges; st != http.StatusCreated || h.Get("Cache-Control") != "no-store" || exchanges != 1 {
		t.Fatalf("delegated reserve exchanged %d tokens, returned HTTP %d: %s", exchanges, st, string(body))
	}
	var created struct {
		ID uuid.UUID `json:"id"`
	}
	check(t, json.Unmarshal(body, &created))
	location := h.Get("Location")
	if created.ID == uuid.Nil() || location != reservations+"/"+created.ID.String() {
		t.Fatalf("unexpected created response: %+v loc=%q", created, location)
	}
	e.resID = created.ID.String()

	for _, tok := range []string{e.empToken, e.readOnlyToken, e.managerToken} {
		st, h, body = e.get(t, tok, location)
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" ||
			json.Unmarshal(body, &got) != nil || got.ID != e.resID || got.Room != "R1" {
			t.Fatalf("GET Location HTTP %d %s", st, string(body))
		}
	}
	st, h, body = e.get(t, e.visitorToken, location)
	checkDelegatedProblem(t, st, h, body, http.StatusNotFound, "not_found", e.resID, "R1")

	st, h, body = e.post(t, e.empToken, uuid.New().String(), "R1")
	checkDelegatedProblem(t, st, h, body, http.StatusConflict, "conflict", e.resID, "R1")

	st, h, body = e.post(t, e.visitorToken, requestKey, "R1")
	checkDelegatedProblem(t, st, h, body, http.StatusForbidden, "forbidden", e.resID, "R1")
	st, h, body = e.post(t, e.inactiveToken, requestKey, "R1")
	checkDelegatedProblem(t, st, h, body, http.StatusForbidden, "forbidden", e.resID, "R1")

	_, err := e.owner.Exec(ctx, `UPDATE office_staff SET rooms = '{R2}'
		WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `UPDATE office_staff SET rooms = '{R1,R2}'
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	for _, room := range []string{"R1", "R2"} {
		st, h, body = e.post(t, e.empToken, requestKey, room)
		checkDelegatedProblem(t, st, h, body, http.StatusForbidden, "forbidden", e.resID, "R1")
	}
	st, h, body = e.get(t, e.empToken, location)
	checkDelegatedProblem(t, st, h, body, http.StatusNotFound, "not_found", e.resID, "R1")

	_, err = e.owner.Exec(ctx, `UPDATE office_staff SET rooms = '{R1,R2}'
		WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
	check(t, err)
	st, h, body = e.get(t, e.empToken, location)
	if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("GET after room restore HTTP %d: %s", st, string(body))
	}
	_, err = e.owner.Exec(ctx, "REVOKE INSERT ON reservations FROM "+e.role)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, "GRANT INSERT ON reservations TO "+e.role); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})

	probe := e.dialRPC(t, "probe.test")
	if rpcclient.Ready(ctx, probe) {
		t.Fatal("booking RPC reported ready without reservation INSERT")
	}
	st, h, body = e.post(t, e.empToken, requestKey, "R1")
	var replayed struct {
		ID string `json:"id"`
	}
	if st != http.StatusCreated || json.Unmarshal(body, &replayed) != nil || replayed.ID != e.resID || h.Get("Location") != reservations+"/"+e.resID {
		t.Fatalf("replay recovery returned HTTP %d %s (loc=%q), want %s", st, string(body), h.Get("Location"), e.resID)
	}
	st, h, body = e.post(t, e.empToken, requestKey, "R2")
	checkDelegatedProblem(t, st, h, body, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", e.resID, "R1")
	_, err = e.owner.Exec(ctx, "GRANT INSERT ON reservations TO "+e.role)
	check(t, err)
	if !rpcclient.Ready(ctx, probe) {
		t.Fatal("booking RPC did not recover after restoring reservation INSERT")
	}
}

func (e *bookingDelegationEnv) testErrorTranslationAndCommitUnknown(t *testing.T) {
	ctx := t.Context()
	_, err := e.owner.Exec(ctx, `CREATE FUNCTION fail_bkg_57014() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		RAISE EXCEPTION 'canceling statement due to statement timeout' USING ERRCODE = '57014';
	END $$;
	CREATE TRIGGER trg_fail_bkg_57014 BEFORE INSERT ON reservations
	FOR EACH ROW EXECUTE FUNCTION fail_bkg_57014()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `DROP TRIGGER IF EXISTS trg_fail_bkg_57014 ON reservations; DROP FUNCTION IF EXISTS fail_bkg_57014()`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	st, h, body := e.post(t, e.empToken, uuid.New().String(), "R2")
	checkDelegatedProblem(t, st, h, body, http.StatusGatewayTimeout, "timeout", e.resID, "R1")
	_, err = e.owner.Exec(ctx, `DROP TRIGGER trg_fail_bkg_57014 ON reservations; DROP FUNCTION fail_bkg_57014()`)
	check(t, err)

	portalRPC := bookingv1.NewBookingServiceClient(e.dialRPC(t, "portal.test"))

	_, err = e.owner.Exec(ctx, `CREATE FUNCTION fail_bkg_unclassified() RETURNS trigger LANGUAGE plpgsql AS $$
	BEGIN
		RAISE EXCEPTION 'unclassified trigger failure' USING ERRCODE = '23514';
	END $$;
	CREATE TRIGGER trg_fail_bkg_unclassified BEFORE INSERT ON reservations
	FOR EACH ROW EXECUTE FUNCTION fail_bkg_unclassified()`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `DROP TRIGGER IF EXISTS trg_fail_bkg_unclassified ON reservations; DROP FUNCTION IF EXISTS fail_bkg_unclassified()`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	var unclassifiedTrailer metadata.MD
	rejectedKey := uuid.New().String()
	_, unclassifiedErr := portalRPC.CreateReservation(e.delegatedWriteCtx(t), &bookingv1.CreateReservationRequest{
		RequestKey: new(rejectedKey),
		Room:       new("R2"),
	}, grpc.Trailer(&unclassifiedTrailer))
	if status.Code(unclassifiedErr) != codes.Internal || !peer.Uncommitted(unclassifiedTrailer) {
		t.Fatalf("before-insert rejection = %v trailer=%v, want Internal with uncommitted", unclassifiedErr, unclassifiedTrailer)
	}
	st, h, body = e.post(t, e.empToken, rejectedKey, "R2")
	checkDelegatedProblem(t, st, h, body, http.StatusInternalServerError, "internal", e.resID, "R1", rejectedKey, "unclassified trigger failure")
	var absent bool
	check(t, e.owner.QueryRow(ctx, "SELECT NOT EXISTS(SELECT FROM reservations WHERE request_key=$1)", rejectedKey).Scan(&absent))
	if !absent {
		t.Fatal("uncommitted trailer contradicted a persisted reservation")
	}
	_, err = e.owner.Exec(ctx, `DROP TRIGGER trg_fail_bkg_unclassified ON reservations; DROP FUNCTION fail_bkg_unclassified()`)
	check(t, err)

	_, err = e.owner.Exec(ctx, `ALTER TABLE reservations ALTER CONSTRAINT
		reservations_customer_id_fkey DEFERRABLE INITIALLY DEFERRED`)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, `ALTER TABLE reservations ALTER CONSTRAINT
			reservations_customer_id_fkey NOT DEFERRABLE`); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	holdTx, err := e.owner.Begin(ctx)
	check(t, err)
	defer func() { _ = postgres.Rollback(ctx, holdTx) }()
	_, err = holdTx.Exec(ctx, "SELECT FROM customers WHERE subject = 'employee' FOR UPDATE")
	check(t, err)
	var commitTrailer metadata.MD
	_, commitErr := portalRPC.CreateReservation(e.delegatedWriteCtx(t), &bookingv1.CreateReservationRequest{
		RequestKey: new(uuid.New().String()),
		Room:       new("R2"),
	}, grpc.Trailer(&commitTrailer))
	if status.Code(commitErr) != codes.Internal || peer.Uncommitted(commitTrailer) {
		t.Fatalf("commit-unknown RPC = %v trailer=%v, want Internal without uncommitted", commitErr, commitTrailer)
	}
	st, h, body = e.post(t, e.empToken, uuid.New().String(), "R2")
	checkDelegatedProblem(t, st, h, body, http.StatusInternalServerError, "outcome_unknown", e.resID, "R1")
	check(t, holdTx.Rollback(ctx))
	_, err = e.owner.Exec(ctx, `ALTER TABLE reservations ALTER CONSTRAINT
		reservations_customer_id_fkey NOT DEFERRABLE`)
	check(t, err)

	var count int
	check(t, e.owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&count))
	if count != 1 {
		t.Fatalf("got %d reservations, want 1", count)
	}
}

func (e *bookingDelegationEnv) testReadinessAndShutdownLogs(t *testing.T) {
	ctx := t.Context()
	_, err := e.owner.Exec(ctx, "REVOKE UPDATE (lock_anchor) ON office_staff FROM "+e.role)
	check(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := cleanupContext(t)
		defer cancel()
		if _, err := e.owner.Exec(cleanCtx, "GRANT UPDATE (lock_anchor) ON office_staff TO "+e.role); err != nil {
			t.Errorf("restore test database: %v", err)
		}
	})
	if rpcclient.Ready(ctx, e.dialRPC(t, "probe.test")) {
		t.Fatal("booking RPC reported ready without lock_anchor UPDATE grant")
	}
	_, err = e.owner.Exec(ctx, "GRANT UPDATE (lock_anchor) ON office_staff TO "+e.role)
	check(t, err)
	if !rpcclient.Ready(ctx, e.dialRPC(t, "probe.test")) {
		t.Fatal("booking RPC did not recover readiness")
	}

	rpcLogs := stopChildCleanly(t, e.rpcProc, "booking rpc")
	portalLogs := stopChildCleanly(t, e.portalProc, "booking portal")
	for _, secret := range []string{bookingPortalSecret, e.empToken, e.visitorToken, e.inactiveToken, e.resID, requestKey} {
		if secret != "" && (strings.Contains(rpcLogs, secret) || strings.Contains(portalLogs, secret)) {
			t.Fatalf("logs exposed private marker %q", secret)
		}
	}
	if !strings.Contains(rpcLogs, `"msg":"rpc"`) || !strings.Contains(rpcLogs, `"code":"PermissionDenied"`) {
		t.Fatalf("missing expected RPC denial logs in booking RPC logs:\n%s", rpcLogs)
	}
}

func TestBookingDelegation(t *testing.T) {
	switch os.Getenv("TEST_BKG_ROLE") {
	case "booking":
		serveBookingRPCChild(t)
		return
	case "portal":
		serveBookingPortalChild(t)
		return
	}

	env := newBookingDelegationEnv(t)
	env.testDelegationScopes(t)
	env.testPolicyAndRevocation(t)
	env.testErrorTranslationAndCommitUnknown(t)
	env.testReadinessAndShutdownLogs(t)
}
