//go:build integration

package booking_test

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
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
)

const bookingPortalSecret = "booking-portal-secret-canary"

type bookingChild struct {
	cmd  *exec.Cmd
	logs bytes.Buffer
}

func (p *bookingChild) stop(t *testing.T) string {
	t.Helper()
	if p.cmd == nil || p.cmd.Process == nil {
		return p.logs.String()
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	guard := time.AfterFunc(6*time.Second, func() { _ = p.cmd.Process.Kill() })
	defer guard.Stop()
	err := p.cmd.Wait()
	p.cmd = nil
	if err != nil {
		t.Fatalf("child process exited with error: %v\n%s", err, p.logs.String())
	}
	return p.logs.String()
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

func waitBookingReady(t *testing.T, client *http.Client, addr string) {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	pending := errors.New("not ready")
	if _, err := backoff.Retry(waitCtx, func() (struct{}, error) {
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

	maxConcurrent := 8
	if raw := os.Getenv("TEST_BKG_MAX_CONCURRENT"); raw != "" {
		n, err := strconv.Atoi(raw)
		check(t, err)
		maxConcurrent = n
	}

	server, err := bookingrpc.NewServer(ctx, bookingrpc.ServerConfig{
		Server: local.Server{
			ListenOn: os.Getenv("TEST_BKG_LISTEN"), TimeoutMillis: 2500,
			MaxBytes: 4096, MaxConcurrent: maxConcurrent, ShutdownWaitMillis: 5000,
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

func serveBookingPortalChild(t *testing.T) {
	t.Helper()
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
	defer server.Routes.Stop()
	check(t, server.Serve(t.Context()))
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

	setupDatabase(t)
	ctx := t.Context()
	owner := identitytest.Pool(t)
	identitytest.Apply(t, owner, "examples/booking/migrations/00001_booking.sql")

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
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := owner.Exec(c, "DROP OWNED BY "+role+"; DROP ROLE "+role)
		check(t, err)
	})

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "probe.test", "other.test", "stranger.test"))
	check(t, os.WriteFile(filepath.Join(dir, "oidc-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0o600))

	startChild := func(env ...string) *bookingChild {
		p := &bookingChild{cmd: exec.Command(os.Args[0], "-test.run=^TestBookingDelegation$")}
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

	rpcAddr := bookingFreeAddr(t)
	rpcProc := startChild(
		"TEST_BKG_ROLE=booking",
		"TEST_BKG_LISTEN="+rpcAddr,
		"TEST_BKG_DIR="+dir,
		"TEST_BKG_DSN="+os.Getenv("P15_DATABASE_URL"),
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
	defer httpsClient.CloseIdleConnections()

	waitBookingReady(t, httpsClient, portalAddr)

	dialRPC := func(clientRole string) *grpc.ClientConn {
		t.Helper()
		c := rpcclient.Caller{ListenOn: "127.0.0.2:8080", TimeoutMillis: 4000, MaxBytes: 4096}
		files := peer.TLS{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, clientRole+".pem"), KeyFile: filepath.Join(dir, clientRole+".key")}
		conn, err := rpcclient.ConnectTLS("booking", c, rpcclient.Target{Target: rpcAddr, TimeoutMillis: 2000}, files, "server.test")
		check(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}

	postTo := func(addr, token, path, key, room string) (int, http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+path, strings.NewReader(`{"room":"`+room+`"}`))
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", `"`+key+`"`)
		resp, err := httpsClient.Do(req)
		check(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		return resp.StatusCode, resp.Header, raw
	}
	post := func(token, key, room string) (int, http.Header, []byte) {
		return postTo(portalAddr, token, reservations, key, room)
	}
	getFrom := func(addr, token, path string) (int, http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+path, http.NoBody)
		check(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := httpsClient.Do(req)
		check(t, err)
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		check(t, err)
		return resp.StatusCode, resp.Header, raw
	}
	get := func(token, path string) (int, http.Header, []byte) {
		return getFrom(portalAddr, token, path)
	}

	checkProblem := func(st int, h http.Header, body []byte, wantStatus int, wantCode string, hidden ...string) {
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

	empToken := provider.Access(t, "employee", "sess-b1", "booking-portal")
	managerToken := provider.SignAccess(t, map[string]any{"sub": "manager", "sid": "sess-m1", "aud": "booking-portal", "scope": "booking.read"})
	readOnlyToken := provider.SignAccess(t, map[string]any{"sub": "employee", "sid": "sess-ro", "aud": "booking-portal", "scope": "booking.read"})
	visitorToken := provider.Access(t, "visitor", "sess-v1", "booking-portal")
	inactiveToken := provider.Access(t, "inactive", "sess-i1", "booking-portal")

	t.Run("ServiceOnlyAndBadDelegation", func(t *testing.T) {
		probeConn := dialRPC("probe.test")
		if resp, err := health.NewHealthClient(probeConn).Check(ctx, &health.HealthCheckRequest{}); err != nil || resp.GetStatus() != health.HealthCheckResponse_SERVING {
			t.Fatalf("probe health failed: %v, %v", resp, err)
		}
		delegTok := provider.SignAccess(t, map[string]any{
			"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
			"client_id": "booking-portal", "azp": "booking-portal", "scope": "booking.read booking.write",
		})
		delegCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+delegTok))
		if _, err := health.NewHealthClient(dialRPC("portal.test")).Check(delegCtx, &health.HealthCheckRequest{}); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("ServiceOnly health accepted delegated token: %v", err)
		}
		rpcReq := &bookingv1.CreateReservationRequest{RequestKey: new(requestKey), Room: new("R1")}
		if _, err := bookingv1.NewBookingServiceClient(dialRPC("portal.test")).CreateReservation(ctx, rpcReq); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("RequiresUser without token returned %v, want PermissionDenied", err)
		}
		if _, err := bookingv1.NewBookingServiceClient(probeConn).CreateReservation(delegCtx, rpcReq); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("probe calling CreateReservation returned %v, want PermissionDenied", err)
		}
		for name, md := range map[string]metadata.MD{
			"raw_user_token": metadata.Pairs("authorization", "Bearer "+empToken),
			"wrong_aud": metadata.Pairs("authorization", "Bearer "+provider.SignAccess(t, map[string]any{
				"sub": "employee", "sid": "sess-b1", "aud": "invitations-rpc", "client_id": "booking-portal", "azp": "booking-portal",
			})),
			"forged_headers": metadata.Pairs("authorization", "Bearer "+delegTok, "x-user-id", "employee"),
		} {
			if _, err := bookingv1.NewBookingServiceClient(dialRPC("portal.test")).CreateReservation(metadata.NewOutgoingContext(ctx, md), rpcReq); status.Code(err) != codes.Unauthenticated {
				t.Fatalf("%s returned %v, want Unauthenticated", name, err)
			}
		}
		readOnlyDeleg := provider.SignAccess(t, map[string]any{
			"sub": "employee", "sid": "sess-b1", "aud": "booking-rpc",
			"client_id": "booking-portal", "azp": "booking-portal", "scope": "booking.read",
		})
		if _, err := bookingv1.NewBookingServiceClient(dialRPC("portal.test")).CreateReservation(
			metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+readOnlyDeleg)), rpcReq); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("read-only delegated token on booking RPC returned %v, want PermissionDenied", err)
		}
		if _, err := bookingv1.NewBookingServiceClient(dialRPC("other.test")).CreateReservation(delegCtx, rpcReq); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("mismatched peer replaying token returned %v, want Unauthenticated", err)
		}
		if _, err := bookingv1.NewBookingServiceClient(dialRPC("stranger.test")).CreateReservation(delegCtx, rpcReq); status.Code(err) != codes.Unavailable {
			t.Fatalf("unlisted peer returned %v, want Unavailable", err)
		}
	})

	t.Run("DistinctBookingPolicyAndRevocation", func(t *testing.T) {
		beforeExchanges := provider.TokenExchanges()
		st, h, body := post(readOnlyToken, requestKey, "R1")
		checkProblem(st, h, body, http.StatusForbidden, "forbidden")
		st, h, body = postTo(portalAddr, readOnlyToken, reservations+"?room=R2", requestKey, "R1")
		checkProblem(st, h, body, http.StatusForbidden, "forbidden")
		if provider.TokenExchanges() != beforeExchanges {
			t.Fatal("read-only scope contacted token exchange")
		}

		st, h, body = postTo(portalAddr, empToken, reservations+"?room=R2", requestKey, "R1")
		var rows int
		check(t, owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&rows))
		if exchanges := provider.TokenExchanges() - beforeExchanges; rows != 0 || exchanges != 0 {
			t.Fatalf("POST with query returned HTTP %d, created %d reservations and exchanged %d tokens", st, rows, exchanges)
		}
		checkProblem(st, h, body, http.StatusBadRequest, "invalid_request")

		st, h, body = post(empToken, requestKey, "R1")
		if exchanges := provider.TokenExchanges() - beforeExchanges; st != http.StatusCreated || h.Get("Cache-Control") != "no-store" || exchanges != 1 {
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
		resID := created.ID.String()

		for _, tok := range []string{empToken, readOnlyToken, managerToken} {
			st, h, body = get(tok, location)
			var got struct {
				ID   string `json:"id"`
				Room string `json:"room"`
			}
			if st != http.StatusOK || h.Get("Cache-Control") != "no-store" ||
				json.Unmarshal(body, &got) != nil || got.ID != resID || got.Room != "R1" {
				t.Fatalf("GET Location HTTP %d %s", st, string(body))
			}
		}
		st, h, body = get(visitorToken, location)
		checkProblem(st, h, body, http.StatusNotFound, "not_found", resID, "R1")

		st, h, body = post(empToken, uuid.New().String(), "R1")
		checkProblem(st, h, body, http.StatusConflict, "conflict", resID, "R1")

		st, h, body = post(visitorToken, requestKey, "R1")
		checkProblem(st, h, body, http.StatusForbidden, "forbidden", resID, "R1")
		st, h, body = post(inactiveToken, requestKey, "R1")
		checkProblem(st, h, body, http.StatusForbidden, "forbidden", resID, "R1")

		_, err := owner.Exec(ctx, `UPDATE office_staff SET rooms = '{R2}'
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
		check(t, err)
		for _, room := range []string{"R1", "R2"} {
			st, h, body = post(empToken, requestKey, room)
			checkProblem(st, h, body, http.StatusForbidden, "forbidden", resID, "R1")
		}
		st, h, body = get(empToken, location)
		checkProblem(st, h, body, http.StatusNotFound, "not_found", resID, "R1")

		_, err = owner.Exec(ctx, `UPDATE office_staff SET rooms = '{R1,R2}'
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee')`)
		check(t, err)
		st, h, body = get(empToken, location)
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" {
			t.Fatalf("GET after room restore HTTP %d: %s", st, string(body))
		}
		_, err = owner.Exec(ctx, "REVOKE INSERT ON reservations FROM "+role)
		check(t, err)

		st, h, body = post(empToken, requestKey, "R1")
		var replayed struct {
			ID string `json:"id"`
		}
		if st != http.StatusCreated || json.Unmarshal(body, &replayed) != nil || replayed.ID != resID || h.Get("Location") != reservations+"/"+resID {
			t.Fatalf("replay recovery returned HTTP %d %s (loc=%q), want %s", st, string(body), h.Get("Location"), resID)
		}
		st, h, body = post(empToken, requestKey, "R2")
		checkProblem(st, h, body, http.StatusUnprocessableEntity, "idempotency_payload_mismatch", resID, "R1")

		_, err = owner.Exec(ctx, "GRANT INSERT ON reservations TO "+role)
		check(t, err)
		_, err = owner.Exec(ctx, `CREATE FUNCTION fail_bkg_57014() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'canceling statement due to statement timeout' USING ERRCODE = '57014';
		END $$;
		CREATE TRIGGER trg_fail_bkg_57014 BEFORE INSERT ON reservations
		FOR EACH ROW EXECUTE FUNCTION fail_bkg_57014()`)
		check(t, err)
		st, h, body = post(empToken, uuid.New().String(), "R2")
		checkProblem(st, h, body, http.StatusGatewayTimeout, "timeout", resID, "R1")
		_, err = owner.Exec(ctx, `DROP TRIGGER trg_fail_bkg_57014 ON reservations; DROP FUNCTION fail_bkg_57014()`)
		check(t, err)

		var count int
		check(t, owner.QueryRow(ctx, "SELECT count(*) FROM reservations").Scan(&count))
		if count != 1 {
			t.Fatalf("got %d reservations, want 1", count)
		}

		_, err = owner.Exec(ctx, "REVOKE UPDATE (lock_anchor) ON office_staff FROM "+role)
		check(t, err)
		if rpcclient.Ready(ctx, dialRPC("probe.test")) {
			t.Fatal("booking RPC reported ready without lock_anchor UPDATE grant")
		}
		_, err = owner.Exec(ctx, "GRANT UPDATE (lock_anchor) ON office_staff TO "+role)
		check(t, err)
		if !rpcclient.Ready(ctx, dialRPC("probe.test")) {
			t.Fatal("booking RPC did not recover readiness")
		}

		rpcLogs := rpcProc.stop(t)
		portalLogs := portalProc.stop(t)
		for _, secret := range []string{bookingPortalSecret, empToken, visitorToken, inactiveToken, resID, requestKey} {
			if strings.Contains(rpcLogs, secret) || strings.Contains(portalLogs, secret) {
				t.Fatalf("logs exposed private marker %q", secret)
			}
		}
		if !strings.Contains(rpcLogs, `"caller_kind":"delegated"`) || !strings.Contains(rpcLogs, `"access_reason":"resource_denied"`) {
			t.Fatalf("missing expected access reasons in booking RPC logs:\n%s", rpcLogs)
		}
	})

	t.Run("OverloadConfirmedUncommitted", func(t *testing.T) {
		rpcBusyAddr := bookingFreeAddr(t)
		rpcBusy := startChild(
			"TEST_BKG_ROLE=booking",
			"TEST_BKG_LISTEN="+rpcBusyAddr,
			"TEST_BKG_DIR="+dir,
			"TEST_BKG_DSN="+os.Getenv("P15_DATABASE_URL"),
			"TEST_BKG_SCHEMA="+schema,
			"TEST_BKG_DB_ROLE="+role,
			"TEST_BKG_ISSUER="+provider.Issuer,
			"TEST_BKG_MAX_CONCURRENT=1",
		)
		portalBusyAddr := bookingFreeAddr(t)
		portalBusy := startChild(
			"TEST_BKG_ROLE=portal",
			"TEST_BKG_LISTEN="+portalBusyAddr,
			"TEST_BKG_TARGET="+rpcBusyAddr,
			"TEST_BKG_DIR="+dir,
			"TEST_BKG_ISSUER="+provider.Issuer,
		)
		waitBookingReady(t, httpsClient, portalBusyAddr)

		tx, err := owner.Begin(ctx)
		check(t, err)
		defer func() { _ = postgres.Rollback(ctx, tx) }()
		_, err = tx.Exec(ctx, `SELECT FROM office_staff
			WHERE customer_id = (SELECT account_id FROM customers WHERE subject = 'employee') FOR UPDATE`)
		check(t, err)

		firstDone := make(chan struct{})
		var firstSt int
		var firstH http.Header
		var firstBody []byte
		go func() {
			defer close(firstDone)
			firstSt, firstH, firstBody = postTo(portalBusyAddr, empToken, reservations, uuid.New().String(), "R2")
		}()
		for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			var waiting bool
			check(t, tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks
				WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&waiting))
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("first booking request did not reach the staff lock")
			}
		}

		st, h, body := postTo(portalBusyAddr, empToken, reservations, uuid.New().String(), "R2")
		checkProblem(st, h, body, http.StatusServiceUnavailable, "dependency_unavailable")

		check(t, tx.Commit(ctx))
		<-firstDone
		if firstSt != http.StatusCreated || firstH.Get("Location") == "" {
			t.Fatalf("held booking request HTTP %d %s", firstSt, string(firstBody))
		}
		st, h, body = getFrom(portalBusyAddr, empToken, firstH.Get("Location"))
		var got struct {
			ID   string `json:"id"`
			Room string `json:"room"`
		}
		if st != http.StatusOK || h.Get("Cache-Control") != "no-store" || json.Unmarshal(body, &got) != nil || got.Room != "R2" {
			t.Fatalf("GET R2 Location HTTP %d %s", st, string(body))
		}
		st, h, body = postTo(portalBusyAddr, empToken, reservations, uuid.New().String(), "R2")
		checkProblem(st, h, body, http.StatusConflict, "conflict")

		rpcBusy.stop(t)
		portalBusy.stop(t)
	})
}
