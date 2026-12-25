//go:build integration

package booking_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/cenkalti/backoff/v7"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/booking/internal/app"
	bookingrpc "example.com/backend/examples/booking/rpc"
	"example.com/backend/examples/booking/rpc/gen/bookingv1"
	"example.com/backend/internal/platform/delegation"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/mail/resendworker"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/postgres/migrate"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/tests/fixtures/mtls"
	"example.com/backend/tests/fixtures/oidc"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestBookingCheckedInYAMLConfigs(t *testing.T) {
	apiCfg, err := app.LoadConfig([]string{"-f", "../cmd/api/booking.yaml"})
	check(t, err)
	check(t, apiCfg.Validate())
	if apiCfg.Postgres.Database != "booking" || apiCfg.Postgres.User != "booking_app" ||
		apiCfg.Identity.ClientID != "booking-web" || apiCfg.Identity.Audience != "booking-api" {
		t.Fatalf("unexpected booking.yaml config: %+v", apiCfg)
	}

	var workerCfg resendworker.Config
	check(t, local.LoadWithOptional("../jobs/cmd/worker/worker.yaml", &workerCfg))
	if workerCfg.Postgres.Database != "booking" || workerCfg.Postgres.User != "booking_worker" ||
		workerCfg.Mail.AccountID != "booking-local" || workerCfg.Mail.BaseURL != "https://127.0.0.1:9444" {
		t.Fatalf("unexpected booking worker.yaml config: %+v", workerCfg)
	}
}

func TestBookingTrustConfigAndDelegation(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "booking", "app")
	applied, err := migrate.Run(t.Context(), migrate.Options{
		Owner:      "booking",
		Roles:      []string{"app"},
		Dir:        "../migrations",
		VerifyFile: "../verify.sql",
		Config:     cluster.Config("booking_migrator"),
	})
	check(t, err)
	if applied != 2 {
		t.Fatalf("applied %d booking migrations, want 2", applied)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)

	admin, err := pgx.Connect(ctx, cluster.AdminDSN("booking"))
	check(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })

	dir := t.TempDir()
	check(t, mtls.Write(dir, "portal.test", "probe.test", "unlisted.test"))
	wrongDir := t.TempDir()
	check(t, mtls.Write(wrongDir, "portal.test"))

	oidcProvider := identitytest.New(t, "booking-web", "booking-portal", "booking.read booking.write")
	oidcCert, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	check(t, err)
	oidcSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/realms/test/protocol/openid-connect/certs":
			oidcProvider.ServeHTTP(w, r)
		case "/realms/test/protocol/openid-connect/token":
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			user, secret, ok := r.BasicAuth()
			if !ok || user != "booking-portal" || secret != bookingPortalSecret {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			aud := r.Form.Get("audience")
			scope := r.Form.Get("scope")
			tok := oidcProvider.SignAccess(t, map[string]any{
				"iss":       oidcSrvURL(r) + "/realms/test",
				"sub":       "employee",
				"sid":       "sid-trust-1",
				"aud":       aud,
				"azp":       "booking-portal",
				"client_id": "booking-portal",
				"scope":     scope,
			})
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"` + tok + `","token_type":"Bearer","issued_token_type":"urn:ietf:params:oauth:token-type:access_token"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	oidcSrv.TLS = &tls.Config{Certificates: []tls.Certificate{oidcCert}, MinVersion: tls.VersionTLS13}
	oidcSrv.StartTLS()
	t.Cleanup(oidcSrv.Close)
	issuerURL := oidcSrv.URL + "/realms/test"

	trust, err := identity.OpenTrust(identity.TrustSource{
		Issuer: issuerURL,
		CAFile: filepath.Join(dir, "ca.pem"),
	})
	check(t, err)
	t.Cleanup(trust.Close)

	_, err = admin.Exec(ctx, `WITH person AS (
		INSERT INTO app.customers (issuer, subject) VALUES ($1, 'employee') RETURNING account_id
	) INSERT INTO app.office_staff (customer_id, office, rooms, manages)
		SELECT account_id, 'west', ARRAY['R1'], '{}'::text[] FROM person`, issuerURL)
	check(t, err)

	appPool, err := postgres.NewPool(ctx, "booking", cluster.Config("booking_app"))
	check(t, err)
	t.Cleanup(appPool.Close)

	rpcAddr := bookingFreeAddr(t)
	badSysCfg := bookingrpc.ServerConfig{
		Server: local.Server{
			ListenOn: rpcAddr, TimeoutMillis: 2500, MaxBytes: 4096, MaxConcurrent: 4, ShutdownWaitMillis: 5000,
		},
		TLS: peer.TLS{
			CAFile:   "system",
			CertFile: filepath.Join(dir, "server.pem"),
			KeyFile:  filepath.Join(dir, "server.key"),
		},
		Audience: "booking-rpc",
		Peers: map[string]delegation.PeerPolicy{
			"portal.test": {
				ClientID: "booking-portal",
				Methods: map[string]delegation.Grant{
					bookingv1.BookingService_CreateReservation_FullMethodName: delegation.RequiresUser,
				},
			},
		},
	}
	if _, err := bookingrpc.NewServer(ctx, badSysCfg, trust, appPool); err == nil {
		t.Fatal("booking RPC server accepted CAFile=system")
	}

	serverCfg := badSysCfg
	serverCfg.TLS.CAFile = filepath.Join(dir, "ca.pem")
	serverCfg.Peers["probe.test"] = delegation.PeerPolicy{
		Methods: map[string]delegation.Grant{health.Health_Check_FullMethodName: delegation.ServiceOnly},
	}
	serverCfg.Peers["portal.test"] = delegation.PeerPolicy{
		ClientID: "booking-portal",
		Methods: map[string]delegation.Grant{
			health.Health_Check_FullMethodName:                        delegation.ServiceOnly,
			bookingv1.BookingService_CreateReservation_FullMethodName: delegation.RequiresUser,
			bookingv1.BookingService_GetReservation_FullMethodName:    delegation.RequiresUser,
		},
	}
	rpcSrv, err := bookingrpc.NewServer(ctx, serverCfg, trust, appPool)
	check(t, err)
	srvCtx, stopSrv := context.WithCancel(ctx)
	srvDone := make(chan error, 1)
	go func() { srvDone <- rpcSrv.Serve(srvCtx) }()
	t.Cleanup(func() {
		stopSrv()
		rpcSrv.Stop()
		if err := <-srvDone; err != nil {
			t.Errorf("booking RPC server exited with error: %v", err)
		}
	})

	dial := func(tb *testing.T, caDir, peerName, serverName string) *grpc.ClientConn {
		tb.Helper()
		conn, err := rpcclient.ConnectTLS("booking",
			rpcclient.Caller{ListenOn: "127.0.0.1:8444", TimeoutMillis: 3000, MaxBytes: 4096},
			rpcclient.Target{Target: rpcAddr, TimeoutMillis: 2000},
			peer.TLS{
				CAFile:   filepath.Join(caDir, "ca.pem"),
				CertFile: filepath.Join(dir, peerName+".pem"),
				KeyFile:  filepath.Join(dir, peerName+".key"),
			},
			serverName,
		)
		check(tb, err)
		tb.Cleanup(func() { _ = conn.Close() })
		return conn
	}

	goodConn := dial(t, dir, "portal.test", "server.test")
	readyCtx, stopReady := context.WithTimeout(ctx, 5*time.Second)
	defer stopReady()
	if _, err := backoff.Retry(readyCtx, func() (struct{}, error) {
		resp, err := health.NewHealthClient(goodConn).Check(readyCtx, &health.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil {
			return struct{}{}, err
		}
		if resp.GetStatus() != health.HealthCheckResponse_SERVING {
			return struct{}{}, errors.New("not serving")
		}
		return struct{}{}, nil
	}, backoff.WithBackOff(backoff.NewConstantBackOff(25*time.Millisecond)), backoff.WithMaxElapsedTime(0)); err != nil {
		t.Fatalf("booking RPC server never served health: %v", err)
	}

	countReservations := func(tb *testing.T) int {
		tb.Helper()
		var n int
		check(tb, admin.QueryRow(ctx, "SELECT count(*) FROM app.reservations").Scan(&n))
		return n
	}

	exchangeCreds := func(tb *testing.T, audience string, scopes ...string) delegation.Credentials {
		tb.Helper()
		ex, err := delegation.NewExchanger(trust, delegation.ExchangerConfig{
			ClientID:     "booking-portal",
			ClientSecret: bookingPortalSecret,
			Timeout:      time.Second,
			MaxBytes:     64 << 10,
			Targets:      map[string]delegation.Target{"booking": {Audience: audience}},
		})
		check(tb, err)
		userTok := oidcProvider.SignAccess(tb, map[string]any{
			"iss": issuerURL,
			"sub": "employee",
			"sid": "sid-trust-1",
		})
		auth, err := identity.Bearer(trust, identity.Profile{ClientID: "booking-web", Audience: "booking-portal"}, "booking.write")
		check(tb, err)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/reservations", http.NoBody)
		req.Header.Set("Authorization", "Bearer "+userTok)
		rec := httptest.NewRecorder()
		var creds delegation.Credentials
		var exErr error
		auth.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			creds, exErr = ex.Exchange(r.Context(), "booking", scopes...)
			w.WriteHeader(http.StatusOK)
		})).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			tb.Fatalf("failed to verify bearer token: status=%d", rec.Code)
		}
		check(tb, exErr)
		return creds
	}

	req := &bookingv1.CreateReservationRequest{
		RequestKey: new(uuid.New().String()),
		Room:       new("R1"),
	}

	for _, tc := range []struct {
		name       string
		caDir      string
		peerName   string
		serverName string
		wantCode   codes.Code
	}{
		{"wrong_server_name", dir, "portal.test", "wrong.test", codes.Unavailable},
		{"wrong_ca", wrongDir, "portal.test", "server.test", codes.Unavailable},
		{"unlisted_peer", dir, "unlisted.test", "server.test", codes.Unavailable},
	} {
		t.Run("mtls/"+tc.name, func(t *testing.T) {
			conn := dial(t, tc.caDir, tc.peerName, tc.serverName)
			callCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
			defer stop()
			creds := exchangeCreds(t, "booking-rpc", "booking.write")
			_, err := bookingv1.NewBookingServiceClient(conn).CreateReservation(callCtx, req, grpc.PerRPCCredentials(creds))
			if status.Code(err) != tc.wantCode {
				t.Fatalf("%s: got code %v (%v), want %v", tc.name, status.Code(err), err, tc.wantCode)
			}
		})
	}

	wrongAudCreds := exchangeCreds(t, "wrong-rpc", "booking.read", "booking.write")
	if _, err := bookingv1.NewBookingServiceClient(goodConn).CreateReservation(ctx, req, grpc.PerRPCCredentials(wrongAudCreds)); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong delegated audience: got %v (%v), want Unauthenticated", status.Code(err), err)
	}
	missingScopeCreds := exchangeCreds(t, "booking-rpc", "booking.write")
	if _, err := bookingv1.NewBookingServiceClient(goodConn).CreateReservation(ctx, req, grpc.PerRPCCredentials(missingScopeCreds)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("missing delegated scope: got %v (%v), want PermissionDenied", status.Code(err), err)
	}
	if countReservations(t) != 0 {
		t.Fatalf("rejected delegated calls persisted %d rows", countReservations(t))
	}

	probeConn := dial(t, dir, "probe.test", "server.test")
	if !rpcclient.Ready(ctx, probeConn) {
		t.Fatal("service-only peer without ClientID could not check health")
	}
	validWriteCreds := exchangeCreds(t, "booking-rpc", "booking.read", "booking.write")
	if _, err := bookingv1.NewBookingServiceClient(probeConn).CreateReservation(ctx, req, grpc.PerRPCCredentials(validWriteCreds)); status.Code(err) != codes.PermissionDenied || countReservations(t) != 0 {
		t.Fatalf("service-only peer attempted delegated create: %v, reservations=%d", err, countReservations(t))
	}
	created, err := bookingv1.NewBookingServiceClient(goodConn).CreateReservation(ctx, req, grpc.PerRPCCredentials(validWriteCreds))
	check(t, err)
	if created.GetId() == "" || countReservations(t) != 1 {
		t.Fatalf("authorized delegated create failed: resp=%+v count=%d", created, countReservations(t))
	}

	beforeRotation := dial(t, dir, "portal.test", "server.test")
	files := []string{"portal.test.pem", "portal.test.key"}
	for _, file := range files {
		path := filepath.Join(dir, file)
		check(t, os.Rename(path, path+".saved"))
		wrong, err := os.ReadFile(filepath.Join(wrongDir, file))
		check(t, err)
		check(t, os.WriteFile(path, wrong, 0o600))
	}

	validReadCreds := exchangeCreds(t, "booking-rpc", "booking.read")
	read := &bookingv1.GetReservationRequest{Id: new(created.GetId())}
	checkRead := func(conn *grpc.ClientConn) {
		t.Helper()
		got, err := bookingv1.NewBookingServiceClient(conn).GetReservation(ctx, read, grpc.PerRPCCredentials(validReadCreds))
		check(t, err)
		if got.GetId() != created.GetId() || got.GetRoom() != "R1" {
			t.Fatalf("unexpected reservation after certificate change: %+v", got)
		}
	}
	checkRead(goodConn)
	checkRead(beforeRotation)

	restartedConn := dial(t, dir, "portal.test", "server.test")
	callCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	if _, err := bookingv1.NewBookingServiceClient(restartedConn).GetReservation(callCtx, read, grpc.PerRPCCredentials(validReadCreds)); status.Code(err) != codes.Unavailable {
		t.Fatalf("new client reading rotated untrusted cert unexpectedly succeeded: %v", err)
	}
	for _, file := range files {
		path := filepath.Join(dir, file)
		check(t, os.Rename(path+".saved", path))
	}
	checkRead(dial(t, dir, "portal.test", "server.test"))
}

func oidcSrvURL(r *http.Request) string {
	host := r.Host
	if !strings.Contains(host, ":") {
		host = "127.0.0.1"
	}
	return "https://" + host
}
