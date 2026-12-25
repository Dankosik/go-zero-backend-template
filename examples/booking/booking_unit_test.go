package booking_test

import (
	"context"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func TestCountHandlerFailsClosedAndSkips503OnCancel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"unauthorized", identity.ErrInvalid, http.StatusUnauthorized, "unauthorized"},
		{"forbidden", pgx.ErrNoRows, http.StatusForbidden, "forbidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := handler.CountHandler(&svc.ServiceContext{
				Customer: func(context.Context) (uuid.UUID, error) { return uuid.Nil(), tc.err },
			})
			w := httptest.NewRecorder()
			h(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/count", http.NoBody))
			var problem struct {
				Status int    `json:"status"`
				Code   string `json:"code"`
			}
			if w.Code != tc.status || w.Header().Get("Content-Type") != "application/problem+json" ||
				json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
				problem.Status != tc.status || problem.Code != tc.code {
				t.Fatalf("got status=%d body=%q, want %d %s", w.Code, w.Body.String(), tc.status, tc.code)
			}
		})
	}
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		h := handler.CountHandler(&svc.ServiceContext{
			Customer: func(ctx context.Context) (uuid.UUID, error) { return uuid.Nil(), ctx.Err() },
		})
		w := httptest.NewRecorder()
		h(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/reservations/count", nil))
		if w.Flushed || w.Body.Len() != 0 {
			t.Fatalf("canceled request wrote status=%d body=%q", w.Code, w.Body.String())
		}
	})
	t.Run("canceled-query", func(t *testing.T) {
		pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/test?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		h := handler.CountHandler(&svc.ServiceContext{
			Pool: pool,
			Customer: func(context.Context) (uuid.UUID, error) {
				cancel()
				return uuid.New(), nil
			},
		})
		w := httptest.NewRecorder()
		h(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/reservations/count", nil))
		if w.Flushed || w.Body.Len() != 0 {
			t.Fatalf("canceled query wrote status=%d body=%q", w.Code, w.Body.String())
		}
	})
	t.Run("customer-unavailable", func(t *testing.T) {
		server, err := web.NewNoStore("booking", local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 1, TimeoutMillis: 1000, MaxBytes: 4096}, nil)
		if err != nil {
			t.Fatal(err)
		}
		handler.RegisterHandlers(server.Routes, &svc.ServiceContext{
			Customer: func(context.Context) (uuid.UUID, error) { return uuid.Nil(), errors.New("db down") },
		})
		routes, err := rest.NewServerless(server.Routes)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		routes.Serve(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/count", strings.NewReader("{}")))
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusServiceUnavailable ||
			w.Header().Get("Content-Type") != "application/problem+json" ||
			w.Result().Header.Get("Connection") != "close" ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusServiceUnavailable || problem.Code != "dependency_unavailable" {
			t.Fatalf("got status=%d conn=%q body=%q, want 503 dependency_unavailable with Connection: close",
				w.Code, w.Header().Get("Connection"), w.Body.String())
		}
	})
	t.Run("query-unavailable", func(t *testing.T) {
		cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/test?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return errors.New("db down") }
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		h := handler.CountHandler(&svc.ServiceContext{
			Pool:     pool,
			Customer: func(context.Context) (uuid.UUID, error) { return uuid.New(), nil },
		})
		w := httptest.NewRecorder()
		h(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/count", http.NoBody))
		var problem struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if w.Code != http.StatusServiceUnavailable ||
			w.Header().Get("Content-Type") != "application/problem+json" ||
			json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
			problem.Status != http.StatusServiceUnavailable || problem.Code != "dependency_unavailable" {
			t.Fatalf("got status=%d body=%q, want 503 dependency_unavailable", w.Code, w.Body.String())
		}
	})
}

func TestNewProtectedAPIFailsClosedOnInvalidInputs(t *testing.T) {
	oidcSrv := httptest.NewTestServer(t, http.NotFoundHandler())
	oidcSrv.StartTLS()
	roots := x509.NewCertPool()
	roots.AddCert(oidcSrv.Certificate())
	trust, err := identity.NewTrust(identity.Config{
		Issuer: oidcSrv.URL + "/realms/test", Roots: roots,
		RefreshInterval: time.Minute, MaxAge: time.Hour, Timeout: time.Second, MaxBytes: 16 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer trust.Close()

	cfg, err := pgxpool.ParseConfig("postgres://127.0.0.1:1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		t.Fatal("touched database before validating inputs")
		return errors.New("unexpected connect")
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	srvCfg := local.Server{
		ListenOn: "127.0.0.1:8444", TimeoutMillis: 2000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 4,
	}
	profile := identity.Profile{ClientID: "booking-web", Audience: "booking-api"}

	if _, err := booking.NewProtectedAPI(t.Context(), booking.ProtectedAPIConfig{
		Server: srvCfg, Profile: profile, Scope: "booking.read", Trust: trust,
	}); err == nil {
		t.Fatal("accepted nil pool")
	}
	for _, delivery := range []*booking.Delivery{
		{AccessSQL: "SELECT true"},
		{Enqueue: func(context.Context, pgx.Tx, string) error { return nil }},
	} {
		if _, err := booking.NewProtectedAPI(t.Context(), booking.ProtectedAPIConfig{
			Server: srvCfg, Profile: profile, Scope: "booking.read", Trust: trust, Pool: pool, Delivery: delivery,
		}); err == nil {
			t.Fatal("accepted incomplete delivery")
		}
	}
	badSrv := srvCfg
	badSrv.ShutdownWaitMillis = 4000
	if _, err := booking.NewProtectedAPI(t.Context(), booking.ProtectedAPIConfig{
		Server: badSrv, Profile: profile, Scope: "booking.read", Trust: trust, Pool: pool,
	}); err == nil {
		t.Fatal("accepted invalid HTTPS server config")
	}
	if _, err := booking.NewProtectedAPI(t.Context(), booking.ProtectedAPIConfig{
		Server: srvCfg, Profile: profile, Scope: "booking.read", Pool: pool,
	}); err == nil {
		t.Fatal("accepted nil trust")
	}
}

func TestCreateReservationHandlerFailsClosedWithoutCaller(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
		_ = tp.Shutdown(context.Background())
	})

	server, err := web.NewNoStore("booking", local.Config{
		Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 4, TimeoutMillis: 1000, MaxBytes: 4096,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	customerCalls := 0
	handler.RegisterHandlers(server.Routes, &svc.ServiceContext{
		MaxBytes: 4096,
		Customer: func(context.Context) (uuid.UUID, error) {
			customerCalls++
			return uuid.Nil(), pgx.ErrNoRows
		},
	})
	routes, err := rest.NewServerless(server.Routes)
	if err != nil {
		t.Fatal(err)
	}

	spanAttr := func(key string) string {
		t.Helper()
		spans := recorder.Ended()
		if len(spans) != 1 {
			t.Fatalf("ended spans = %d, want 1", len(spans))
		}
		for _, a := range spans[0].Attributes() {
			if a.Key == attribute.Key(key) {
				return a.Value.AsString()
			}
		}
		return ""
	}

	body := strings.NewReader(`{"room":"R1"}`)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Idempotency-Key", `"30000000-0000-4000-8000-000000000001"`)
	w := httptest.NewRecorder()
	routes.Serve(w, r)
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if w.Code != http.StatusInternalServerError ||
		customerCalls != 0 ||
		w.Header().Get("Content-Type") != "application/problem+json" ||
		body.Len() != len(`{"room":"R1"}`) ||
		json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
		problem.Status != http.StatusInternalServerError || problem.Code != "internal" ||
		spanAttr("access.caller_kind") != "unknown" || spanAttr("access.reason") != "missing_caller" {
		t.Fatalf("got status=%d customerCalls=%d remaining=%d body=%q kind=%q reason=%q, want 500 internal missing_caller without resolving customer or reading body",
			w.Code, customerCalls, body.Len(), w.Body.String(), spanAttr("access.caller_kind"), spanAttr("access.reason"))
	}

	recorder.Reset()
	wCount := httptest.NewRecorder()
	routes.Serve(wCount, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/count", http.NoBody))
	if wCount.Code != http.StatusForbidden || customerCalls != 1 ||
		spanAttr("access.caller_kind") != "user" || spanAttr("access.reason") != "action_denied" {
		t.Fatalf("count without customer got status=%d customerCalls=%d kind=%q reason=%q, want 403 user action_denied",
			wCount.Code, customerCalls, spanAttr("access.caller_kind"), spanAttr("access.reason"))
	}
}
