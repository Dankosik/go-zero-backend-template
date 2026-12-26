package booking_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/handler"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/identity/bearer/bearertest"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/oteltest"
	"example.com/backend/internal/platform/web"
)

func callerContext(t *testing.T, scope string) context.Context {
	t.Helper()
	issuer := bearertest.NewIssuer(t)
	claims := issuer.Claims("at+jwt")
	claims["scope"] = scope
	return bearertest.AuthenticatedContext(t, issuer.Trust(t), identity.Profile{ClientID: "web", Audience: "api"}, scope, issuer.Sign(t, claims))
}

func TestCountHandlerFailsClosedAndSkips503OnCancel(t *testing.T) {
	reader := callerContext(t, "booking.read")
	mountCount := func(s *svc.ServiceContext) *http.ServeMux {
		mux := http.NewServeMux()
		handler.Mount(mux, s)
		return mux
	}
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"unauthorized", identity.ErrInvalid, http.StatusUnauthorized, "unauthorized"},
		{"forbidden", pgx.ErrNoRows, http.StatusForbidden, "forbidden"},
		{"unclassified", errors.New("db down"), http.StatusInternalServerError, "internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := mountCount(&svc.ServiceContext{
				Customer: func(context.Context) (uuid.UUID, error) { return uuid.Nil(), tc.err },
			})
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequestWithContext(reader, http.MethodGet, "/v1/reservations/count", http.NoBody))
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
		ctx, cancel := context.WithCancel(reader)
		cancel()
		mux := mountCount(&svc.ServiceContext{
			Customer: func(ctx context.Context) (uuid.UUID, error) { return uuid.Nil(), ctx.Err() },
		})
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/reservations/count", nil))
		if w.Flushed || w.Body.Len() != 0 {
			t.Fatalf("canceled request wrote status=%d body=%q", w.Code, w.Body.String())
		}
	})
	t.Run("canceled-driver-error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(reader)
		cancel()
		mux := mountCount(&svc.ServiceContext{
			Customer: func(context.Context) (uuid.UUID, error) { return uuid.Nil(), pgconn.ErrConnClosed },
		})
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/reservations/count", http.NoBody))
		if w.Flushed || w.Body.Len() != 0 {
			t.Fatalf("canceled driver error wrote status=%d body=%q", w.Code, w.Body.String())
		}
	})
	t.Run("canceled-query", func(t *testing.T) {
		pool, err := pgxpool.New(t.Context(), "postgres://127.0.0.1:1/test?sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		ctx, cancel := context.WithCancel(reader)
		defer cancel()
		mux := mountCount(&svc.ServiceContext{
			Pool: pool,
			Customer: func(context.Context) (uuid.UUID, error) {
				cancel()
				return uuid.New(), nil
			},
		})
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/reservations/count", nil))
		if w.Flushed || w.Body.Len() != 0 {
			t.Fatalf("canceled query wrote status=%d body=%q", w.Code, w.Body.String())
		}
	})
	t.Run("customer-unavailable", func(t *testing.T) {
		mux := http.NewServeMux()
		handler.Mount(mux, &svc.ServiceContext{
			Customer: func(context.Context) (uuid.UUID, error) { return uuid.Nil(), pgconn.ErrConnClosed },
		})
		server, err := web.New(
			local.Server{ListenOn: "127.0.0.1:8080", MaxConcurrent: 1, TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096},
			mux,
			web.WithNoStore(),
		)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequestWithContext(reader, http.MethodGet, "/v1/reservations/count", strings.NewReader("{}")))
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
		mux := mountCount(&svc.ServiceContext{
			Pool:     pool,
			Customer: func(context.Context) (uuid.UUID, error) { return uuid.New(), nil },
		})
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(reader, http.MethodGet, "/v1/reservations/count", http.NoBody))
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
	trust := bearertest.NewTrustServer(t, http.NotFound)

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
	recorder := oteltest.RecordSpans(t)

	customerCalls := 0
	mux := http.NewServeMux()
	handler.Mount(mux, &svc.ServiceContext{
		MaxBytes: 4096,
		Customer: func(context.Context) (uuid.UUID, error) {
			customerCalls++
			return uuid.Nil(), pgx.ErrNoRows
		},
	})
	server, err := web.New(
		local.Server{ListenOn: "127.0.0.1:8080", MaxConcurrent: 4, TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096},
		mux,
		web.WithNoStore(),
	)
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
	server.ServeHTTP(w, r)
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
		spanAttr("http.route") != "/v1/reservations" {
		t.Fatalf("got status=%d customerCalls=%d remaining=%d body=%q route=%q, want 500 internal without resolving customer or reading body",
			w.Code, customerCalls, body.Len(), w.Body.String(), spanAttr("http.route"))
	}

	recorder.Reset()
	wNoKey := httptest.NewRecorder()
	rNoKey := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", strings.NewReader(`{"room":"R1"}`))
	rNoKey.Header.Set("Content-Type", "application/json")
	server.ServeHTTP(wNoKey, rNoKey)
	if wNoKey.Code != http.StatusInternalServerError || customerCalls != 0 ||
		spanAttr("http.route") != "/v1/reservations" {
		t.Fatalf("create without caller or key got status=%d customerCalls=%d route=%q, want 500 before header binding",
			wNoKey.Code, customerCalls, spanAttr("http.route"))
	}

	writer := callerContext(t, "booking.write")
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		wDenied := httptest.NewRecorder()
		server.ServeHTTP(wDenied, httptest.NewRequestWithContext(writer, method, "/v1/reservations/count", http.NoBody))
		if wDenied.Code != http.StatusForbidden || customerCalls != 0 {
			t.Fatalf("%s without booking.read got status=%d customerCalls=%d, want 403 before customer lookup", method, wDenied.Code, customerCalls)
		}
	}

	reader := callerContext(t, "booking.read")
	recorder.Reset()
	wCount := httptest.NewRecorder()
	server.ServeHTTP(wCount, httptest.NewRequestWithContext(reader, http.MethodGet, "/v1/reservations/count", http.NoBody))
	if wCount.Code != http.StatusForbidden || customerCalls != 1 ||
		spanAttr("http.route") != "/v1/reservations/count" {
		t.Fatalf("count without customer got status=%d customerCalls=%d route=%q, want 403",
			wCount.Code, customerCalls, spanAttr("http.route"))
	}

	recorder.Reset()
	wBadID := httptest.NewRecorder()
	server.ServeHTTP(wBadID, httptest.NewRequestWithContext(reader, http.MethodGet, "/v1/reservations/not-a-uuid", http.NoBody))
	if wBadID.Code != http.StatusForbidden || customerCalls != 2 ||
		spanAttr("http.route") != "/v1/reservations/{id}" {
		t.Fatalf("get without customer got status=%d customerCalls=%d route=%q, want 403 before path binding",
			wBadID.Code, customerCalls, spanAttr("http.route"))
	}
}
