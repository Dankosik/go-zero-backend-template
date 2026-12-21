package booking_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/testdata/booking/internal/handler"
	"example.com/backend/tests/adoption/testdata/booking/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/rest"
)

func TestCountHandlerFailsClosedAndSkips503OnCancel(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"unauthorized", identity.ErrInvalid, http.StatusUnauthorized, "unauthorized"},
		{"forbidden", browser.ErrForbidden, http.StatusForbidden, "forbidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := handler.CountHandler(&svc.ServiceContext{
				Customer: func(context.Context) (uuid.UUID, error) { return uuid.Nil, tc.err },
			})
			w := httptest.NewRecorder()
			h(w, httptest.NewRequest(http.MethodGet, "/v1/reservations/count", nil))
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
			Customer: func(ctx context.Context) (uuid.UUID, error) { return uuid.Nil, ctx.Err() },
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
			Customer: func(context.Context) (uuid.UUID, error) { return uuid.Nil, errors.New("db down") },
		})
		routes, err := rest.NewServerless(server.Routes)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		routes.Serve(w, httptest.NewRequest(http.MethodGet, "/v1/reservations/count", strings.NewReader("{}")))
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
		h(w, httptest.NewRequest(http.MethodGet, "/v1/reservations/count", nil))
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
