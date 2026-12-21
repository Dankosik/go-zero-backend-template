package booking_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/tests/adoption/testdata/booking/internal/handler"
	"example.com/backend/tests/adoption/testdata/booking/internal/svc"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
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
}
