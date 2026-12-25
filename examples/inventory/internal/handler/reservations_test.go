package handler_test

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"uuid"

	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/inventory/internal/handler"
	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
)

func mount(t *testing.T, auth handler.Authenticate) http.HandlerFunc {
	t.Helper()
	server, err := rest.NewServer(rest.RestConf{})
	if err != nil {
		t.Fatal(err)
	}
	handler.Register(server, stock.Store{
		Authorize: func(context.Context, idempotency.RowQuerier, stock.Actor, stock.Action, stock.Reservation) error {
			return nil
		},
	}, 4096, auth)
	router, err := rest.NewServerless(server)
	if err != nil {
		t.Fatal(err)
	}
	return router.Serve
}

func expectProblem(t *testing.T, w *httptest.ResponseRecorder, wantStatus int, wantCode string) {
	t.Helper()
	if w.Code != wantStatus {
		t.Fatalf("status = %d body=%s, want %d", w.Code, w.Body.String(), wantStatus)
	}
	if w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Location") != "" {
		t.Fatalf("unexpected headers: %v", w.Header())
	}
	var p struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
		t.Fatalf("invalid problem body: %v", err)
	}
	if p.Status != wantStatus || p.Code != wantCode {
		t.Fatalf("problem = %+v, want status=%d code=%q", p, wantStatus, wantCode)
	}
}

func TestHandlersRejectUnauthorizedAndBadKeysBeforeBodyRead(t *testing.T) {
	deny := mount(t, func(*http.Request) (stock.Actor, bool) { return stock.Actor{}, false })
	id := uuid.NewV7().String()
	for _, path := range []string{
		"/v1/reservations",
		"/v1/reservations/" + id + "/confirm",
		"/v1/reservations/" + id + "/release",
	} {
		body := strings.NewReader("{")
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, body)
		w := httptest.NewRecorder()
		deny(w, req)
		expectProblem(t, w, http.StatusUnauthorized, "unauthorized")
		if body.Len() != 1 {
			t.Fatalf("%s read body before rejecting unauthorized caller", path)
		}
	}

	nilAuth := mount(t, nil)
	invalidActor := mount(t, func(*http.Request) (stock.Actor, bool) {
		return stock.Actor{TenantID: uuid.NewV7()}, true
	})
	for _, tc := range []struct {
		name  string
		serve http.HandlerFunc
		path  string
	}{
		{"get_denied", deny, "/v1/reservations/" + id},
		{"get_denied_before_path_validation", deny, "/v1/reservations/not-a-uuid?x=1"},
		{"get_nil_authenticator", nilAuth, "/v1/reservations/" + id},
		{"get_invalid_actor", invalidActor, "/v1/reservations/" + id},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.path, nil)
			w := httptest.NewRecorder()
			tc.serve(w, req)
			expectProblem(t, w, http.StatusUnauthorized, "unauthorized")
		})
	}

	actor := stock.Actor{TenantID: uuid.NewV7(), PrincipalID: uuid.NewV7()}
	allow := mount(t, func(*http.Request) (stock.Actor, bool) { return actor, true })
	for _, badKey := range []string{"", uuid.NewV7().String(), `"00000000-0000-0000-0000-000000000000"`} {
		body := strings.NewReader("{")
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", body)
		if badKey != "" {
			req.Header.Set("Idempotency-Key", badKey)
		}
		w := httptest.NewRecorder()
		allow(w, req)
		expectProblem(t, w, http.StatusBadRequest, "invalid_request")
		if body.Len() != 1 {
			t.Fatalf("key %q read body before rejecting invalid Idempotency-Key", badKey)
		}
	}
}

func TestHandlersValidateStrictInputAndRejectTimeoutRelease(t *testing.T) {
	actor := stock.Actor{TenantID: uuid.NewV7(), PrincipalID: uuid.NewV7()}
	serve := mount(t, func(*http.Request) (stock.Actor, bool) { return actor, true })
	key := `"` + uuid.NewV7().String() + `"`
	orderID := uuid.NewV7().String()
	resID := uuid.NewV7().String()

	for _, body := range []string{
		`{"orderId":"` + orderID + `","sku":"SKU-1"}`,
		`{"orderId":"` + orderID + `","sku":"SKU-1","quantity":0}`,
		`{"orderId":"` + orderID + `","sku":"SKU\u00001","quantity":1}`,
		`{"orderId":"` + orderID + `","sku":"SKU-1","quantity":1,"extra":true}`,
		`{"orderId":"not-a-uuid","sku":"SKU-1","quantity":1}`,
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		serve(w, req)
		expectProblem(t, w, http.StatusBadRequest, "invalid_request")
	}

	for _, body := range []string{
		`{"orderId":"` + orderID + `","reason":"timeout","evidenceRef":"timer-1"}`,
		`{"orderId":"` + orderID + `","reason":"expired","evidenceRef":"timer-2"}`,
		`{"orderId":"` + orderID + `","reason":"payment_settled","evidenceRef":"pay-1"}`,
		`{"orderId":"` + orderID + `","reason":"payment_declined","evidenceRef":""}`,
		`{"orderId":"` + orderID + `","reason":"payment_declined","evidenceRef":"pay\u00001"}`,
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/reservations/"+resID+"/release", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		serve(w, req)
		expectProblem(t, w, http.StatusBadRequest, "invalid_request")
	}

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/"+resID+"?x=1", nil)
	w := httptest.NewRecorder()
	serve(w, req)
	expectProblem(t, w, http.StatusBadRequest, "invalid_request")

	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/reservations/"+resID, nil)
	req.Header.Set("Idempotency-Key", key)
	w = httptest.NewRecorder()
	serve(w, req)
	expectProblem(t, w, http.StatusBadRequest, "invalid_request")
}
