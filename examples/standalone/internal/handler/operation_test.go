package handler

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/examples/standalone/internal/svc"
)

func TestHTTPOperation(t *testing.T) {
	s := &svc.ServiceContext{}
	s.Config.MaxBytes = 4096
	mux := http.NewServeMux()
	Mount(mux, s)

	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"five", `{"value":5}`, `{"result":10}`},
		{"zero", `{"value":0}`, `{"result":0}`},
		{"max_int32", `{"value":2147483647}`, `{"result":4294967294}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/double", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)
			if got := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || got != tc.want {
				t.Fatalf("POST /v1/double %s: got %d %s, want 200 %s", tc.body, w.Code, got, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name string
		body string
	}{
		{"missing_value", `{}`},
		{"null_value", `{"value":null}`},
		{"int32_overflow_positive", `{"value":2147483648}`},
		{"int32_overflow_negative", `{"value":-2147483649}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/double", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)
			var problem struct {
				Status int    `json:"status"`
				Code   string `json:"code"`
			}
			if w.Code != http.StatusBadRequest || w.Header().Get("Content-Type") != "application/problem+json" ||
				json.Unmarshal(w.Body.Bytes(), &problem) != nil ||
				problem.Status != http.StatusBadRequest || problem.Code != "invalid_request" {
				t.Fatalf("POST /v1/double %s: got %d %s, want 400 invalid_request", tc.body, w.Code, w.Body.String())
			}
		})
	}
}
