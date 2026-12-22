package app_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/examples/payments/internal/app"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/runtime"
	"github.com/zeromicro/go-zero/rest"
)

func TestMountedPaymentValidationGuards(t *testing.T) {
	srv, err := app.Mount(local.Config{
		Profile:       "local",
		ListenOn:      "127.0.0.1:18090",
		TimeoutMillis: 2000,
		MaxBytes:      4096,
		MaxConcurrent: 16,
	}, &svc.Service{}, svc.Actor{
		TenantID:    "10000000-0000-4000-8000-0000000000aa",
		PrincipalID: "20000000-0000-4000-8000-0000000000bb",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Routes.Stop)
	mounted, err := rest.NewServerless(srv.Routes)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		method     string
		target     string
		body       string
		headers    map[string]string
		wantStatus int
		wantAllow  string
	}{
		{
			name:       "post_missing_idempotency_key",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_unquoted_idempotency_key",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": "40000000-0000-4000-8000-0000000000dd"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_noncanonical_currency",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","order_id":"30000000-0000-4000-8000-0000000000cd","amount_minor":1000,"currency":"usd","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_unknown_json_field",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok","extra":1}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_control_char_payment_token",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","amount_minor":1000,"currency":"USD","payment_token":"tok\nbad"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "post_invalid_order_id",
			method:     http.MethodPost,
			target:     "/v1/payments",
			body:       `{"reservation_id":"30000000-0000-4000-8000-0000000000cc","order_id":"not-a-uuid","amount_minor":1000,"currency":"USD","payment_token":"tok_synth_ok"}`,
			headers:    map[string]string{"Content-Type": "application/json", "Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_invalid_uuid",
			method:     http.MethodGet,
			target:     "/v1/payments/not-a-uuid",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_with_query_rejected",
			method:     http.MethodGet,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc?extra=1",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_with_idempotency_key_rejected",
			method:     http.MethodGet,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc",
			headers:    map[string]string{"Idempotency-Key": `"40000000-0000-4000-8000-0000000000dd"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "get_with_body_rejected",
			method:     http.MethodGet,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc",
			body:       `{}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "method_not_allowed_collection_returns_allow",
			method:     http.MethodDelete,
			target:     "/v1/payments",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  http.MethodPost,
		},
		{
			name:       "method_not_allowed_item_returns_allow",
			method:     http.MethodDelete,
			target:     "/v1/payments/30000000-0000-4000-8000-0000000000cc",
			wantStatus: http.StatusMethodNotAllowed,
			wantAllow:  http.MethodGet,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var bodyReader *bytes.Reader
			if tc.body != "" {
				bodyReader = bytes.NewReader([]byte(tc.body))
			} else {
				bodyReader = bytes.NewReader(nil)
			}
			req := httptest.NewRequest(tc.method, tc.target, bodyReader)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			mounted.Serve(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d body=%s, want %d", rec.Code, rec.Body.String(), tc.wantStatus)
			}
			if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/problem+json") {
				t.Fatalf("expected problem+json content type, got %q", rec.Header().Get("Content-Type"))
			}
			if rec.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("expected Cache-Control=no-store, got %q", rec.Header().Get("Cache-Control"))
			}
			if tc.wantAllow != "" && !strings.Contains(rec.Header().Get("Allow"), tc.wantAllow) {
				t.Fatalf("expected Allow header containing %q, got %q", tc.wantAllow, rec.Header().Get("Allow"))
			}
		})
	}
}

func TestConfigRejectsTimeoutBelowWriteReserve(t *testing.T) {
	cfg := app.Config{
		Config: local.Config{
			Profile:       "local",
			ListenOn:      "127.0.0.1:18090",
			TimeoutMillis: 600,
			MaxBytes:      4096,
			MaxConcurrent: 16,
		},
		TenantID:    "10000000-0000-4000-8000-0000000000aa",
		PrincipalID: "20000000-0000-4000-8000-0000000000bb",
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("Config.Validate accepted TimeoutMillis <= WriteReserve")
	}
	cfg.TimeoutMillis = 2000
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config failed: %v", err)
	}
}
