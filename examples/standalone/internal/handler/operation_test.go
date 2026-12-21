package handler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/examples/standalone/internal/svc"
)

func TestHTTPOperation(t *testing.T) {
	s := &svc.ServiceContext{}
	s.Config.MaxBytes = 4096
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/double", strings.NewReader(`{"value":5}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	DoubleHandler(s)(w, req)

	const want = `{"result":10}`
	if got := strings.TrimSpace(w.Body.String()); w.Code != http.StatusOK || got != want {
		t.Fatalf("POST /v1/double: got %d %s, want 200 %s", w.Code, got, want)
	}
}
