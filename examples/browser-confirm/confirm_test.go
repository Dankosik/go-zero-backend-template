package browserconfirm_test

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/examples/browser-confirm/internal/handler"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func TestConfirmFailsClosedWithoutSessionMiddleware(t *testing.T) {
	c := local.Config{Profile: "local", ListenOn: "127.0.0.1:8080", MaxConcurrent: 1, MaxBytes: 256, TimeoutMillis: 1000}
	mux := http.NewServeMux()
	handler.RegisterHandlers(mux, &svc.ServiceContext{MaxBytes: c.MaxBytes})
	server, err := web.New(c.Server(), mux)
	if err != nil {
		t.Fatal(err)
	}
	const payload = `{"value":5}`
	body := strings.NewReader(payload)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/confirm", body)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Account-Id", "217485ff-fde7-47a5-b473-b9a91a1eb971")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, r)
	var problem struct {
		Status int    `json:"status"`
		Code   string `json:"code"`
		Title  string `json:"title"`
	}
	if w.Code != http.StatusUnauthorized || body.Len() != len(payload) ||
		w.Header().Get("Content-Type") != "application/problem+json" ||
		json.Unmarshal(w.Body.Bytes(), &problem, json.RejectUnknownMembers(true)) != nil ||
		problem.Status != http.StatusUnauthorized || problem.Code != "unauthorized" || problem.Title == "" {
		t.Fatalf("status %d, read %d bytes, body %q without a verified account", w.Code, len(payload)-body.Len(), w.Body.String())
	}
}
