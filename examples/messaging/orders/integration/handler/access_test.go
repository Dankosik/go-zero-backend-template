package handler_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/handler"
)

func accessRoute(t *testing.T, path string) http.HandlerFunc {
	t.Helper()
	server, err := rest.NewServer(rest.RestConf{})
	if err != nil {
		t.Fatal(err)
	}
	handler.Register(server, nil, 4096, buyer.Access(path))
	router, err := rest.NewServerless(server)
	if err != nil {
		t.Fatal(err)
	}
	return router.Serve
}

func requestDraft(t *testing.T, serve http.HandlerFunc, authorization ...string) int {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/drafts", nil)
	for _, value := range authorization {
		r.Header.Add("Authorization", value)
	}
	w := httptest.NewRecorder()
	serve(w, r)
	return w.Code
}

func TestDraftAccess(t *testing.T) {
	const buyer = "Bearer fixture-buyer"
	path := filepath.Join(t.TempDir(), "grant")
	serve := accessRoute(t, path)
	if got := requestDraft(t, serve, buyer, buyer); got != http.StatusUnauthorized {
		t.Fatalf("duplicate authorization returned %d", got)
	}
	if got := requestDraft(t, serve, buyer); got != http.StatusForbidden {
		t.Fatalf("missing grant returned %d", got)
	}
	for _, tc := range []struct {
		grant string
		want  int
	}{
		{"allow", http.StatusBadRequest},
		{"allow\n", http.StatusForbidden},
		{"allo", http.StatusForbidden},
		{"deny!", http.StatusForbidden},
		{"", http.StatusForbidden},
		{"allow", http.StatusBadRequest},
	} {
		if err := os.WriteFile(path, []byte(tc.grant), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := requestDraft(t, serve, buyer); got != tc.want {
			t.Fatalf("grant %q returned %d, want %d", tc.grant, got, tc.want)
		}
	}
	if got := requestDraft(t, accessRoute(t, filepath.Dir(path)), buyer); got != http.StatusForbidden {
		t.Fatalf("unreadable grant returned %d", got)
	}
	if got := requestDraft(t, accessRoute(t, ""), buyer); got != http.StatusBadRequest {
		t.Fatalf("unconfigured grant returned %d", got)
	}
}
