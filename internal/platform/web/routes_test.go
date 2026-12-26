package web_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/internal/platform/web"
)

func TestProtectedRegistration(t *testing.T) {
	mux := http.NewServeMux()
	register := web.MustProtect(mux, map[string]web.RoutePolicy{
		"read": {Scopes: []string{"files.read", "account"}, Protect: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Policy", "read")
				next.ServeHTTP(w, r)
			})
		}},
	})
	handler := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }
	for _, tc := range []struct {
		name, operation string
		scopes          []string
	}{
		{"missing_policy", "delete", []string{"account"}},
		{"missing_security", "read", nil},
		{"missing_scope", "read", []string{"account"}},
		{"changed_scope", "read", []string{"files.write", "account"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "/" + tc.name
			defer func() {
				if recover() == nil {
					t.Fatal("registration succeeded without a matching policy")
				}
				if _, pattern := mux.Handler(httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)); pattern != "" {
					t.Fatalf("registered refused pattern %s", pattern)
				}
			}()
			register("GET "+path, tc.operation, tc.scopes, handler)
		})
	}

	register("GET /files/{id}", "read", []string{"account", "files.read"}, handler)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodHead, "/files/1", nil))
	if w.Code != http.StatusNoContent || w.Header().Get("X-Policy") != "read" {
		t.Fatalf("HEAD got %d %v", w.Code, w.Header())
	}
}
