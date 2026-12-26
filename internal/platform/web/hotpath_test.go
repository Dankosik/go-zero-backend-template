package web_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"example.com/backend/internal/platform/web"
)

func BenchmarkServeHTTP(b *testing.B) {
	discardLogs(b)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /items/{id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	server, err := web.New(config().Server(), mux)
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		status     int
	}{
		{"item", "/items/42", 204},
		{"uuid", "/items/019b9523-d718-7871-9e50-8abedb47bcb7", 204},
		{"long", "/items/" + strings.Repeat("x", 4096), 204},
		{"escaped", "/items/" + strings.Repeat("a%20", 256), 204},
		{"live", "/livez", 200},
		{"ready", "/readyz", 200},
	} {
		b.Run(tc.name, func(b *testing.B) {
			req := httptest.NewRequest(http.MethodGet, tc.path, http.NoBody)
			for b.Loop() {
				w := httptest.NewRecorder()
				server.ServeHTTP(w, req)
				if w.Code != tc.status {
					b.Fatal(w.Code)
				}
			}
		})
	}
}
