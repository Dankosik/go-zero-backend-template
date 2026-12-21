package web

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/zeromicro/go-zero/rest/router"
)

func TestRouterPreservesFlushForMatchedRoutesAndNotFound(t *testing.T) {
	routes := sanitizedTraceRouter{Router: router.NewRouter(), name: "test"}
	flush := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
	})
	if err := routes.Handle("GET", "/items/:id", flush); err != nil {
		t.Fatal(err)
	}
	routes.SetNotFoundHandler(routes.trace("OTHER", "not_found", flush))
	for _, path := range []string{"/items/42", "/missing"} {
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if !w.Flushed {
			t.Errorf("%s lost the underlying flusher", path)
		}
	}
}
