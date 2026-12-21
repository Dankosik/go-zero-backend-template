package handler_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"example.com/backend/examples/messaging/orders/internal/handler"
	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"
)

func TestDraftRequiresBuyerScope(t *testing.T) {
	for _, tc := range []struct {
		buyer  handler.Buyer
		status int
	}{
		{handler.Buyer{PrincipalID: uuid.New(), CanOrder: func(uuid.UUID) bool { return true }}, http.StatusUnauthorized},
		{handler.Buyer{TenantID: uuid.New(), CanOrder: func(uuid.UUID) bool { return true }}, http.StatusUnauthorized},
		{handler.Buyer{TenantID: uuid.New(), PrincipalID: uuid.New()}, http.StatusForbidden},
	} {
		server, err := rest.NewServer(rest.RestConf{})
		if err != nil {
			t.Fatal(err)
		}
		handler.Register(server, nil, 4096, func(*http.Request) handler.Buyer { return tc.buyer })
		router, err := rest.NewServerless(server)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		router.Serve(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/drafts", nil))
		if w.Code != tc.status {
			t.Errorf("status %d, want %d", w.Code, tc.status)
		}
	}
}
