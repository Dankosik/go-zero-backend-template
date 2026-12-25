package handler

import (
	"net/http"

	"example.com/backend/examples/invitations/internal/svc"
)

func RegisterHandlers(mux *http.ServeMux, serverCtx *svc.ServiceContext) {
	wrap := func(h http.HandlerFunc) http.Handler {
		if serverCtx.Auth != nil {
			return serverCtx.Auth(h)
		}
		return h
	}
	mux.Handle("POST /v1/invitations", wrap(CreateInvitationHandler(serverCtx)))
	mux.Handle("GET /v1/invitations/{id}", wrap(GetInvitationHandler(serverCtx)))
}
