package handler

import (
	"net/http"

	"example.com/backend/examples/browser-confirm/internal/svc"
)

func RegisterHandlers(mux *http.ServeMux, serverCtx *svc.ServiceContext) {
	mux.HandleFunc("POST /v1/confirm", ConfirmHandler(serverCtx))
}
