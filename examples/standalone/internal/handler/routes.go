package handler

import (
	"net/http"

	"example.com/backend/examples/standalone/internal/svc"
)

func RegisterHandlers(mux *http.ServeMux, serverCtx *svc.ServiceContext) {
	mux.HandleFunc("POST /v1/double", DoubleHandler(serverCtx))
}
