package handler

import (
	"net/http"

	"example.com/backend/examples/rpc/quotes/internal/svc"
)

func RegisterHandlers(mux *http.ServeMux, serverCtx *svc.ServiceContext) {
	mux.HandleFunc("POST /v1/quotes", QuoteHandler(serverCtx))
}
