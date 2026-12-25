package handler

import (
	"net/http"

	"example.com/backend/examples/booking/internal/svc"
)

func RegisterHandlers(mux *http.ServeMux, serverCtx *svc.ServiceContext) {
	mux.HandleFunc("POST /v1/reservations", CreateReservationHandler(serverCtx))
	mux.HandleFunc("GET /v1/reservations/{id}", GetReservationHandler(serverCtx))
	mux.HandleFunc("GET /v1/reservations/count", CountHandler(serverCtx))
}
