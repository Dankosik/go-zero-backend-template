package handler

import (
	"net/http"

	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/web"
)

func CountHandler(s *svc.ServiceContext) http.HandlerFunc {
	srv := &server{svc: s}
	return srv.CountReservations
}

func (s *server) CountReservations(w http.ResponseWriter, r *http.Request) {
	member, ok := staffFromContext(w, r, s.svc)
	if !ok || !web.NoBody(w, r) {
		return
	}
	if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	count, err := svc.CountReservations(r.Context(), s.svc.Pool, member)
	if err != nil {
		problem(w, r, err)
		return
	}
	web.JSON(w, http.StatusOK, api.ReservationCount{Count: count}, "")
}
