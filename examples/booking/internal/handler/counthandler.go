package handler

import (
	"net/http"

	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/web"
)

func CountHandler(s *svc.ServiceContext) http.HandlerFunc {
	return newBrowserReadServer(s).CountReservations
}

func (s *server) CountReservations(w http.ResponseWriter, r *http.Request) {
	member, ok := s.requireReadStaff(w, r)
	if !ok || !web.NoBody(w, r) {
		return
	}
	if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	count, err := s.svc.CountReservations(r.Context(), member)
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, api.ReservationCount{Count: count}, "")
}
