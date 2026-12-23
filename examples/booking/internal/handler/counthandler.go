package handler

import (
	"net/http"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/internal/types"
	"example.com/backend/internal/platform/web"
)

func CountHandler(service *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		member, ok := employee(w, r, service)
		if !ok || !web.NoBody(w, r) {
			return
		}
		if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var result types.ReservationCount
		err := service.Pool.QueryRow(r.Context(), "SELECT count(*) "+visible+" AND r.customer_id = $1",
			member.ID, member.Office).Scan(&result.Count)
		if err != nil {
			problem(w, r, err)
			return
		}
		web.ObserveAccess(w, "user", "allowed")
		web.JSON(w, http.StatusOK, result, "")
	}
}
