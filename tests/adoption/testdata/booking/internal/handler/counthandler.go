package handler

import (
	"errors"
	"net/http"

	"example.com/backend/internal/platform/identity"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/testdata/booking/internal/svc"
	"example.com/backend/tests/adoption/testdata/booking/internal/types"

	"github.com/zeromicro/go-zero/rest/httpx"
)

func CountHandler(service *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := service.Customer(r.Context())
		switch {
		case errors.Is(err, identity.ErrInvalid):
			web.CloseUnread(w, r)
			web.Problem(w, http.StatusUnauthorized)
			return
		case errors.Is(err, browser.ErrForbidden):
			web.CloseUnread(w, r)
			web.Problem(w, http.StatusForbidden)
			return
		case err != nil:
			if r.Context().Err() != nil {
				return
			}
			web.CloseUnread(w, r)
			web.DependencyUnavailable(w)
			return
		}
		if !web.NoBody(w, r) {
			return
		}
		var result types.ReservationCount
		err = service.Pool.QueryRow(r.Context(), "SELECT count(*) FROM reservations WHERE customer_id = $1", id).Scan(&result.Count)
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			web.DependencyUnavailable(w)
			return
		}
		httpx.OkJsonCtx(r.Context(), w, result)
	}
}
