package handler

import (
	"errors"
	"net/http"

	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/examples/browser-confirm/internal/types"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/web"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zeromicro/go-zero/rest/httpx"
)

func ConfirmHandler(service *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := browser.AccountID(r.Context())
		if !ok {
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		var req types.ConfirmRequest
		if !web.Decode(w, r, service.MaxBytes, &req) {
			return
		}
		if req.Value == nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		_, err := service.Pool.Exec(r.Context(), "INSERT INTO confirmations(account_id, value) VALUES ($1, $2)", id, *req.Value)
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			if pg, ok := errors.AsType[*pgconn.PgError](err); ok && pg.Code == pgerrcode.ForeignKeyViolation {
				web.Problem(w, http.StatusForbidden)
				return
			}
			web.DependencyUnavailable(w)
			return
		}
		httpx.OkJsonCtx(r.Context(), w, types.ConfirmResponse{AccountID: id.String(), Value: *req.Value})
	}
}
