package handler

import (
	"errors"
	"net/http"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"

	"example.com/backend/examples/browser-confirm/internal/api"
	"example.com/backend/examples/browser-confirm/internal/svc"
	"example.com/backend/internal/platform/identity/browser"
	"example.com/backend/internal/platform/web"
)

type server struct {
	service *svc.ServiceContext
}

func Mount(mux *http.ServeMux, service *svc.ServiceContext) {
	api.HandlerWithOptions(&server{service: service}, api.StdHTTPServerOptions{
		BaseRouter: mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	})
}

func (s *server) Confirm(w http.ResponseWriter, r *http.Request) {
	id, ok := browser.AccountID(r.Context())
	if !ok {
		web.Problem(w, http.StatusUnauthorized)
		return
	}
	var req api.ConfirmRequest
	if !web.Decode(w, r, s.service.MaxBytes, &req) {
		return
	}
	if req.Value == nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	_, err := s.service.Pool.Exec(r.Context(), "INSERT INTO confirmations(account_id, value) VALUES ($1, $2)", id, *req.Value)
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
	web.JSON(w, http.StatusOK, api.ConfirmResponse{AccountID: id.String(), Value: *req.Value}, "")
}
