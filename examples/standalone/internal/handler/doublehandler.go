package handler

import (
	"net/http"

	"example.com/backend/examples/standalone/internal/api"
	"example.com/backend/examples/standalone/internal/logic"
	"example.com/backend/examples/standalone/internal/svc"
	"example.com/backend/internal/platform/web"
)

type server struct {
	svcCtx *svc.ServiceContext
}

func Mount(mux *http.ServeMux, svcCtx *svc.ServiceContext) {
	api.HandlerWithOptions(&server{svcCtx: svcCtx}, api.StdHTTPServerOptions{
		BaseRouter: mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	})
}

func (s *server) Double(w http.ResponseWriter, r *http.Request) {
	var req api.DoubleRequest
	if !web.Decode(w, r, s.svcCtx.Config.MaxBytes, &req) {
		return
	}

	l := logic.NewDoubleLogic(r.Context(), s.svcCtx)
	resp, err := l.Double(&req)
	if err != nil {
		web.Error(w, err)
		return
	}
	web.JSON(w, http.StatusOK, resp, "")
}
