// Code scaffolded by goctl. Safe to edit.
// goctl 1.11.0

package handler

import (
	"net/http"

	"example.com/backend/internal/platform/web"
	"example.com/backend/services/standalone/internal/logic"
	"example.com/backend/services/standalone/internal/svc"
	"example.com/backend/services/standalone/internal/types"

	"github.com/zeromicro/go-zero/rest/httpx"
)

func DoubleHandler(svcCtx *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.DoubleRequest
		if !web.Decode(w, r, svcCtx.Config.MaxBytes, &req) {
			return
		}

		l := logic.NewDoubleLogic(r.Context(), svcCtx)
		resp, err := l.Double(&req)
		if err != nil {
			code := http.StatusInternalServerError
			if problem, ok := err.(interface{ HTTPStatus() int }); ok {
				code = problem.HTTPStatus()
			}
			web.Problem(w, code)
			return
		}
		httpx.OkJsonCtx(r.Context(), w, resp)
	}
}
