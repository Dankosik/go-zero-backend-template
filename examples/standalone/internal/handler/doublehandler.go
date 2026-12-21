// Code scaffolded by goctl. Safe to edit.
// goctl 1.11.0

package handler

import (
	"net/http"

	"example.com/backend/examples/standalone/internal/logic"
	"example.com/backend/examples/standalone/internal/svc"
	"example.com/backend/examples/standalone/internal/types"
	"example.com/backend/internal/platform/web"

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
			web.Error(w, err)
			return
		}
		httpx.OkJsonCtx(r.Context(), w, resp)
	}
}
