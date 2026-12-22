// Code scaffolded by goctl. Safe to edit.
// goctl 1.11.0

package handler

import (
	"context"
	"errors"
	"net/http"

	"github.com/zeromicro/go-zero/rest/httpx"

	"example.com/backend/examples/rpc/quotes/internal/clients"
	"example.com/backend/examples/rpc/quotes/internal/logic"
	"example.com/backend/examples/rpc/quotes/internal/svc"
	"example.com/backend/examples/rpc/quotes/internal/types"
	"example.com/backend/internal/platform/web"
)

func QuoteHandler(svcCtx *svc.ServiceContext) http.HandlerFunc {
	rates := clients.Rates{Client: svcCtx.Rates}
	quotes := logic.QuoteLogic{LookupRate: rates.LookupRate}
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.QuoteRequest
		if !web.Decode(w, r, svcCtx.Config.MaxBytes, &req) {
			return
		}
		if req.Source == nil || req.Tier == nil || req.AmountCents == nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		price, err := quotes.Quote(r.Context(), *req.Source, *req.Tier, *req.AmountCents)
		if err != nil {
			switch {
			case errors.Is(err, logic.ErrInvalidRequest):
				web.Problem(w, http.StatusBadRequest)
			case errors.Is(err, logic.ErrInvalidReply):
				web.Problem(w, http.StatusBadGateway)
			case errors.Is(err, logic.ErrUnavailable):
				web.Problem(w, http.StatusServiceUnavailable)
			case errors.Is(err, context.DeadlineExceeded):
				web.Problem(w, http.StatusGatewayTimeout)
			default:
				web.Problem(w, http.StatusInternalServerError)
			}
			return
		}
		httpx.OkJsonCtx(r.Context(), w, types.QuoteResponse{
			Source:      *req.Source,
			Tier:        *req.Tier,
			AmountCents: *req.AmountCents,
			RateBps:     price.RateBPS,
			FeeCents:    price.FeeCents,
		})
	}
}
