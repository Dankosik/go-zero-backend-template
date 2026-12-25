package handler

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/examples/rpc/quotes/internal/api"
	"example.com/backend/examples/rpc/quotes/internal/clients"
	"example.com/backend/examples/rpc/quotes/internal/logic"
	"example.com/backend/examples/rpc/quotes/internal/svc"
	"example.com/backend/internal/platform/web"
)

type server struct {
	maxBytes int64
	quotes   logic.QuoteLogic
}

func Mount(mux *http.ServeMux, svcCtx *svc.ServiceContext) {
	rates := clients.Rates{Client: svcCtx.Rates}
	s := &server{
		maxBytes: svcCtx.Config.MaxBytes,
		quotes:   logic.QuoteLogic{LookupRate: rates.LookupRate},
	}
	api.HandlerWithOptions(s, api.StdHTTPServerOptions{
		BaseRouter: mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	})
}

func (s *server) CreateQuote(w http.ResponseWriter, r *http.Request) {
	var req api.QuoteRequest
	if !web.Decode(w, r, s.maxBytes, &req) {
		return
	}
	if req.Source == nil || req.Tier == nil || req.AmountCents == nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	price, err := s.quotes.Quote(r.Context(), *req.Source, *req.Tier, *req.AmountCents)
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
	web.JSON(w, http.StatusOK, api.QuoteResponse{
		Source:      *req.Source,
		Tier:        *req.Tier,
		AmountCents: *req.AmountCents,
		RateBps:     price.RateBPS,
		FeeCents:    price.FeeCents,
	}, "")
}
