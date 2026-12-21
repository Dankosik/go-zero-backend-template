package handler

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/examples/messaging/orders/internal/logic"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/web"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
)

type input struct {
	ProductID     string `json:"productId"`
	Quantity      int32  `json:"quantity"`
	AmountMinor   *int64 `json:"amountMinor"`
	Currency      string `json:"currency"`
	OfferRevision int64  `json:"offerRevision"`
}

type Buyer struct {
	TenantID    uuid.UUID
	PrincipalID uuid.UUID
	CanOrder    func(uuid.UUID) bool
}

func Register(server *rest.Server, drafts *logic.Drafts, limit int64, authorize func(*http.Request) Buyer) {
	server.AddRoutes([]rest.Route{{Method: http.MethodPost, Path: "/v1/drafts", Handler: func(w http.ResponseWriter, r *http.Request) {
		buyer := authorize(r)
		if buyer.TenantID == uuid.Nil || buyer.PrincipalID == uuid.Nil {
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		if buyer.CanOrder == nil {
			web.Problem(w, http.StatusForbidden)
			return
		}
		key, err := idempotency.Key(r.Header)
		if err != nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var body input
		if !web.Decode(w, r, limit, &body) {
			return
		}
		id, err := uuid.Parse(body.ProductID)
		if err != nil || id == uuid.Nil || id.String() != body.ProductID || body.Quantity < 1 || body.AmountMinor == nil ||
			*body.AmountMinor < 0 || body.Currency != "USD" || body.OfferRevision < 1 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		if !buyer.CanOrder(id) {
			web.Problem(w, http.StatusForbidden)
			return
		}
		req := repository.Request{
			TenantID:    buyer.TenantID.String(),
			PrincipalID: buyer.PrincipalID.String(),
			Key:         key, Intent: repository.Intent{
				ProductID: body.ProductID, Quantity: body.Quantity, AmountMinor: *body.AmountMinor,
				Currency: body.Currency, OfferRevision: body.OfferRevision,
			},
		}
		result, err := drafts.Create(r.Context(), req)
		var mismatch *repository.Mismatch
		switch {
		case err == nil:
			httpx.WriteJsonCtx(r.Context(), w, http.StatusCreated, result)
		case errors.Is(err, repository.ErrUnknown):
			web.OutcomeUnknown(w)
		case errors.As(err, &mismatch):
			if !buyer.CanOrder(mismatch.SavedProduct) {
				web.Problem(w, http.StatusForbidden)
				return
			}
			web.PayloadMismatch(w)
		case errors.Is(err, logic.ErrInProgress):
			web.InProgress(w)
		case errors.Is(err, logic.ErrConflict):
			web.VersionConflict(w)
		case errors.Is(err, logic.ErrInvalidReply):
			web.Problem(w, http.StatusBadGateway)
		case errors.Is(err, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded):
			web.Problem(w, http.StatusGatewayTimeout)
		default:
			web.DependencyUnavailable(w)
		}
	}}})
}
