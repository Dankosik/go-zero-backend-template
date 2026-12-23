package handler

import (
	"context"
	"errors"
	"net/http"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"

	"example.com/backend/examples/messaging/orders/internal/logic"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

type input struct {
	ProductID     string `json:"productId"`
	Quantity      int32  `json:"quantity"`
	AmountMinor   *int64 `json:"amountMinor"`
	Currency      string `json:"currency"`
	OfferRevision int64  `json:"offerRevision"`
}

type cancelInput struct {
	DraftID          string `path:"draftId"`
	ExpectedRevision *int64 `json:"expectedRevision"`
}

type Buyer struct {
	TenantID    uuid.UUID
	PrincipalID uuid.UUID
	CanOrder    func(uuid.UUID) bool
}

func authorizeBuyer(w http.ResponseWriter, r *http.Request, authorize func(*http.Request) Buyer) (Buyer, string, bool) {
	buyer := authorize(r)
	if buyer.TenantID == uuid.Nil || buyer.PrincipalID == uuid.Nil {
		web.Problem(w, http.StatusUnauthorized)
		return Buyer{}, "", false
	}
	if buyer.CanOrder == nil {
		web.Problem(w, http.StatusForbidden)
		return Buyer{}, "", false
	}
	key, err := idempotency.Key(r.Header)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return Buyer{}, "", false
	}
	return buyer, key, true
}

func Register(server *rest.Server, drafts *logic.Drafts, limit int64, authorize func(*http.Request) Buyer) {
	server.AddRoutes([]rest.Route{
		{Method: http.MethodPost, Path: "/v1/drafts", Handler: createDraftHandler(drafts, limit, authorize)},
		{Method: http.MethodPost, Path: "/v1/drafts/:draftId/cancel", Handler: cancelDraftHandler(drafts, limit, authorize)},
	})
}

func createDraftHandler(drafts *logic.Drafts, limit int64, authorize func(*http.Request) Buyer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		buyer, key, ok := authorizeBuyer(w, r, authorize)
		if !ok {
			return
		}
		var body input
		if !web.Decode(w, r, limit, &body) {
			return
		}
		id, ok := strict.ParseUUID(body.ProductID)
		if !ok || body.Quantity < 1 || body.AmountMinor == nil ||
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
			Key:         key,
			Intent: repository.Intent{
				ProductID: body.ProductID, Quantity: body.Quantity, AmountMinor: *body.AmountMinor,
				Currency: body.Currency, OfferRevision: body.OfferRevision,
			},
		}
		result, err := drafts.Create(r.Context(), req)
		if mismatch, ok := errors.AsType[*repository.MismatchError](err); ok {
			if !buyer.CanOrder(mismatch.SavedProduct) {
				web.Problem(w, http.StatusForbidden)
				return
			}
			web.PayloadMismatch(w)
			return
		}
		switch {
		case err == nil:
			web.JSON(w, http.StatusCreated, result, "")
		case errors.Is(err, repository.ErrUnknown):
			web.OutcomeUnknown(w)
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
	}
}

func cancelDraftHandler(drafts *logic.Drafts, limit int64, authorize func(*http.Request) Buyer) http.HandlerFunc {
	bindCancel := web.Bind[cancelInput]()
	return func(w http.ResponseWriter, r *http.Request) {
		buyer, key, ok := authorizeBuyer(w, r, authorize)
		if !ok {
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		req := repository.CancelRequest{
			TenantID:    buyer.TenantID.String(),
			PrincipalID: buyer.PrincipalID.String(),
			Key:         key,
			CanOrder:    buyer.CanOrder,
		}
		opRef := req.Scope().Ref()
		web.ObserveOperation(w, opRef, "")
		ctx := local.WithOperationRef(r.Context(), opRef)
		var body cancelInput
		if !bindCancel(w, r, limit, &body) {
			return
		}
		if body.ExpectedRevision == nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		req.Intent = repository.CancelIntent{
			DraftID:          body.DraftID,
			ExpectedRevision: *body.ExpectedRevision,
		}
		if !req.Intent.Valid() {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		result, outcome, err := drafts.Store.Cancel(ctx, req)
		if err == nil {
			web.ObserveOperation(w, opRef, local.OperationOutcome(outcome))
			web.JSON(w, http.StatusOK, result, "")
			return
		}
		web.ObserveOperation(w, opRef, repository.CancelOperationOutcome(err))
		switch {
		case errors.Is(err, repository.ErrUnknown), errors.Is(err, idempotency.ErrUnresolved):
			web.OutcomeUnknown(w)
		case errors.Is(err, idempotency.ErrMismatch):
			web.PayloadMismatch(w)
		case errors.Is(err, repository.ErrForbidden):
			web.Problem(w, http.StatusForbidden)
		case errors.Is(err, repository.ErrNotFound):
			web.Problem(w, http.StatusNotFound)
		case errors.Is(err, repository.ErrExpired):
			web.Problem(w, http.StatusConflict)
		case errors.Is(err, repository.ErrVersionConflict):
			web.VersionConflict(w)
		case errors.Is(err, repository.ErrInvalidInput):
			web.Problem(w, http.StatusBadRequest)
		case errors.Is(err, repository.ErrInvariant):
			web.Problem(w, http.StatusInternalServerError)
		case errors.Is(err, repository.ErrUnavailable):
			web.DependencyUnavailable(w)
		case errors.Is(err, context.DeadlineExceeded):
			web.Problem(w, http.StatusGatewayTimeout)
		default:
			web.DependencyUnavailable(w)
		}
	}
}
