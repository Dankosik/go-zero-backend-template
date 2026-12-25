package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"example.com/backend/examples/inventory/internal/stock"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

type Authenticate func(*http.Request) (stock.Actor, bool)

type reserveBody struct {
	OrderID  string `json:"orderId"`
	SKU      string `json:"sku"`
	Quantity *int64 `json:"quantity"`
}

type decisionBody struct {
	OrderID     string `json:"orderId"`
	Reason      string `json:"reason"`
	EvidenceRef string `json:"evidenceRef"`
}

func Register(mux *http.ServeMux, store stock.Store, limit int64, authenticate Authenticate) {
	mux.HandleFunc("POST /v1/reservations", reserveHandler(store, limit, authenticate))
	mux.HandleFunc("POST /v1/reservations/{id}/confirm", decisionHandler(store, limit, authenticate, stock.OutcomeConfirmed))
	mux.HandleFunc("POST /v1/reservations/{id}/release", decisionHandler(store, limit, authenticate, stock.OutcomeReleased))
	mux.HandleFunc("GET /v1/reservations/{id}", getHandler(store, authenticate))
}

func reserveHandler(store stock.Store, limit int64, authenticate Authenticate) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		actor, ok := authenticateActor(w, r, authenticate)
		if !ok {
			return
		}
		key, ok := parseOperationKey(w, r)
		if !ok {
			return
		}
		if r.URL.RawQuery != "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var body reserveBody
		if !web.Decode(w, r, limit, &body) {
			return
		}
		orderID, ok := strict.ParseUUID(body.OrderID)
		if !ok || body.SKU == "" || body.Quantity == nil || *body.Quantity <= 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		res, _, err := store.Reserve(r.Context(), actor, stock.ReserveRequest{
			OrderID:  orderID,
			SKU:      body.SKU,
			Quantity: *body.Quantity,
			Key:      key,
		})
		if err != nil {
			writeError(w, r, err)
			return
		}
		web.JSON(w, http.StatusCreated, res, "/v1/reservations/"+res.ID.String())
	}
}

func decisionHandler(
	store stock.Store,
	limit int64,
	authenticate Authenticate,
	outcome stock.Outcome,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		actor, ok := authenticateActor(w, r, authenticate)
		if !ok {
			return
		}
		key, ok := parseOperationKey(w, r)
		if !ok {
			return
		}
		if r.URL.RawQuery != "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var in decisionBody
		if !web.Decode(w, r, limit, &in) {
			return
		}
		reservationID, okID := strict.ParseUUID(r.PathValue("id"))
		orderID, okOrder := strict.ParseUUID(in.OrderID)
		reason := stock.Reason(in.Reason)
		if !okID || !okOrder || !stock.ValidReason(outcome, reason) || in.EvidenceRef == "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		req := stock.DecisionRequest{
			ReservationID: reservationID,
			OrderID:       orderID,
			Key:           key,
			Reason:        reason,
			EvidenceRef:   in.EvidenceRef,
		}
		var (
			dec stock.Decision
			err error
		)
		if outcome == stock.OutcomeConfirmed {
			dec, err = store.Confirm(r.Context(), actor, req)
		} else {
			dec, err = store.Release(r.Context(), actor, req)
		}
		if err != nil {
			writeError(w, r, err)
			return
		}
		web.JSON(w, http.StatusOK, dec, "")
	}
}

func getHandler(
	store stock.Store,
	authenticate Authenticate,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		actor, ok := authenticateActor(w, r, authenticate)
		if !ok {
			return
		}
		if !web.NoBody(w, r) {
			return
		}
		id, ok := strict.ParseUUID(r.PathValue("id"))
		if !ok || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		res, err := store.Get(r.Context(), actor, id)
		if err != nil {
			writeError(w, r, err)
			return
		}
		web.JSON(w, http.StatusOK, res, "")
	}
}

func authenticateActor(w http.ResponseWriter, r *http.Request, authenticate Authenticate) (stock.Actor, bool) {
	if authenticate == nil {
		web.Problem(w, http.StatusUnauthorized)
		return stock.Actor{}, false
	}
	actor, ok := authenticate(r)
	if !ok || !actor.Valid() {
		web.Problem(w, http.StatusUnauthorized)
		return stock.Actor{}, false
	}
	return actor, true
}

func parseOperationKey(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	raw, err := idempotency.Key(r.Header)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return uuid.Nil(), false
	}
	key, err := uuid.Parse(raw)
	if err != nil || key == uuid.Nil() {
		web.Problem(w, http.StatusBadRequest)
		return uuid.Nil(), false
	}
	return key, true
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		web.OutcomeUnknown(w)
	case errors.Is(err, stock.ErrInvalidInput):
		web.Problem(w, http.StatusBadRequest)
	case errors.Is(err, stock.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, stock.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, stock.ErrUnavailable), errors.Is(err, stock.ErrAlreadyConfirmed), errors.Is(err, stock.ErrAlreadyReleased):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, stock.ErrDependencyTimeout), errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, stock.ErrDependencyUnavailable), errors.Is(err, postgres.ErrTarget), errors.Is(err, postgres.ErrCommitAborted):
		web.DependencyUnavailable(w)
	case errors.Is(err, context.Canceled):
		if r.Context().Err() == nil {
			web.Problem(w, http.StatusInternalServerError)
		}
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
