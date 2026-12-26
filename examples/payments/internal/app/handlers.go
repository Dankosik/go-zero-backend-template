package app

import (
	"errors"
	"log/slog"
	"net/http"

	"example.com/backend/examples/payments/internal/api"
	"example.com/backend/examples/payments/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const pollDelaySeconds = "1"

// The local demo shares one configured actor across requests. A product must
// authenticate each caller and authorize the order before accepting payment.
type demoServer struct {
	service *svc.Service
	actor   svc.Actor
	limit   int64
}

func (s *demoServer) StartPayment(w http.ResponseWriter, r *http.Request, _ api.StartPaymentParams) {
	key, err := idempotency.Key(r.Header)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	opRef := idempotency.Scope{
		TenantID:    s.actor.TenantID,
		PrincipalID: s.actor.PrincipalID,
		Operation:   svc.OperationStartPayment,
		Key:         key,
	}.Ref()
	ctx := correlation.WithOperationRef(r.Context(), opRef)
	var req api.StartPaymentRequest
	if !web.Decode(w, r, s.limit, &req) {
		return
	}
	if req.PaymentToken == nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	accepted, outcome, err := s.service.StartPayment(ctx, s.actor, key, svc.StartRequest{
		ReservationID: req.ReservationID, OrderID: req.OrderID,
		AmountMinor: req.AmountMinor, Currency: req.Currency,
		PaymentToken: *req.PaymentToken, PayBySeconds: req.PayBySeconds,
	})
	if err != nil {
		writeError(w, r, err)
		return
	}
	slog.InfoContext(ctx, "payment start", slog.String("op_outcome", string(outcome)))
	w.Header().Set("Retry-After", pollDelaySeconds)
	web.JSON(w, http.StatusAccepted, accepted, "/v1/payments/"+accepted.PaymentID)
}

func (s *demoServer) GetPayment(w http.ResponseWriter, r *http.Request, id api.Identifier) {
	if !web.NoBody(w, r) {
		return
	}
	if r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 || !strict.ValidUUID(id) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	view, err := s.service.GetPayment(r.Context(), s.actor, id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if view.Status == "pending" || view.Status == "processing" {
		w.Header().Set("Retry-After", pollDelaySeconds)
	}
	web.JSON(w, http.StatusOK, view, "")
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	if pgproblem.Handle(r.Context(), w, err) {
		return
	}
	switch {
	case errors.Is(err, svc.ErrInvalid):
		web.Problem(w, http.StatusBadRequest)
	case errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrConflict):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, svc.ErrDependencyTimeout):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, svc.ErrDependencyUnavailable):
		web.DependencyUnavailable(w)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
