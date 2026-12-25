package handler

import (
	"context"
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

func employee(w http.ResponseWriter, r *http.Request, s *svc.ServiceContext) (svc.Staff, bool) {
	id, err := s.Customer(r.Context())
	if errors.Is(err, pgx.ErrNoRows) {
		web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
		web.Problem(w, http.StatusForbidden)
		return svc.Staff{}, false
	}
	if err != nil {
		problem(w, r, err)
		return svc.Staff{}, false
	}
	member, err := svc.OfficeStaff(r.Context(), s.Pool, id)
	if errors.Is(err, pgx.ErrNoRows) {
		web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
		web.Problem(w, http.StatusForbidden)
		return svc.Staff{}, false
	}
	if err != nil {
		problem(w, r, err)
		return svc.Staff{}, false
	}
	return member, true
}

func GetReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	bind := web.Bind[types.GetReservationRequest]()
	return func(w http.ResponseWriter, r *http.Request) {
		member, ok := employee(w, r, s)
		var req types.GetReservationRequest
		if !ok || !bind(w, r, 0, &req) {
			return
		}
		id, valid := strict.ParseUUID(req.ID)
		if !valid || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		room, err := svc.GetReservation(r.Context(), s.Pool, member, id)
		if errors.Is(err, pgx.ErrNoRows) {
			web.ObserveAccess(w, local.CallerUser, local.AccessResourceDenied)
			web.Problem(w, http.StatusNotFound)
			return
		}
		if err != nil {
			problem(w, r, err)
			return
		}
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.JSON(w, http.StatusOK, types.Reservation{ID: req.ID, Room: room}, "")
	}
}

func CreateReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok {
			web.ObserveAccess(w, local.CallerUnknown, local.AccessMissingCaller)
			web.Problem(w, http.StatusInternalServerError)
			return
		}
		if !caller.HasScope("booking.read") || !caller.HasScope("booking.write") {
			web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
			web.Problem(w, http.StatusForbidden)
			return
		}
		member, ok := employee(w, r, s)
		if !ok {
			return
		}
		if r.URL.RawQuery != "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		key, err := idempotency.Key(r.Header)
		if err != nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var req types.CreateReservationRequest
		if !web.Decode(w, r, s.MaxBytes, &req) {
			return
		}
		if req.Room == "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		id, err := svc.Reserve(r.Context(), s.Pool, member, key, req.Room, s.AfterReserve)
		if err != nil {
			problem(w, r, err)
			return
		}
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.JSON(w, http.StatusCreated, types.Created{ID: id}, "/v1/reservations/"+id)
	}
}

func problem(w http.ResponseWriter, r *http.Request, err error) {
	kind, _ := postgres.Classify(r.Context(), err)
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.OutcomeUnknown(w)
	case errors.Is(err, identity.ErrInvalid):
		web.ObserveAccess(w, local.CallerUnknown, local.AccessMissingCaller)
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, svc.ErrRoomDenied):
		web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrOccupied):
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, idempotency.ErrMismatch):
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.PayloadMismatch(w)
	case errors.Is(err, context.DeadlineExceeded) || kind == postgres.Timeout:
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, context.Canceled) || kind == postgres.Canceled:
		if r.Context().Err() == nil {
			web.Problem(w, http.StatusInternalServerError)
		}
	default:
		web.DependencyUnavailable(w)
	}
}
