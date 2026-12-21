package handler

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func employee(w http.ResponseWriter, r *http.Request, s *svc.ServiceContext) (svc.Staff, bool) {
	id, err := s.Customer(r.Context())
	if errors.Is(err, pgx.ErrNoRows) {
		web.Problem(w, http.StatusForbidden)
		return svc.Staff{}, false
	}
	if err != nil {
		problem(w, r, err)
		return svc.Staff{}, false
	}
	member, err := svc.OfficeStaff(r.Context(), s.Pool, id)
	if errors.Is(err, pgx.ErrNoRows) {
		web.Problem(w, http.StatusForbidden)
		return svc.Staff{}, false
	}
	if err != nil {
		problem(w, r, err)
		return svc.Staff{}, false
	}
	return member, true
}

const visible = `FROM reservations r JOIN office_staff m USING (office)
	WHERE m.customer_id = $1 AND m.office = $2 AND
	((r.customer_id = $1 AND r.room = ANY(m.rooms)) OR r.room = ANY(m.manages))`

func GetReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	bind := web.Bind[types.GetReservationRequest]()
	return func(w http.ResponseWriter, r *http.Request) {
		member, ok := employee(w, r, s)
		var req types.GetReservationRequest
		if !ok || !bind(w, r, 0, &req) {
			return
		}
		id, err := uuid.Parse(req.ID)
		if err != nil || id == uuid.Nil || id.String() != req.ID || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		result := types.Reservation{ID: req.ID}
		err = s.Pool.QueryRow(r.Context(), "SELECT r.room "+visible+" AND r.reservation_id = $3",
			member.ID, member.Office, id).Scan(&result.Room)
		if errors.Is(err, pgx.ErrNoRows) {
			web.Problem(w, http.StatusNotFound)
			return
		}
		if err != nil {
			problem(w, r, err)
			return
		}
		web.JSON(w, http.StatusOK, result, "")
	}
}

func CreateReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok || !caller.HasScope("booking.write") {
			web.Problem(w, http.StatusForbidden)
			return
		}
		member, ok := employee(w, r, s)
		if !ok {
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
		id, err := svc.Reserve(r.Context(), s.Pool, member, key, req.Room)
		if err != nil {
			problem(w, r, err)
			return
		}
		web.JSON(w, http.StatusCreated, types.Created{ID: id}, "/v1/reservations/"+id)
	}
}

func problem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		web.OutcomeUnknown(w)
	case errors.Is(err, identity.ErrInvalid):
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, svc.ErrRoomDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrOccupied):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, context.Canceled):
		if r.Context().Err() == nil {
			web.Problem(w, http.StatusInternalServerError)
		}
	default:
		web.DependencyUnavailable(w)
	}
}
