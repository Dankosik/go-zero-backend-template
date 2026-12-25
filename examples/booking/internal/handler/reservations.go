package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

type staffKey struct{}

type server struct {
	svc *svc.ServiceContext
}

type authorizedMux struct {
	*http.ServeMux
	s *svc.ServiceContext
}

func Mount(mux *http.ServeMux, s *svc.ServiceContext) {
	api.HandlerWithOptions(&server{svc: s}, api.StdHTTPServerOptions{
		BaseRouter: authorizedMux{ServeMux: mux, s: s},
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	})
}

func (m authorizedMux) HandleFunc(pattern string, next func(http.ResponseWriter, *http.Request)) {
	m.Handle(pattern, m.authorize(pattern, http.HandlerFunc(next)))
}

func (m authorizedMux) authorize(pattern string, next http.Handler) http.Handler {
	switch pattern {
	case http.MethodPost + " /v1/reservations":
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			caller, ok := identity.Caller(r.Context())
			if !ok {
				web.Problem(w, http.StatusInternalServerError)
				return
			}
			if !caller.HasScope("booking.read") || !caller.HasScope("booking.write") {
				web.Problem(w, http.StatusForbidden)
				return
			}
			member, ok := employee(w, r, m.s)
			if !ok {
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), staffKey{}, member)))
		})
	case http.MethodGet + " /v1/reservations/{id}", http.MethodGet + " /v1/reservations/count":
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			member, ok := employee(w, r, m.s)
			if !ok {
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), staffKey{}, member)))
		})
	default:
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			web.Problem(w, http.StatusInternalServerError)
		})
	}
}

func staffFromContext(w http.ResponseWriter, r *http.Request, s *svc.ServiceContext) (svc.Staff, bool) {
	if member, ok := r.Context().Value(staffKey{}).(svc.Staff); ok {
		return member, true
	}
	return employee(w, r, s)
}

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

func GetReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	srv := &server{svc: s}
	return func(w http.ResponseWriter, r *http.Request) {
		member, ok := employee(w, r, s)
		if !ok || !web.NoBody(w, r) {
			return
		}
		id, valid := strict.ParseUUID(r.PathValue("id"))
		if !valid {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		srv.GetReservation(w, r.WithContext(context.WithValue(r.Context(), staffKey{}, member)), id)
	}
}

func (s *server) GetReservation(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	member, ok := staffFromContext(w, r, s.svc)
	if !ok || !web.NoBody(w, r) {
		return
	}
	rawID := r.PathValue("id")
	if !strict.ValidUUID(rawID) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	room, err := svc.GetReservation(r.Context(), s.svc.Pool, member, id)
	if errors.Is(err, pgx.ErrNoRows) {
		web.Problem(w, http.StatusNotFound)
		return
	}
	if err != nil {
		problem(w, r, err)
		return
	}
	web.JSON(w, http.StatusOK, api.Reservation{ID: rawID, Room: room}, "")
}

func (s *server) CreateReservation(w http.ResponseWriter, r *http.Request, _ api.CreateReservationParams) {
	member, ok := staffFromContext(w, r, s.svc)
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
	var req api.CreateReservationRequest
	if !web.Decode(w, r, s.svc.MaxBytes, &req) {
		return
	}
	if req.Room == "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	id, err := svc.Reserve(r.Context(), s.svc.Pool, member, key, req.Room, s.svc.AfterReserve)
	if err != nil {
		problem(w, r, err)
		return
	}
	web.JSON(w, http.StatusCreated, api.Created{ID: id}, "/v1/reservations/"+id)
}

func problem(w http.ResponseWriter, r *http.Request, err error) {
	kind, _ := postgres.Classify(r.Context(), err)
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
