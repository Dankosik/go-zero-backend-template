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
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

type staffKey struct{}

type server struct {
	svc *svc.ServiceContext
}

func Mount(mux *http.ServeMux, s *svc.ServiceContext) {
	srv := &server{svc: s}
	routes := api.ServerInterfaceWrapper{
		Handler: srv,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	}
	read := srv.staffPolicy(svc.ReadScopes()...)
	routes.Register(web.MustProtect(mux, map[string]web.RoutePolicy{
		api.OperationCountReservations: read,
		api.OperationGetReservation:    read,
		api.OperationCreateReservation: srv.staffPolicy(svc.CreateScopes()...),
	}))
}

func (s *server) staffPolicy(scopes ...string) web.RoutePolicy {
	return web.RoutePolicy{Scopes: scopes, Protect: func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			caller, ok := identity.Caller(r.Context())
			if !ok {
				web.Problem(w, http.StatusInternalServerError)
				return
			}
			for _, scope := range scopes {
				if !caller.HasScope(scope) {
					web.Problem(w, http.StatusForbidden)
					return
				}
			}
			member, ok := lookupStaff(w, r, s.svc)
			if !ok {
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), staffKey{}, member)))
		})
	}}
}

func requireStaff(w http.ResponseWriter, r *http.Request, s *svc.ServiceContext) (svc.Staff, bool) {
	if member, ok := r.Context().Value(staffKey{}).(svc.Staff); ok {
		return member, true
	}
	return lookupStaff(w, r, s)
}

func lookupStaff(w http.ResponseWriter, r *http.Request, s *svc.ServiceContext) (svc.Staff, bool) {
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
	return (&server{svc: s}).getReservation
}

func (s *server) GetReservation(w http.ResponseWriter, r *http.Request, _ uuid.UUID) {
	s.getReservation(w, r)
}

func (s *server) getReservation(w http.ResponseWriter, r *http.Request) {
	member, ok := requireStaff(w, r, s.svc)
	if !ok || !web.NoBody(w, r) {
		return
	}
	rawID := r.PathValue("id")
	id, valid := strict.ParseUUID(rawID)
	if !valid || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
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
	member, ok := requireStaff(w, r, s.svc)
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
	if pgproblem.Handle(r.Context(), w, err) {
		return
	}
	switch {
	case errors.Is(err, identity.ErrInvalid):
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, svc.ErrRoomDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrOccupied):
		web.Problem(w, http.StatusConflict)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
