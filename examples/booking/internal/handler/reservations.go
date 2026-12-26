package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/booking/internal/api"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

type server struct {
	svc              *svc.ServiceContext
	requireReadStaff func(http.ResponseWriter, *http.Request) (svc.Staff, bool)
	writes           *web.ActorPolicy[svc.Staff]
}

func Mount(mux *http.ServeMux, s *svc.ServiceContext) {
	reads := staffPolicy(s, svc.ReadScopes())
	srv := &server{
		svc:              s,
		requireReadStaff: reads.RequireActor,
		writes:           staffPolicy(s, svc.CreateScopes()),
	}
	routes := api.ServerInterfaceWrapper{
		Handler:          srv,
		ErrorHandlerFunc: web.BindingError,
	}
	read := reads.Route()
	routes.Register(web.MustProtect(mux, map[string]web.RoutePolicy{
		api.OperationCountReservations: read,
		api.OperationGetReservation:    read,
		api.OperationCreateReservation: srv.writes.Route(),
	}))
}

func staffPolicy(s *svc.ServiceContext, scopes []string) *web.ActorPolicy[svc.Staff] {
	return &web.ActorPolicy[svc.Staff]{
		Scopes: scopes,
		Authorize: func(ctx context.Context) (svc.Staff, error) {
			caller, ok := identity.Caller(ctx)
			if !ok {
				return svc.Staff{}, web.StatusError(http.StatusInternalServerError)
			}
			if !caller.HasAllScopes(scopes) {
				return svc.Staff{}, web.StatusError(http.StatusForbidden)
			}
			return lookupStaff(ctx, s)
		},
		Problem: problem,
	}
}

func lookupStaff(ctx context.Context, s *svc.ServiceContext) (svc.Staff, error) {
	id, err := s.Customer(ctx)
	if err != nil {
		return svc.Staff{}, err
	}
	return s.OfficeStaff(ctx, id)
}

func newBrowserReadServer(s *svc.ServiceContext) *server {
	return &server{
		svc: s,
		requireReadStaff: func(w http.ResponseWriter, r *http.Request) (svc.Staff, bool) {
			member, err := lookupStaff(r.Context(), s)
			if err != nil {
				problem(r.Context(), w, err)
				return svc.Staff{}, false
			}
			return member, true
		},
	}
}

func GetReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	return newBrowserReadServer(s).getReservation
}

func (s *server) GetReservation(w http.ResponseWriter, r *http.Request, _ uuid.UUID) {
	s.getReservation(w, r)
}

func (s *server) getReservation(w http.ResponseWriter, r *http.Request) {
	member, ok := s.requireReadStaff(w, r)
	if !ok || !web.NoBody(w, r) {
		return
	}
	rawID := r.PathValue("id")
	id, valid := strict.ParseUUID(rawID)
	if !valid || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	room, err := s.svc.GetReservation(r.Context(), member, id)
	if errors.Is(err, pgx.ErrNoRows) {
		web.Problem(w, http.StatusNotFound)
		return
	}
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, api.Reservation{ID: rawID, Room: room}, "")
}

func (s *server) CreateReservation(w http.ResponseWriter, r *http.Request, p api.CreateReservationParams) {
	if r.URL.RawQuery != "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	httpcommand.RunJSON(s.writes, w, r, p.IdempotencyKey, s.svc.MaxBytes, s.createReservation, writeCreated)
}

func (s *server) createReservation(ctx context.Context, member svc.Staff, key string, req api.CreateReservationJSONRequestBody) (string, error) {
	if req.Room == "" {
		return "", web.StatusError(http.StatusBadRequest)
	}
	return s.svc.Reserve(ctx, member, key, req.Room)
}

func writeCreated(w http.ResponseWriter, id string) {
	web.JSON(w, http.StatusCreated, api.Created{ID: id}, "/v1/reservations/"+id)
}

func problem(ctx context.Context, w http.ResponseWriter, err error) {
	if pgproblem.Handle(ctx, w, err) {
		return
	}
	switch {
	case errors.Is(err, identity.ErrInvalid):
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, pgx.ErrNoRows), errors.Is(err, svc.ErrRoomDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrOccupied):
		web.Problem(w, http.StatusConflict)
	default:
		web.Error(w, err)
	}
}
