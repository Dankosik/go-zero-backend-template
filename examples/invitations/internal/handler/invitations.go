package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"uuid"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const maxInvitationBytes = 4096

type actorCtxKey struct{}

type server struct {
	svc   *svc.ServiceContext
	limit int64
}

func Mount(mux *http.ServeMux, s *svc.ServiceContext) {
	srv := &server{svc: s, limit: min(s.MaxBytes, maxInvitationBytes)}
	routes := api.ServerInterfaceWrapper{
		Handler: srv,
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	}
	routes.Register(web.MustProtect(mux, map[string]web.RoutePolicy{
		"createInvitation": srv.policy(svc.CreateInvitation),
		"getInvitation":    srv.policy(svc.GetInvitation),
	}))
}

func (s *server) policy(action svc.Action) web.RoutePolicy {
	return web.RoutePolicy{Scopes: action.RequiredScopes(), Protect: func(next http.Handler) http.Handler {
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			actor, err := s.svc.Authorize(r.Context(), action)
			if err != nil {
				problem(r.Context(), w, err)
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), actorCtxKey{}, actor)))
		})
		if s.svc.Auth != nil {
			return s.svc.Auth(h)
		}
		return h
	}}
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, _ api.CreateInvitationParams) {
	actor, ok := r.Context().Value(actorCtxKey{}).(svc.Actor)
	if !ok {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	key, err := idempotency.Key(r.Header)
	if err != nil {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	opRef := idempotency.Scope{
		TenantID: actor.TenantID, PrincipalID: actor.PrincipalID,
		Operation: string(svc.CreateInvitation), Key: key,
	}.Ref()
	ctx := correlation.WithOperationRef(r.Context(), opRef)
	var req api.CreateInvitationRequest
	if !web.Decode(w, r, s.limit, &req) {
		return
	}
	if req.Email == nil || !strict.ValidBareEmail(*req.Email) {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	if !svc.CanInviteEmail(*req.Email) {
		slog.InfoContext(ctx, "create invitation", slog.String("op_outcome", string(idempotency.OutcomeDenied)))
		web.Problem(w, http.StatusForbidden)
		return
	}

	created, outcome, err := s.svc.Create(ctx, actor, key, *req.Email)
	if err != nil {
		slog.InfoContext(ctx, "create invitation", slog.String("op_outcome", svc.OperationOutcome(err)))
		problem(ctx, w, err)
		return
	}
	slog.InfoContext(ctx, "create invitation", slog.String("op_outcome", string(outcome)))
	web.JSON(w, http.StatusCreated, created, "/v1/invitations/"+created.ID)
}

func (s *server) GetInvitation(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	actor, ok := r.Context().Value(actorCtxKey{}).(svc.Actor)
	if !ok {
		web.Problem(w, http.StatusInternalServerError)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	rawID := r.PathValue("id")
	if id == uuid.Nil() || id.String() != rawID || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}

	invitation, err := s.svc.Get(r.Context(), actor, rawID)
	if errors.Is(err, svc.ErrForbidden) {
		err = svc.ErrNotFound
	}
	if err != nil {
		problem(r.Context(), w, err)
		return
	}
	web.JSON(w, http.StatusOK, invitation, "")
}

func problem(ctx context.Context, w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		web.OutcomeUnknown(w)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, svc.ErrInProgress):
		web.InProgress(w)
	case errors.Is(err, svc.ErrMissingCaller):
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, svc.ErrDependencyUnavailable):
		svc.RecordSourceError(ctx, err)
		web.DependencyUnavailable(w)
	case errors.Is(err, svc.ErrDependencyTimeout):
		svc.RecordSourceError(ctx, err)
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
