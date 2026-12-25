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
	"example.com/backend/internal/platform/identity/bearer"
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

type authorizedMux struct {
	*http.ServeMux
	s *svc.ServiceContext
}

func Mount(mux *http.ServeMux, s *svc.ServiceContext) {
	srv := &server{svc: s, limit: min(s.MaxBytes, maxInvitationBytes)}
	api.HandlerWithOptions(srv, api.StdHTTPServerOptions{
		BaseRouter: authorizedMux{ServeMux: mux, s: s},
		ErrorHandlerFunc: func(w http.ResponseWriter, _ *http.Request, _ error) {
			web.Problem(w, http.StatusBadRequest)
		},
	})
}

func (m authorizedMux) HandleFunc(pattern string, next func(http.ResponseWriter, *http.Request)) {
	var action svc.Action
	switch pattern {
	case http.MethodPost + " /v1/invitations":
		action = svc.CreateInvitation
	case http.MethodGet + " /v1/invitations/{id}":
		action = svc.GetInvitation
	default:
		m.Handle(pattern, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			web.Problem(w, http.StatusInternalServerError)
		}))
		return
	}
	var h http.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actor, err := m.s.Authorize(r.Context(), action)
		if err != nil {
			problem(r.Context(), w, err)
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), actorCtxKey{}, actor)))
	})
	if m.s.Auth != nil {
		h = m.s.Auth(h)
	}
	m.Handle(pattern, h)
}

func (s *server) actor(ctx context.Context, action svc.Action) (svc.Actor, error) {
	if actor, ok := ctx.Value(actorCtxKey{}).(svc.Actor); ok {
		return actor, nil
	}
	return s.svc.Authorize(ctx, action)
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, _ api.CreateInvitationParams) {
	actor, err := s.actor(r.Context(), svc.CreateInvitation)
	if err != nil {
		problem(r.Context(), w, err)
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
	actor, err := s.actor(r.Context(), svc.GetInvitation)
	if err != nil {
		problem(r.Context(), w, err)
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
	case errors.Is(err, svc.ErrReplayDenied), errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, svc.ErrDependencyUnavailable):
		if errors.Is(err, svc.ErrSourceUnavailable) {
			identity.RecordAuthSourceError(ctx, "source_unavailable")
		}
		web.DependencyUnavailable(w)
	case errors.Is(err, svc.ErrDependencyTimeout):
		if errors.Is(err, svc.ErrSourceTimeout) {
			identity.RecordAuthSourceError(ctx, "source_timeout")
		}
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
