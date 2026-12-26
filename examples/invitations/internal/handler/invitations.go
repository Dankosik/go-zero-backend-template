package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/internal/platform/idempotency/httpcommand"
	"example.com/backend/internal/platform/idempotency/pgproblem"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const maxInvitationBytes = 4096

type server struct {
	svc           *svc.ServiceContext
	writes, reads *web.ActorPolicy[svc.Actor]
	maxBytes      int64
}

func Mount(mux *http.ServeMux, s *svc.ServiceContext) {
	srv := &server{
		svc:      s,
		writes:   Policy(s, svc.CreateInvitation),
		reads:    Policy(s, svc.GetInvitation),
		maxBytes: min(s.MaxBytes, maxInvitationBytes),
	}
	routes := api.ServerInterfaceWrapper{
		Handler:          srv,
		ErrorHandlerFunc: web.BindingError,
	}
	routes.Register(web.MustProtect(mux, map[string]web.RoutePolicy{
		api.OperationCreateInvitation: srv.writes.Route(),
		api.OperationGetInvitation:    srv.reads.Route(),
	}))
}

func Policy(s *svc.ServiceContext, action svc.Action) *web.ActorPolicy[svc.Actor] {
	return &web.ActorPolicy[svc.Actor]{
		Scopes:       action.RequiredScopes(),
		Authenticate: s.Auth,
		Authorize: func(ctx context.Context) (svc.Actor, error) {
			return s.Authorize(ctx, action)
		},
		Problem: problem,
	}
}

func (s *server) CreateInvitation(w http.ResponseWriter, r *http.Request, p api.CreateInvitationParams) {
	httpcommand.RunJSON(s.writes, w, r, p.IdempotencyKey, s.maxBytes, s.createInvitation, writeCreated)
}

func (s *server) createInvitation(ctx context.Context, actor svc.Actor, key string, req api.CreateInvitationJSONRequestBody) (api.Created, error) {
	if req.Email == nil || !strict.ValidBareEmail(*req.Email) {
		return api.Created{}, web.StatusError(http.StatusBadRequest)
	}
	created, _, err := s.svc.Create(ctx, actor, key, *req.Email)
	return created, err
}

func writeCreated(w http.ResponseWriter, created api.Created) {
	web.JSON(w, http.StatusCreated, created, "/v1/invitations/"+created.ID)
}

func (s *server) GetInvitation(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	actor, ok := s.reads.RequireActor(w, r)
	if !ok {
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
	svc.RecordSourceError(ctx, err)
	if pgproblem.Handle(ctx, w, err) {
		return
	}
	switch {
	case errors.Is(err, svc.ErrForbidden):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, svc.ErrDependencyUnavailable):
		web.DependencyUnavailable(w)
	case errors.Is(err, svc.ErrDependencyTimeout):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.Error(w, err)
	}
}
