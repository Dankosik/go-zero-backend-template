package mailapi

import (
	"errors"
	"net/http"
	"uuid"

	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/handler"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/internal/api"
	"example.com/backend/examples/invitations/jobs/producer"
	"example.com/backend/internal/platform/bearerapi"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/web"
)

func Mount() bearerapi.Mount[app.Config] {
	return app.Routes(svc.WithMail(producer.Attach), register)
}

func register(mux *http.ServeMux, service *svc.ServiceContext) {
	handler.Mount(mux, service)
	policy := handler.Policy(service, svc.ResendInvitation)
	routes := api.ServerInterfaceWrapper{
		Handler:          server{service, policy},
		ErrorHandlerFunc: web.BindingError,
	}
	routes.Register(web.MustProtect(mux, map[string]web.RoutePolicy{
		api.OperationResendInvitation: policy.Route(),
	}))
}

type server struct {
	service *svc.ServiceContext
	policy  *web.ActorPolicy[svc.Actor]
}

func (s server) ResendInvitation(w http.ResponseWriter, r *http.Request, id uuid.UUID, params api.ResendInvitationParams) {
	actor, ok := s.policy.RequireActor(w, r)
	if !ok {
		return
	}
	key, err := idempotency.ParseKey(params.IdempotencyKey)
	if err != nil || id == uuid.Nil() || id.String() != r.PathValue("id") || r.URL.RawQuery != "" {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	if !web.NoBody(w, r) {
		return
	}
	accepted, _, err := s.service.Resend(r.Context(), actor, key, id.String())
	switch {
	case errors.Is(err, svc.ErrResendLimited):
		web.RateLimited(w)
	case err != nil:
		s.policy.Problem(r.Context(), w, err)
	default:
		web.JSON(w, http.StatusAccepted, accepted, "/v1/invitations/"+accepted.InvitationID)
	}
}
