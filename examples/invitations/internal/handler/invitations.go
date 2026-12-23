package handler

import (
	"errors"
	"net/http"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const maxInvitationBytes = 4096

func CreateInvitationHandler(s *svc.ServiceContext) http.HandlerFunc {
	limit := min(s.MaxBytes, maxInvitationBytes)
	return func(w http.ResponseWriter, r *http.Request) {
		actor, err := s.Authorize(r.Context(), svc.CreateInvitation)
		if err != nil {
			problem(w, err)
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
		web.ObserveOperation(w, opRef, "")
		ctx := local.WithOperationRef(r.Context(), opRef)
		var req types.CreateInvitationRequest
		if !web.Decode(w, r, limit, &req) {
			return
		}
		if req.Email == nil || !strict.ValidBareEmail(*req.Email) {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		if !svc.CanInviteEmail(*req.Email) {
			web.ObserveAccess(w, local.CallerUser, local.AccessResourceDenied)
			web.ObserveOperation(w, opRef, local.OutcomeDenied)
			web.Problem(w, http.StatusForbidden)
			return
		}

		created, outcome, err := s.Create(ctx, actor, key, *req.Email)
		if err != nil {
			observeCreateError(w, opRef, err)
			problem(w, err)
			return
		}
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.ObserveOperation(w, opRef, local.OperationOutcome(outcome))
		web.JSON(w, http.StatusCreated, created, "/v1/invitations/"+created.ID)
	}
}

func GetInvitationHandler(s *svc.ServiceContext) http.HandlerFunc {
	bind := web.Bind[types.GetInvitationRequest]()
	return func(w http.ResponseWriter, r *http.Request) {
		actor, err := s.Authorize(r.Context(), svc.GetInvitation)
		if err != nil {
			problem(w, err)
			return
		}
		var req types.GetInvitationRequest
		if !bind(w, r, 0, &req) {
			return
		}
		if !strict.ValidUUID(req.ID) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		invitation, err := s.Get(r.Context(), actor, req.ID)
		if errors.Is(err, svc.ErrForbidden) {
			err = svc.ErrNotFound
		}
		if err != nil {
			problem(w, err)
			return
		}
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.JSON(w, http.StatusOK, invitation, "")
	}
}

func observeCreateError(w http.ResponseWriter, opRef string, err error) {
	web.ObserveOperation(w, opRef, svc.OperationOutcome(err))
}

func problem(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.OutcomeUnknown(w)
	case errors.Is(err, idempotency.ErrMismatch):
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.PayloadMismatch(w)
	case errors.Is(err, svc.ErrInProgress):
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.InProgress(w)
	case errors.Is(err, svc.ErrMissingCaller):
		web.ObserveAccess(w, local.CallerUnknown, local.AccessMissingCaller)
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, svc.ErrReplayDenied):
		web.ObserveAccess(w, local.CallerUser, local.AccessReplayDenied)
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrForbidden):
		web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, svc.ErrNotFound):
		web.ObserveAccess(w, local.CallerUser, local.AccessResourceDenied)
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, svc.ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, svc.ErrDependencyUnavailable):
		if errors.Is(err, svc.ErrSourceUnavailable) {
			web.ObserveAccess(w, local.CallerUser, local.AccessSourceUnavailable)
		}
		web.DependencyUnavailable(w)
	case errors.Is(err, svc.ErrDependencyTimeout):
		if errors.Is(err, svc.ErrSourceTimeout) {
			web.ObserveAccess(w, local.CallerUser, local.AccessSourceTimeout)
		}
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
