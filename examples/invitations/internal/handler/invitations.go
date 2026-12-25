package handler

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/correlation"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const maxInvitationBytes = 4096

func CreateInvitationHandler(s *svc.ServiceContext) http.HandlerFunc {
	limit := min(s.MaxBytes, maxInvitationBytes)
	return func(w http.ResponseWriter, r *http.Request) {
		actor, err := s.Authorize(r.Context(), svc.CreateInvitation)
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
		var req types.CreateInvitationRequest
		if !web.Decode(w, r, limit, &req) {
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

		created, outcome, err := s.Create(ctx, actor, key, *req.Email)
		if err != nil {
			slog.InfoContext(ctx, "create invitation", slog.String("op_outcome", svc.OperationOutcome(err)))
			problem(ctx, w, err)
			return
		}
		slog.InfoContext(ctx, "create invitation", slog.String("op_outcome", string(outcome)))
		web.JSON(w, http.StatusCreated, created, "/v1/invitations/"+created.ID)
	}
}

func GetInvitationHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		actor, err := s.Authorize(r.Context(), svc.GetInvitation)
		if err != nil {
			problem(r.Context(), w, err)
			return
		}
		if !web.NoBody(w, r) {
			return
		}
		id := r.PathValue("id")
		if !strict.ValidUUID(id) || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		invitation, err := s.Get(r.Context(), actor, id)
		if errors.Is(err, svc.ErrForbidden) {
			err = svc.ErrNotFound
		}
		if err != nil {
			problem(r.Context(), w, err)
			return
		}
		web.JSON(w, http.StatusOK, invitation, "")
	}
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
