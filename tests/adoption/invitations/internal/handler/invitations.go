package handler

import (
	"errors"
	"net/http"
	"net/mail"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/invitations/internal/svc"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/google/uuid"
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
		var req types.CreateInvitationRequest
		if !web.Decode(w, r, limit, &req) {
			return
		}
		if req.Email == nil || !validEmail(*req.Email) {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		created, err := s.Create(r.Context(), actor, key, *req.Email)
		if err != nil {
			problem(w, err)
			return
		}
		web.JSON(w, http.StatusCreated, created, "/v1/invitations/"+created.ID)
	}
}

func validEmail(email string) bool {
	addr, err := mail.ParseAddress(email)
	return err == nil && addr.Name == "" && addr.Address == email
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
		id, err := uuid.Parse(req.ID)
		if err != nil || id == uuid.Nil || id.String() != req.ID || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}

		invitation, err := s.Get(r.Context(), actor, req.ID)
		if err != nil {
			problem(w, err)
			return
		}
		web.JSON(w, http.StatusOK, invitation, "")
	}
}

func problem(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown), errors.Is(err, idempotency.ErrUnresolved):
		web.OutcomeUnknown(w)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, svc.ErrInProgress):
		web.InProgress(w)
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
		web.Problem(w, http.StatusInternalServerError)
	}
}
