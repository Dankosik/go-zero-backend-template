package delegation

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	writeOutcomeHeader = "write-outcome"
	outcomeUncommitted = "uncommitted"
)

func MarkUncommitted(ctx context.Context) {
	_ = grpc.SetTrailer(ctx, metadata.Pairs(writeOutcomeHeader, outcomeUncommitted))
}

func Uncommitted(trailer metadata.MD) bool {
	return slices.Contains(trailer.Get(writeOutcomeHeader), outcomeUncommitted)
}

func WriteExchangeProblem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled) && r.Context().Err() != nil:
		return
	case errors.Is(err, identity.ErrMissingSubject):
		web.ObserveAccess(w, "unknown", "missing_caller")
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, identity.ErrExpired), errors.Is(err, identity.ErrInvalid):
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, identity.ErrScopeDenied), errors.Is(err, identity.ErrExchangeDenied):
		web.ObserveAccess(w, "user", "action_denied")
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, identity.ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.DependencyUnavailable(w)
	}
}
