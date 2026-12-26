package pgproblem

import (
	"context"
	"errors"
	"net/http"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/idempotency/command"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"
)

func Handle(ctx context.Context, w http.ResponseWriter, err error) bool {
	if err == nil {
		return false
	}
	kind, _ := postgres.Classify(context.WithoutCancel(ctx), err)
	switch {
	case command.IsOutcomeUnknown(err):
		web.OutcomeUnknown(w)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, idempotency.ErrInProgress):
		web.InProgress(w)
	case errors.Is(ctx.Err(), context.Canceled):
		return true
	case kind == postgres.Timeout:
		web.Problem(w, http.StatusGatewayTimeout)
	case kind == postgres.Unavailable, kind == postgres.Target, errors.Is(err, postgres.ErrCommitAborted):
		web.DependencyUnavailable(w)
	default:
		return false
	}
	return true
}
