package delegation

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/web"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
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

func WriteRPCWriteProblem(w http.ResponseWriter, r *http.Request, creds Credentials, trailer metadata.MD, now func() time.Time, err error) {
	if now == nil {
		now = time.Now
	}
	switch status.Code(err) {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.ObserveAccess(w, "user", "action_denied")
		web.Problem(w, http.StatusForbidden)
	case codes.FailedPrecondition:
		web.ObserveAccess(w, "user", "allowed")
		web.PayloadMismatch(w)
	case codes.Unauthenticated:
		if !creds.Access.ExpiresAt.After(now()) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.DependencyUnavailable(w)
	case codes.Unavailable, codes.ResourceExhausted:
		if Uncommitted(trailer) {
			web.DependencyUnavailable(w)
			return
		}
		web.OutcomeUnknown(w)
	case codes.DeadlineExceeded:
		if Uncommitted(trailer) {
			web.Problem(w, http.StatusGatewayTimeout)
			return
		}
		web.OutcomeUnknown(w)
	case codes.Canceled:
		if r.Context().Err() != nil {
			return
		}
		web.OutcomeUnknown(w)
	default:
		web.OutcomeUnknown(w)
	}
}

func WriteRPCReadProblem(w http.ResponseWriter, r *http.Request, creds Credentials, trailer metadata.MD, now func() time.Time, err error) {
	if now == nil {
		now = time.Now
	}
	switch status.Code(err) {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.ObserveAccess(w, "user", "action_denied")
		web.Problem(w, http.StatusForbidden)
	case codes.NotFound:
		web.ObserveAccess(w, "user", "resource_denied")
		web.Problem(w, http.StatusNotFound)
	case codes.Unauthenticated:
		if !creds.Access.ExpiresAt.After(now()) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.DependencyUnavailable(w)
	case codes.Unavailable:
		web.DependencyUnavailable(w)
	case codes.ResourceExhausted:
		if Uncommitted(trailer) {
			web.DependencyUnavailable(w)
			return
		}
		web.Problem(w, http.StatusBadGateway)
	case codes.DeadlineExceeded:
		web.Problem(w, http.StatusGatewayTimeout)
	case codes.Canceled:
		if r.Context().Err() != nil {
			return
		}
		web.Problem(w, http.StatusInternalServerError)
	default:
		web.Problem(w, http.StatusInternalServerError)
	}
}
