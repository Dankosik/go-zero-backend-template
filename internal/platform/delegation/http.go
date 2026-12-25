package delegation

import (
	"context"
	"errors"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/peer"
	"example.com/backend/internal/platform/web"
)

// WriteExchangeProblem translates an Exchanger.Exchange error into an HTTP problem response.
func WriteExchangeProblem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, context.Canceled) && r.Context().Err() != nil:
		return
	case errors.Is(err, ErrMissingSubject):
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, identity.ErrExpired), errors.Is(err, identity.ErrInvalid):
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, ErrScopeDenied), errors.Is(err, ErrExchangeDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, ErrInvalidReply):
		web.Problem(w, http.StatusBadGateway)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	default:
		web.DependencyUnavailable(w)
	}
}

type RPCFailure struct {
	Err     error
	Creds   Credentials
	Trailer metadata.MD
	Now     func() time.Time
}

func WriteRPCWriteProblem(w http.ResponseWriter, r *http.Request, f RPCFailure) {
	now := f.Now
	if now == nil {
		now = time.Now
	}
	switch status.Code(f.Err) {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case codes.FailedPrecondition:
		web.PayloadMismatch(w)
	case codes.Unauthenticated:
		if !f.Creds.Access.ExpiresAt.After(now()) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.DependencyUnavailable(w)
	case codes.Unavailable, codes.ResourceExhausted:
		if peer.Uncommitted(f.Trailer) {
			web.DependencyUnavailable(w)
			return
		}
		web.OutcomeUnknown(w)
	case codes.DeadlineExceeded:
		if peer.Uncommitted(f.Trailer) {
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

func WriteRPCReadProblem(w http.ResponseWriter, r *http.Request, f RPCFailure) {
	now := f.Now
	if now == nil {
		now = time.Now
	}
	switch status.Code(f.Err) {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case codes.NotFound:
		web.Problem(w, http.StatusNotFound)
	case codes.Unauthenticated:
		if !f.Creds.Access.ExpiresAt.After(now()) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.DependencyUnavailable(w)
	case codes.Unavailable:
		web.DependencyUnavailable(w)
	case codes.ResourceExhausted:
		if peer.Uncommitted(f.Trailer) {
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
