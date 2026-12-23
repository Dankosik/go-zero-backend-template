package delegation

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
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
		web.ObserveAccess(w, local.CallerUnknown, local.AccessMissingCaller)
		web.Problem(w, http.StatusInternalServerError)
	case errors.Is(err, identity.ErrExpired), errors.Is(err, identity.ErrInvalid):
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, identity.ErrScopeDenied), errors.Is(err, identity.ErrExchangeDenied):
		web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, identity.ErrInvalidReply):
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
		web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
		web.Problem(w, http.StatusForbidden)
	case codes.FailedPrecondition:
		web.ObserveAccess(w, local.CallerUser, local.AccessAllowed)
		web.PayloadMismatch(w)
	case codes.Unauthenticated:
		if !f.Creds.Access.ExpiresAt.After(now()) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		web.DependencyUnavailable(w)
	case codes.Unavailable, codes.ResourceExhausted:
		if Uncommitted(f.Trailer) {
			web.DependencyUnavailable(w)
			return
		}
		web.OutcomeUnknown(w)
	case codes.DeadlineExceeded:
		if Uncommitted(f.Trailer) {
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
		web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
		web.Problem(w, http.StatusForbidden)
	case codes.NotFound:
		web.ObserveAccess(w, local.CallerUser, local.AccessResourceDenied)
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
		if Uncommitted(f.Trailer) {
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
