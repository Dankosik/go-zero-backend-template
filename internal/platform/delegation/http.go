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

// RPCFailure carries the inputs needed to translate a downstream delegated gRPC error
// into an HTTP problem response.
//
// Pass the Credentials and response Trailer metadata from the same RPC, using
// grpc.Trailer(&trailer) to collect the metadata. For codes.Unauthenticated,
// ExpiresAt at or before Now yields HTTP 401, and a later ExpiresAt yields
// HTTP 503. The comparison uses no clock skew. Zero Creds yields HTTP 401
// and a nil Now defaults to time.Now.
//
// For write RPCs the uncommitted trailer marker maps codes.Unavailable and
// codes.ResourceExhausted to HTTP 503 and codes.DeadlineExceeded to HTTP 504.
// It maps codes.Internal and codes.Canceled with a live caller to HTTP 500
// internal. With no marker, including a nil Trailer, these write failures yield
// OutcomeUnknown. A write RPC returning codes.Canceled after the incoming
// request context is done produces no response regardless of the marker.
// For read RPCs the marker maps codes.ResourceExhausted to HTTP 503.
// Without it, that read failure yields HTTP 502.
type RPCFailure struct {
	Err     error
	Creds   Credentials
	Trailer metadata.MD
	Now     func() time.Time
}

func WriteRPCWriteProblem(w http.ResponseWriter, r *http.Request, f RPCFailure) {
	switch code := status.Code(f.Err); code {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case codes.FailedPrecondition:
		web.PayloadMismatch(w)
	case codes.Unauthenticated:
		writeUnauthenticated(w, f)
	case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded, codes.Canceled, codes.Internal:
		if code == codes.Canceled && r.Context().Err() != nil {
			return
		}
		if !peer.Uncommitted(f.Trailer) {
			web.OutcomeUnknown(w)
			return
		}
		switch code {
		case codes.Unavailable, codes.ResourceExhausted:
			web.DependencyUnavailable(w)
		case codes.DeadlineExceeded:
			web.Problem(w, http.StatusGatewayTimeout)
		default:
			web.Problem(w, http.StatusInternalServerError)
		}
	default:
		web.OutcomeUnknown(w)
	}
}

func WriteRPCReadProblem(w http.ResponseWriter, r *http.Request, f RPCFailure) {
	switch status.Code(f.Err) {
	case codes.InvalidArgument:
		web.Problem(w, http.StatusBadRequest)
	case codes.PermissionDenied:
		web.Problem(w, http.StatusForbidden)
	case codes.NotFound:
		web.Problem(w, http.StatusNotFound)
	case codes.Unauthenticated:
		writeUnauthenticated(w, f)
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

func writeUnauthenticated(w http.ResponseWriter, f RPCFailure) {
	now := f.Now
	if now == nil {
		now = time.Now
	}
	if !f.Creds.Access.ExpiresAt.After(now()) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		web.Problem(w, http.StatusUnauthorized)
		return
	}
	web.DependencyUnavailable(w)
}
