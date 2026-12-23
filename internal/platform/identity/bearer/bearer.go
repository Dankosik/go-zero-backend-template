package identity

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/zeromicro/go-zero/core/logx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

const SessionCookie = "__Host-session"

type callerKey struct{}

type subjectKey struct{}

type subjectToken struct {
	raw    string
	access Access
}

func Caller(ctx context.Context) (Access, bool) {
	caller, ok := ctx.Value(callerKey{}).(Access)
	return caller, ok
}

func Bearer(trust *Trust, profile Profile, scope string) (web.Auth, error) {
	if trust == nil || trust.Issuer() == "" || !ValidScope(scope) {
		return web.Auth{}, fmt.Errorf("bearer requires a trust source and one scope: %w", ErrConfig)
	}
	if err := profile.Validate(); err != nil {
		return web.Auth{}, err
	}
	return web.Auth{
		Ready: func(ctx context.Context) bool { return trust.Ready(ctx) == nil },
		Middleware: func(next http.HandlerFunc) http.HandlerFunc {
			return func(w http.ResponseWriter, r *http.Request) {
				if web.IsHealthProbe(r) {
					next(w, r)
					return
				}
				auth, ok := authenticateBearer(r, trust, profile, scope)
				if !ok {
					return
				}
				ctx := r.Context()
				logx.WithContext(ctx).Infow("bearer authentication", logx.Field("outcome", auth.outcome))
				trace.SpanFromContext(ctx).AddEvent("bearer authentication", trace.WithAttributes(attribute.String("outcome", auth.outcome)))
				w.Header().Set("Cache-Control", "no-store")
				switch auth.status {
				case http.StatusOK:
					ctx = context.WithValue(ctx, callerKey{}, auth.caller)
					ctx = context.WithValue(ctx, subjectKey{}, subjectToken{raw: auth.raw, access: auth.caller})
					next(w, r.WithContext(ctx))
					return
				case http.StatusUnauthorized:
					w.Header().Set("WWW-Authenticate", "Bearer")
				case http.StatusForbidden:
					web.ObserveAccess(w, local.CallerUser, local.AccessActionDenied)
				case http.StatusServiceUnavailable:
					web.ObserveAccess(w, local.CallerUnknown, local.AccessSourceUnavailable)
					web.CloseUnread(w, r)
					web.DependencyUnavailable(w)
					return
				}
				web.Problem(w, auth.status)
			}
		},
	}, nil
}

type BearerStatus uint8

const (
	BearerMissing BearerStatus = iota
	BearerAmbiguous
	BearerInvalid
	BearerValid
)

func ParseBearer(values []string) (string, BearerStatus) {
	if len(values) == 0 {
		return "", BearerMissing
	}
	if len(values) != 1 || strings.Contains(values[0], ",") {
		return "", BearerAmbiguous
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	token = strings.TrimLeft(token, " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t") {
		return "", BearerInvalid
	}
	return token, BearerValid
}

type bearerAuth struct {
	caller  Access
	raw     string
	outcome string
	status  int
}

func authenticateBearer(r *http.Request, trust *Trust, profile Profile, scope string) (bearerAuth, bool) {
	token, bearerStatus := ParseBearer(r.Header.Values("Authorization"))
	switch {
	case bearerStatus == BearerMissing:
		return bearerAuth{outcome: "missing", status: http.StatusUnauthorized}, true
	case bearerStatus == BearerAmbiguous || len(r.CookiesNamed(SessionCookie)) != 0:
		return bearerAuth{outcome: "ambiguous", status: http.StatusUnauthorized}, true
	case bearerStatus != BearerValid:
		return bearerAuth{outcome: "invalid", status: http.StatusUnauthorized}, true
	}
	caller, err := trust.Access(r.Context(), token, profile)
	switch {
	case r.Context().Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		return bearerAuth{}, false
	case errors.Is(err, ErrUnavailable):
		return bearerAuth{outcome: "jwks_unavailable", status: http.StatusServiceUnavailable}, true
	case errors.Is(err, ErrExpired):
		return bearerAuth{outcome: "expired", status: http.StatusUnauthorized}, true
	case err != nil:
		return bearerAuth{outcome: "invalid", status: http.StatusUnauthorized}, true
	case !caller.HasScope(scope):
		return bearerAuth{outcome: "insufficient_scope", status: http.StatusForbidden}, true
	}
	return bearerAuth{caller: caller, raw: token, outcome: "accepted", status: http.StatusOK}, true
}
