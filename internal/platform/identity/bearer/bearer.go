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
		return web.Auth{}, fmt.Errorf("%w: bearer requires a trust source and one scope", ErrConfig)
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
				caller, raw, outcome, status := authenticateBearer(r, trust, profile, scope)
				if status == 0 {
					return
				}
				ctx := r.Context()
				logx.WithContext(ctx).Infow("bearer authentication", logx.Field("outcome", outcome))
				trace.SpanFromContext(ctx).AddEvent("bearer authentication", trace.WithAttributes(attribute.String("outcome", outcome)))
				w.Header().Set("Cache-Control", "no-store")
				switch status {
				case http.StatusOK:
					ctx = context.WithValue(ctx, callerKey{}, caller)
					ctx = context.WithValue(ctx, subjectKey{}, subjectToken{raw: raw, access: caller})
					next(w, r.WithContext(ctx))
					return
				case http.StatusUnauthorized:
					w.Header().Set("WWW-Authenticate", "Bearer")
				case http.StatusForbidden:
					web.ObserveAccess(w, "user", "action_denied")
				case http.StatusServiceUnavailable:
					web.ObserveAccess(w, "unknown", "source_unavailable")
					web.CloseUnread(w, r)
					web.DependencyUnavailable(w)
					return
				}
				web.Problem(w, status)
			}
		},
	}, nil
}

func authenticateBearer(r *http.Request, trust *Trust, profile Profile, scope string) (Access, string, string, int) {
	headers := r.Header.Values("Authorization")
	if len(headers) == 0 {
		return Access{}, "", "missing", http.StatusUnauthorized
	}
	if len(headers) != 1 || strings.Contains(headers[0], ",") || len(r.CookiesNamed(SessionCookie)) != 0 {
		return Access{}, "", "ambiguous", http.StatusUnauthorized
	}
	scheme, token, _ := strings.Cut(headers[0], " ")
	token = strings.TrimLeft(token, " ")
	if !strings.EqualFold(scheme, "Bearer") || token == "" || strings.ContainsAny(token, " \t") {
		return Access{}, "", "invalid", http.StatusUnauthorized
	}
	caller, err := trust.Access(r.Context(), token, profile)
	switch {
	case r.Context().Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		return Access{}, "", "", 0
	case errors.Is(err, ErrUnavailable):
		return Access{}, "", "jwks_unavailable", http.StatusServiceUnavailable
	case errors.Is(err, ErrExpired):
		return Access{}, "", "expired", http.StatusUnauthorized
	case err != nil:
		return Access{}, "", "invalid", http.StatusUnauthorized
	case !caller.HasScope(scope):
		return Access{}, "", "insufficient_scope", http.StatusForbidden
	}
	return caller, token, "accepted", http.StatusOK
}
