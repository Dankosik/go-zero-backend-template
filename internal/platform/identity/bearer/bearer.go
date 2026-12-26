package identity

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/runtime/otelmetric"
	"example.com/backend/internal/platform/web"
)

const (
	SessionCookie   = "__Host-session"
	bearerScopeName = "example.com/backend/internal/platform/identity/bearer"
)

type subjectKey struct{}

type SubjectToken struct {
	Access Access
	raw    string
}

func (SubjectToken) String() string { return "[redacted]" }

func (SubjectToken) GoString() string { return "identity.SubjectToken{[redacted]}" }

func (SubjectToken) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (SubjectToken) MarshalText() ([]byte, error) {
	return nil, errors.New("subject token cannot be marshaled")
}

func (t SubjectToken) Raw() string { return t.raw }

func Caller(ctx context.Context) (Access, bool) {
	subj, ok := ctx.Value(subjectKey{}).(SubjectToken)
	return subj.Access, ok
}

func SubjectTokenFromContext(ctx context.Context) (SubjectToken, bool) {
	subj, ok := ctx.Value(subjectKey{}).(SubjectToken)
	return subj, ok && subj.raw != ""
}

type AuthSourceReason string

const (
	AuthSourceUnavailable AuthSourceReason = "source_unavailable"
	AuthSourceTimeout     AuthSourceReason = "source_timeout"
)

var sourceErrors = otelmetric.Bind(bearerScopeName, func(meter metric.Meter) (metric.Int64Counter, error) {
	return meter.Int64Counter("auth_source_errors_total")
})

func RecordAuthSourceError(ctx context.Context, reason AuthSourceReason) {
	if reason != AuthSourceUnavailable && reason != AuthSourceTimeout {
		return
	}
	counter, err := sourceErrors()
	if err != nil {
		return
	}
	counter.Add(ctx, 1, metric.WithAttributes(attribute.String("access.reason", string(reason))))
}

func Bearer(trust *Trust, profile Profile, scope string) (func(http.Handler) http.Handler, error) {
	if trust == nil || trust.Issuer() == "" || !ValidScope(scope) {
		return nil, fmt.Errorf("bearer requires a trust source and one scope: %w", ErrConfig)
	}
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth, ok := authenticateBearer(r, trust, profile, scope)
			if !ok {
				return
			}
			ctx := r.Context()
			slog.LogAttrs(ctx, slog.LevelInfo, "bearer authentication", slog.String("outcome", auth.outcome))
			trace.SpanFromContext(ctx).AddEvent("bearer authentication", trace.WithAttributes(attribute.String("outcome", auth.outcome)))
			w.Header().Set("Cache-Control", "no-store")
			if auth.status != http.StatusOK {
				web.CloseUnread(w, r)
			}
			switch auth.status {
			case http.StatusOK:
				ctx = context.WithValue(ctx, subjectKey{}, auth.subject)
				req := r.WithContext(ctx)
				defer func() {
					if r.Pattern == "" && req.Pattern != "" {
						r.Pattern = req.Pattern
					}
				}()
				next.ServeHTTP(w, req)
				return
			case http.StatusUnauthorized:
				w.Header().Set("WWW-Authenticate", "Bearer")
			case http.StatusGatewayTimeout:
				RecordAuthSourceError(ctx, AuthSourceTimeout)
			case http.StatusServiceUnavailable:
				RecordAuthSourceError(ctx, AuthSourceUnavailable)
				web.DependencyUnavailable(w)
				return
			}
			web.Problem(w, auth.status)
		})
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
	subject SubjectToken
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
	case r.Context().Err() == context.Canceled && errors.Is(err, context.Canceled):
		return bearerAuth{}, false
	case errors.Is(err, context.DeadlineExceeded):
		return bearerAuth{outcome: string(AuthSourceTimeout), status: http.StatusGatewayTimeout}, true
	case errors.Is(err, ErrUnavailable):
		return bearerAuth{outcome: string(AuthSourceUnavailable), status: http.StatusServiceUnavailable}, true
	case errors.Is(err, ErrExpired):
		return bearerAuth{outcome: "expired", status: http.StatusUnauthorized}, true
	case err != nil:
		return bearerAuth{outcome: "invalid", status: http.StatusUnauthorized}, true
	case !caller.HasScope(scope):
		return bearerAuth{outcome: "insufficient_scope", status: http.StatusForbidden}, true
	}
	return bearerAuth{
		subject: SubjectToken{Access: caller, raw: token},
		outcome: "accepted",
		status:  http.StatusOK,
	}, true
}
