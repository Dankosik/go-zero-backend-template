package identity

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"example.com/backend/internal/platform/web"
)

const (
	// SessionCookie is the browser session cookie name rejected alongside Bearer credentials.
	SessionCookie   = "__Host-session"
	bearerScopeName = "example.com/backend/internal/platform/identity/bearer"
)

type callerKey struct{}

type subjectKey struct{}

// SubjectToken carries a verified Bearer access token and its raw compact JWS
// for downstream RFC 8693 token exchange. Formatting, logging, and marshaling redact the token.
type SubjectToken struct {
	Access Access
	raw    string
}

// String redacts the raw token.
func (SubjectToken) String() string { return "[redacted]" }

// GoString redacts the raw token.
func (SubjectToken) GoString() string { return "identity.SubjectToken{[redacted]}" }

// LogValue redacts the raw token in structured logs.
func (SubjectToken) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// MarshalText refuses to serialize the raw credential.
func (SubjectToken) MarshalText() ([]byte, error) {
	return nil, errors.New("subject token cannot be marshaled")
}

// Raw returns the verified compact JWS string for outbound token exchange.
func (t SubjectToken) Raw() string { return t.raw }

// Caller returns the verified Access claims attached by Bearer middleware.
func Caller(ctx context.Context) (Access, bool) {
	caller, ok := ctx.Value(callerKey{}).(Access)
	return caller, ok
}

// Subject returns the verified SubjectToken attached by Bearer middleware for token exchange.
func Subject(ctx context.Context) (SubjectToken, bool) {
	subj, ok := ctx.Value(subjectKey{}).(SubjectToken)
	return subj, ok && subj.raw != ""
}

// AuthSourceReason classifies bounded trust-source availability failures for telemetry.
type AuthSourceReason string

const (
	// AuthSourceUnavailable records a trust-source outage or rejected discovery/JWKS response.
	AuthSourceUnavailable AuthSourceReason = "source_unavailable"
	// AuthSourceTimeout records a trust-source deadline expiration.
	AuthSourceTimeout AuthSourceReason = "source_timeout"
)

// RecordAuthSourceError increments the auth_source_errors_total OpenTelemetry counter
// for an allowlisted AuthSourceReason.
func RecordAuthSourceError(ctx context.Context, reason AuthSourceReason) {
	if reason != AuthSourceUnavailable && reason != AuthSourceTimeout {
		return
	}
	counter, err := otel.GetMeterProvider().Meter(bearerScopeName).Int64Counter("auth_source_errors_total")
	if err != nil {
		return
	}
	counter.Add(ctx, 1, metric.WithAttributes(attribute.String("access.reason", string(reason))))
}

// Bearer returns HTTP middleware enforcing RFC 9068 Bearer authentication and required scope
// before passing requests to next.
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
			slog.InfoContext(ctx, "bearer authentication", slog.String("outcome", auth.outcome))
			trace.SpanFromContext(ctx).AddEvent("bearer authentication", trace.WithAttributes(attribute.String("outcome", auth.outcome)))
			w.Header().Set("Cache-Control", "no-store")
			switch auth.status {
			case http.StatusOK:
				ctx = context.WithValue(ctx, callerKey{}, auth.caller)
				ctx = context.WithValue(ctx, subjectKey{}, SubjectToken{raw: auth.raw, Access: auth.caller})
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
			case http.StatusServiceUnavailable:
				RecordAuthSourceError(ctx, AuthSourceUnavailable)
				web.CloseUnread(w, r)
				web.DependencyUnavailable(w)
				return
			}
			web.Problem(w, auth.status)
		})
	}, nil
}

// BearerStatus classifies the Authorization header parsed by ParseBearer.
type BearerStatus uint8

const (
	BearerMissing BearerStatus = iota
	BearerAmbiguous
	BearerInvalid
	BearerValid
)

// ParseBearer extracts a single unambiguous Bearer token from Authorization header values.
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
