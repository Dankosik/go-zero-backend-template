// Package delegation implements RFC 8693 OAuth 2.0 token exchange and mTLS-bound
// gRPC delegation verification between services.
package delegation

import (
	"context"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/credentials"

	identity "example.com/backend/internal/platform/identity/bearer"
)

const (
	tokenExchangeGrant = "urn:ietf:params:oauth:grant-type:token-exchange" //nolint:gosec // G101: RFC 8693 grant-type URN
	accessTokenType    = "urn:ietf:params:oauth:token-type:access_token"   //nolint:gosec // G101: RFC 8693 token-type URN
)

var (
	// ErrMissingSubject reports that the request context carries no verified Bearer subject token for this issuer.
	ErrMissingSubject = errors.New("missing verified subject token")
	// ErrScopeDenied reports that the caller's subject token lacks a requested delegation scope.
	ErrScopeDenied = errors.New("requested delegation scope denied")
	// ErrExchangeDenied reports that the target, scopes, or authorization server denied token exchange.
	ErrExchangeDenied = errors.New("token exchange denied")
	// ErrInvalidReply reports that the token endpoint returned a malformed or inconsistent delegated token.
	ErrInvalidReply = errors.New("invalid token exchange reply")
)

// Target defines one downstream delegation target audience and optional audience scope.
type Target struct {
	Audience      string
	AudienceScope string
}

// ExchangerConfig configures RFC 8693 token exchange for a delegating service.
type ExchangerConfig struct {
	ClientID     string
	ClientSecret string
	Timeout      time.Duration
	MaxBytes     int64
	Targets      map[string]Target
}

// LogValue redacts ExchangerConfig to protect ClientSecret in structured logs.
func (ExchangerConfig) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Credentials carries a verified delegated access token as gRPC PerRPCCredentials.
// Its string, log, and text representations are redacted.
type Credentials struct {
	Access identity.Access
	raw    string
}

var _ credentials.PerRPCCredentials = Credentials{}

func (Credentials) String() string       { return "[redacted]" }
func (Credentials) GoString() string     { return "delegation.Credentials{[redacted]}" }
func (Credentials) LogValue() slog.Value { return slog.StringValue("[redacted]") }
func (Credentials) MarshalText() ([]byte, error) {
	return nil, errors.New("delegated credentials cannot be marshaled")
}
func (Credentials) RequireTransportSecurity() bool { return true }

// GetRequestMetadata attaches the delegated Bearer token to outgoing gRPC metadata.
func (c Credentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	if c.raw == "" {
		return nil, identity.ErrInvalid
	}
	return map[string]string{"authorization": "Bearer " + c.raw}, nil
}

// Exchanger performs RFC 8693 token exchange using OIDC-discovered token endpoints.
// Its zero value fails closed with identity.ErrUnavailable.
type Exchanger struct {
	trust      *identity.Trust
	client     *http.Client
	clientID   string
	authHeader string
	timeout    time.Duration
	maxBytes   int64
	targets    map[string]Target
}

func (Exchanger) String() string        { return "[redacted]" }
func (Exchanger) GoString() string      { return "delegation.Exchanger{[redacted]}" }
func (*Exchanger) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// NewExchanger validates cfg and constructs an Exchanger bound to trust.
func NewExchanger(trust *identity.Trust, cfg ExchangerConfig) (*Exchanger, error) {
	if trust == nil || trust.Issuer() == "" {
		return nil, fmt.Errorf("token exchange requires an initialized trust source: %w", identity.ErrConfig)
	}
	if !validName(cfg.ClientID) || strings.TrimSpace(cfg.ClientSecret) == "" {
		return nil, fmt.Errorf("token exchange requires client credentials: %w", identity.ErrConfig)
	}
	if cfg.Timeout <= 0 || cfg.MaxBytes <= 0 {
		return nil, fmt.Errorf("token exchange requires positive timeout and size limit: %w", identity.ErrConfig)
	}
	if len(cfg.Targets) == 0 {
		return nil, fmt.Errorf("delegation exchanger requires at least one target: %w", identity.ErrConfig)
	}
	targets := make(map[string]Target, len(cfg.Targets))
	for name, target := range cfg.Targets {
		if strings.TrimSpace(name) == "" || strings.TrimSpace(name) != name {
			return nil, fmt.Errorf("delegation target name must be non-empty: %w", identity.ErrConfig)
		}
		if err := (identity.DelegatedProfile{DelegatorClientID: cfg.ClientID, Audience: target.Audience}).Validate(); err != nil {
			return nil, err
		}
		if target.AudienceScope != "" && !validDelegationScope(target.AudienceScope) {
			return nil, fmt.Errorf("invalid delegation audience scope: %w", identity.ErrConfig)
		}
		targets[name] = target
	}
	client := trust.Client()
	client.Timeout = 0
	creds := url.QueryEscape(cfg.ClientID) + ":" + url.QueryEscape(cfg.ClientSecret)
	return &Exchanger{
		trust:      trust,
		client:     client,
		clientID:   cfg.ClientID,
		authHeader: "Basic " + base64.StdEncoding.EncodeToString([]byte(creds)),
		timeout:    cfg.Timeout,
		maxBytes:   cfg.MaxBytes,
		targets:    targets,
	}, nil
}

// HasTarget reports whether name is configured on this Exchanger.
func (e *Exchanger) HasTarget(name string) bool {
	if e == nil {
		return false
	}
	_, ok := e.targets[name]
	return ok
}

type exchangeResponse struct {
	AccessToken     string `json:"access_token"`
	TokenType       string `json:"token_type"`
	IssuedTokenType string `json:"issued_token_type"`
	RefreshToken    string `json:"refresh_token"`
	IDToken         string `json:"id_token"`
}

type exchangeError struct {
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description"`
}

// Exchange exchanges the verified Bearer subject token in ctx for a delegated access token
// scoped to targetName and scopes.
func (e *Exchanger) Exchange(ctx context.Context, targetName string, scopes ...string) (Credentials, error) {
	if e == nil || e.trust == nil || e.client == nil {
		return Credentials{}, identity.ErrUnavailable
	}
	target, ok := e.targets[targetName]
	if !ok {
		recordExchange(ctx, "rejected")
		return Credentials{}, ErrExchangeDenied
	}
	normScopes, ok := normalizeScopes(scopes)
	if !ok {
		recordExchange(ctx, "rejected")
		return Credentials{}, ErrExchangeDenied
	}
	subj, ok := identity.Subject(ctx)
	if !ok || subj.Raw() == "" || subj.Access.Issuer != e.trust.Issuer() {
		recordExchange(ctx, "missing_caller")
		return Credentials{}, ErrMissingSubject
	}
	if !validName(subj.Access.SID) {
		recordExchange(ctx, "invalid_subject")
		return Credentials{}, identity.ErrInvalid
	}
	if !subj.Access.ExpiresAt.After(e.trust.Now()) {
		recordExchange(ctx, "expired_subject")
		return Credentials{}, identity.ErrExpired
	}
	for _, s := range normScopes {
		if !subj.Access.HasScope(s) {
			recordExchange(ctx, "scope_denied")
			return Credentials{}, ErrScopeDenied
		}
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			recordExchange(ctx, "timeout")
		}
		return Credentials{}, err
	}

	callCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	ep, err := e.trust.Endpoints(callCtx)
	if err != nil {
		return Credentials{}, classifyExchangeTransportError(ctx, callCtx)
	}
	if ep.TokenURL == "" {
		recordExchange(ctx, "unavailable")
		return Credentials{}, identity.ErrUnavailable
	}

	rawToken, err := e.requestExchange(ctx, callCtx, ep.TokenURL, subj.Raw(), target, normScopes)
	if err != nil {
		return Credentials{}, err
	}

	access, err := e.trust.DelegatedAccess(callCtx, rawToken, identity.DelegatedProfile{
		DelegatorClientID: e.clientID,
		Audience:          target.Audience,
	})
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled) && ctx.Err() != nil:
			return Credentials{}, context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			recordExchange(ctx, "timeout")
			return Credentials{}, context.DeadlineExceeded
		case errors.Is(err, identity.ErrUnavailable):
			recordExchange(ctx, "unavailable")
			return Credentials{}, identity.ErrUnavailable
		default:
			recordExchange(ctx, "invalid_reply")
			return Credentials{}, ErrInvalidReply
		}
	}
	if !consistentDelegation(subj.Access, access, normScopes) {
		recordExchange(ctx, "invalid_reply")
		return Credentials{}, ErrInvalidReply
	}
	recordExchange(ctx, "accepted")
	return Credentials{Access: access, raw: rawToken}, nil
}

func (e *Exchanger) requestExchange(ctx, callCtx context.Context, tokenURL, subjectRaw string, target Target, scopes []string) (string, error) {
	form := url.Values{
		"grant_type":           {tokenExchangeGrant},
		"subject_token":        {subjectRaw},
		"subject_token_type":   {accessTokenType},
		"requested_token_type": {accessTokenType},
		"audience":             {target.Audience},
	}
	requestedScopes := scopes
	if target.AudienceScope != "" && !slices.Contains(requestedScopes, target.AudienceScope) {
		requestedScopes = append(slices.Clone(requestedScopes), target.AudienceScope)
	}
	form.Set("scope", strings.Join(requestedScopes, " "))

	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		recordExchange(ctx, "unavailable")
		return "", identity.ErrUnavailable
	}
	httpReq.Header.Set("Authorization", e.authHeader)
	httpReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := e.client.Do(httpReq)
	if err != nil {
		return "", classifyExchangeTransportError(ctx, callCtx)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, min(e.maxBytes, 4<<10)))
		if readErr != nil || ctx.Err() != nil || callCtx.Err() != nil {
			return "", classifyExchangeTransportError(ctx, callCtx)
		}
		return "", classifyExchangeStatus(ctx, resp.StatusCode, body)
	}
	if resp.ContentLength > e.maxBytes {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, e.maxBytes+1))
	if err != nil || ctx.Err() != nil || callCtx.Err() != nil {
		return "", classifyExchangeTransportError(ctx, callCtx)
	}
	if int64(len(body)) > e.maxBytes {
		recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	var parsed exchangeResponse
	if err := jsonv2.Unmarshal(body, &parsed); err != nil ||
		!strings.EqualFold(parsed.TokenType, "Bearer") ||
		parsed.AccessToken == "" ||
		parsed.RefreshToken != "" ||
		parsed.IDToken != "" ||
		parsed.IssuedTokenType != accessTokenType {
		recordExchange(ctx, "invalid_reply")
		return "", ErrInvalidReply
	}
	return parsed.AccessToken, nil
}

func validDelegationScope(s string) bool {
	return identity.ValidScope(s) && s != "openid" && s != "offline_access"
}

func normalizeScopes(in []string) ([]string, bool) {
	if len(in) == 0 {
		return nil, false
	}
	scopes := make([]string, 0, len(in))
	for _, s := range in {
		if !validDelegationScope(s) {
			return nil, false
		}
		if !slices.Contains(scopes, s) {
			scopes = append(scopes, s)
		}
	}
	return scopes, true
}

func validName(s string) bool {
	if s == "" || strings.TrimSpace(s) != s {
		return false
	}
	return !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
}

func consistentDelegation(subject, delegated identity.Access, requiredScopes []string) bool {
	if delegated.Subject != subject.Subject ||
		!validName(subject.SID) || delegated.SID != subject.SID ||
		delegated.ExpiresAt.After(subject.ExpiresAt) {
		return false
	}
	for _, s := range requiredScopes {
		if !delegated.HasScope(s) {
			return false
		}
	}
	if delegated.Scope != "" {
		for s := range strings.SplitSeq(delegated.Scope, " ") {
			if !slices.Contains(requiredScopes, s) || !subject.HasScope(s) {
				return false
			}
		}
	}
	return true
}

func classifyExchangeTransportError(parent, call context.Context) error {
	if errors.Is(parent.Err(), context.Canceled) {
		return context.Canceled
	}
	if errors.Is(parent.Err(), context.DeadlineExceeded) || errors.Is(call.Err(), context.DeadlineExceeded) {
		recordExchange(parent, "timeout")
		return context.DeadlineExceeded
	}
	recordExchange(parent, "unavailable")
	return identity.ErrUnavailable
}

func classifyExchangeStatus(ctx context.Context, status int, body []byte) error {
	if status >= 500 || status == http.StatusTooManyRequests || status == http.StatusUnauthorized {
		recordExchange(ctx, "unavailable")
		return identity.ErrUnavailable
	}
	var parsed exchangeError
	_ = jsonv2.Unmarshal(body, &parsed)
	if parsed.Error == "invalid_client" || parsed.Error == "unauthorized_client" {
		recordExchange(ctx, "unavailable")
		return identity.ErrUnavailable
	}
	if status == http.StatusBadRequest && (parsed.Error == "invalid_grant" ||
		(parsed.Error == "invalid_request" && strings.EqualFold(parsed.ErrorDescription, "Invalid token"))) {
		recordExchange(ctx, "invalid_grant")
		return identity.ErrInvalid
	}
	if status == http.StatusBadRequest || status == http.StatusForbidden {
		recordExchange(ctx, "rejected")
		return ErrExchangeDenied
	}
	recordExchange(ctx, "unavailable")
	return identity.ErrUnavailable
}

func recordExchange(ctx context.Context, outcome string) {
	slog.InfoContext(ctx, "delegation exchange", slog.String("outcome", outcome))
	trace.SpanFromContext(ctx).AddEvent("delegation exchange", trace.WithAttributes(attribute.String("outcome", outcome)))
}
