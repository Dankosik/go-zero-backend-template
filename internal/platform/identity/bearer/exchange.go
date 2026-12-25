package identity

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

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	tokenExchangeGrant = "urn:ietf:params:oauth:grant-type:token-exchange" //nolint:gosec // G101: RFC 8693 grant-type URN
	accessTokenType    = "urn:ietf:params:oauth:token-type:access_token"   //nolint:gosec // G101: RFC 8693 token-type URN
)

var (
	ErrMissingSubject = errors.New("missing verified subject token")
	ErrScopeDenied    = errors.New("requested delegation scope denied")
	ErrExchangeDenied = errors.New("token exchange denied")
	ErrInvalidReply   = errors.New("invalid token exchange reply")
)

type ExchangeConfig struct {
	ClientID     string
	ClientSecret string
	Timeout      time.Duration
	MaxBytes     int64
}

func (ExchangeConfig) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func (c ExchangeConfig) Validate() error {
	if !validName(c.ClientID) || strings.TrimSpace(c.ClientSecret) == "" {
		return fmt.Errorf("token exchange requires client credentials: %w", ErrConfig)
	}
	if c.Timeout <= 0 || c.MaxBytes <= 0 {
		return fmt.Errorf("token exchange requires positive timeout and size limit: %w", ErrConfig)
	}
	return nil
}

type ExchangeRequest struct {
	Audience      string
	AudienceScope string
	Scopes        []string
}

func validDelegationScope(s string) bool {
	return ValidScope(s) && s != "openid" && s != "offline_access"
}

func (r ExchangeRequest) normalize() (ExchangeRequest, bool) {
	if !validName(r.Audience) {
		return ExchangeRequest{}, false
	}
	if r.AudienceScope != "" && !validDelegationScope(r.AudienceScope) {
		return ExchangeRequest{}, false
	}
	if len(r.Scopes) == 0 {
		return ExchangeRequest{}, false
	}
	scopes := make([]string, 0, len(r.Scopes))
	for _, s := range r.Scopes {
		if !validDelegationScope(s) {
			return ExchangeRequest{}, false
		}
		if !slices.Contains(scopes, s) {
			scopes = append(scopes, s)
		}
	}
	return ExchangeRequest{Audience: r.Audience, AudienceScope: r.AudienceScope, Scopes: scopes}, true
}

type DelegatedToken struct {
	Access Access
	raw    string
}

func (DelegatedToken) String() string       { return "[redacted]" }
func (DelegatedToken) GoString() string     { return "identity.DelegatedToken{[redacted]}" }
func (DelegatedToken) LogValue() slog.Value { return slog.StringValue("[redacted]") }
func (DelegatedToken) MarshalText() ([]byte, error) {
	return nil, errors.New("delegated token cannot be marshaled")
}
func (DelegatedToken) RequireTransportSecurity() bool { return true }

func (t DelegatedToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	if t.raw == "" {
		return nil, ErrInvalid
	}
	return map[string]string{"authorization": "Bearer " + t.raw}, nil
}

type Exchanger struct {
	trust      *Trust
	client     *http.Client
	clientID   string
	tokenURL   string
	authHeader string
	timeout    time.Duration
	maxBytes   int64
}

func (Exchanger) String() string        { return "[redacted]" }
func (Exchanger) GoString() string      { return "identity.Exchanger{[redacted]}" }
func (*Exchanger) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func NewExchanger(trust *Trust, cfg ExchangeConfig) (*Exchanger, error) {
	if trust == nil || trust.Issuer() == "" {
		return nil, fmt.Errorf("token exchange requires an initialized trust source: %w", ErrConfig)
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	client := trust.Client()
	client.Timeout = 0
	creds := url.QueryEscape(cfg.ClientID) + ":" + url.QueryEscape(cfg.ClientSecret)
	return &Exchanger{
		trust:      trust,
		client:     client,
		clientID:   cfg.ClientID,
		tokenURL:   trust.Issuer() + "/protocol/openid-connect/token",
		authHeader: "Basic " + base64.StdEncoding.EncodeToString([]byte(creds)),
		timeout:    cfg.Timeout,
		maxBytes:   cfg.MaxBytes,
	}, nil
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

func (e *Exchanger) Exchange(ctx context.Context, req ExchangeRequest) (DelegatedToken, error) {
	if e == nil || e.trust == nil || e.client == nil {
		return DelegatedToken{}, ErrUnavailable
	}
	norm, ok := req.normalize()
	if !ok {
		recordExchange(ctx, "rejected")
		return DelegatedToken{}, ErrExchangeDenied
	}
	subj, ok := ctx.Value(subjectKey{}).(subjectToken)
	if !ok || subj.raw == "" || subj.access.Issuer != e.trust.Issuer() {
		recordExchange(ctx, "missing_caller")
		return DelegatedToken{}, ErrMissingSubject
	}
	if !validName(subj.access.SID) {
		recordExchange(ctx, "invalid_subject")
		return DelegatedToken{}, ErrInvalid
	}
	if !subj.access.ExpiresAt.After(e.trust.cfg.Now()) {
		recordExchange(ctx, "expired_subject")
		return DelegatedToken{}, ErrExpired
	}
	for _, s := range norm.Scopes {
		if !subj.access.HasScope(s) {
			recordExchange(ctx, "scope_denied")
			return DelegatedToken{}, ErrScopeDenied
		}
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			recordExchange(ctx, "timeout")
		}
		return DelegatedToken{}, err
	}

	callCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	rawToken, err := e.requestExchange(ctx, callCtx, subj.raw, norm)
	if err != nil {
		return DelegatedToken{}, err
	}

	access, err := e.trust.DelegatedAccess(callCtx, rawToken, DelegatedProfile{
		DelegatorClientID: e.clientID,
		Audience:          norm.Audience,
	})
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled) && ctx.Err() != nil:
			return DelegatedToken{}, context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			recordExchange(ctx, "timeout")
			return DelegatedToken{}, context.DeadlineExceeded
		case errors.Is(err, ErrUnavailable):
			recordExchange(ctx, "unavailable")
			return DelegatedToken{}, ErrUnavailable
		default:
			recordExchange(ctx, "invalid_reply")
			return DelegatedToken{}, ErrInvalidReply
		}
	}
	if !consistentDelegation(subj.access, access, norm.Scopes) {
		recordExchange(ctx, "invalid_reply")
		return DelegatedToken{}, ErrInvalidReply
	}
	recordExchange(ctx, "accepted")
	return DelegatedToken{Access: access, raw: rawToken}, nil
}

func (e *Exchanger) requestExchange(ctx, callCtx context.Context, subjectRaw string, req ExchangeRequest) (string, error) {
	form := url.Values{
		"grant_type":           {tokenExchangeGrant},
		"subject_token":        {subjectRaw},
		"subject_token_type":   {accessTokenType},
		"requested_token_type": {accessTokenType},
		"audience":             {req.Audience},
	}
	requestedScopes := req.Scopes
	if req.AudienceScope != "" && !slices.Contains(requestedScopes, req.AudienceScope) {
		requestedScopes = append(slices.Clone(requestedScopes), req.AudienceScope)
	}
	form.Set("scope", strings.Join(requestedScopes, " "))

	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, e.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		recordExchange(ctx, "unavailable")
		return "", ErrUnavailable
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

func consistentDelegation(subject, delegated Access, requiredScopes []string) bool {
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
	return ErrUnavailable
}

func classifyExchangeStatus(ctx context.Context, status int, body []byte) error {
	if status >= 500 || status == http.StatusTooManyRequests || status == http.StatusUnauthorized {
		recordExchange(ctx, "unavailable")
		return ErrUnavailable
	}
	var parsed exchangeError
	_ = jsonv2.Unmarshal(body, &parsed)
	if parsed.Error == "invalid_client" || parsed.Error == "unauthorized_client" {
		recordExchange(ctx, "unavailable")
		return ErrUnavailable
	}
	if status == http.StatusBadRequest && (parsed.Error == "invalid_grant" ||
		(parsed.Error == "invalid_request" && strings.EqualFold(parsed.ErrorDescription, "Invalid token"))) {
		recordExchange(ctx, "invalid_grant")
		return ErrInvalid
	}
	if status == http.StatusBadRequest || status == http.StatusForbidden {
		recordExchange(ctx, "rejected")
		return ErrExchangeDenied
	}
	recordExchange(ctx, "unavailable")
	return ErrUnavailable
}

func recordExchange(ctx context.Context, outcome string) {
	slog.InfoContext(ctx, "delegation exchange", slog.String("outcome", outcome))
	trace.SpanFromContext(ctx).AddEvent("delegation exchange", trace.WithAttributes(attribute.String("outcome", outcome)))
}
