package delegation

import (
	"context"
	"errors"
	"maps"
	"strings"
	"time"

	"example.com/backend/internal/platform/identity/bearer"

	"google.golang.org/grpc/credentials"
)

var _ credentials.PerRPCCredentials = Credentials{}

type Target struct {
	Audience      string
	AudienceScope string
}

type ExchangerConfig struct {
	ClientID     string
	ClientSecret string
	Timeout      time.Duration
	MaxBytes     int64
	Targets      map[string]Target
}

type Credentials struct {
	token identity.DelegatedToken
}

func (c Credentials) Access() identity.Access { return c.token.Access }
func (c Credentials) String() string          { return c.token.String() }
func (c Credentials) GoString() string        { return "delegation.Credentials{[redacted]}" }
func (c Credentials) MarshalText() ([]byte, error) {
	return c.token.MarshalText()
}
func (c Credentials) RequireTransportSecurity() bool { return c.token.RequireTransportSecurity() }
func (c Credentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return c.token.GetRequestMetadata(ctx, uri...)
}

type Exchanger struct {
	inner   *identity.Exchanger
	targets map[string]Target
}

func NewExchanger(trust *identity.Trust, cfg ExchangerConfig) (*Exchanger, error) {
	if len(cfg.Targets) == 0 {
		return nil, errors.New("delegation exchanger requires at least one target")
	}
	inner, err := identity.NewExchanger(trust, identity.ExchangeConfig{
		ClientID:     cfg.ClientID,
		ClientSecret: cfg.ClientSecret,
		Timeout:      cfg.Timeout,
		MaxBytes:     cfg.MaxBytes,
	})
	if err != nil {
		return nil, err
	}
	targets := make(map[string]Target, len(cfg.Targets))
	for name, target := range cfg.Targets {
		if strings.TrimSpace(name) == "" || strings.TrimSpace(name) != name {
			return nil, errors.New("delegation target name must be non-empty")
		}
		if err := (identity.DelegatedProfile{DelegatorClientID: cfg.ClientID, Audience: target.Audience}).Validate(); err != nil {
			return nil, err
		}
		if target.AudienceScope != "" && !identity.ValidScope(target.AudienceScope) {
			return nil, errors.New("invalid delegation audience scope")
		}
		targets[name] = target
	}
	return &Exchanger{inner: inner, targets: maps.Clone(targets)}, nil
}

func (e *Exchanger) Exchange(ctx context.Context, targetName string, scopes ...string) (Credentials, error) {
	if e == nil || e.inner == nil {
		return Credentials{}, identity.ErrUnavailable
	}
	target, ok := e.targets[targetName]
	if !ok {
		return Credentials{}, identity.ErrExchangeDenied
	}
	tok, err := e.inner.Exchange(ctx, identity.ExchangeRequest{
		Audience:      target.Audience,
		AudienceScope: target.AudienceScope,
		Scopes:        scopes,
	})
	if err != nil {
		return Credentials{}, err
	}
	return Credentials{token: tok}, nil
}
