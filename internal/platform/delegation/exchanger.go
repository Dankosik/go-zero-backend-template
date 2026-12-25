package delegation

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc/credentials"

	"example.com/backend/internal/platform/identity/bearer"
)

type Credentials = identity.DelegatedToken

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

func (ExchangerConfig) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Exchanger struct {
	inner   *identity.Exchanger
	targets map[string]Target
}

func (Exchanger) String() string        { return "[redacted]" }
func (Exchanger) GoString() string      { return "delegation.Exchanger{[redacted]}" }
func (*Exchanger) LogValue() slog.Value { return slog.StringValue("[redacted]") }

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
		if target.AudienceScope != "" && (!identity.ValidScope(target.AudienceScope) || target.AudienceScope == "openid" || target.AudienceScope == "offline_access") {
			return nil, errors.New("invalid delegation audience scope")
		}
		targets[name] = target
	}
	return &Exchanger{inner: inner, targets: targets}, nil
}

func (e *Exchanger) HasTarget(name string) bool {
	if e == nil {
		return false
	}
	_, ok := e.targets[name]
	return ok
}

func (e *Exchanger) Exchange(ctx context.Context, targetName string, scopes ...string) (Credentials, error) {
	if e == nil || e.inner == nil {
		return Credentials{}, identity.ErrUnavailable
	}
	target, ok := e.targets[targetName]
	if !ok {
		return Credentials{}, identity.ErrExchangeDenied
	}
	return e.inner.Exchange(ctx, identity.ExchangeRequest{
		Audience:      target.Audience,
		AudienceScope: target.AudienceScope,
		Scopes:        scopes,
	})
}
