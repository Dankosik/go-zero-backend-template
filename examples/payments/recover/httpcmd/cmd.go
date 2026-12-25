package httpcmd

import (
	"context"
	"math"
	"time"

	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/provider"
	payrecover "example.com/backend/examples/payments/recover"
	"example.com/backend/internal/platform/postgres"
)

type Config struct {
	Postgres                 postgres.Config      `yaml:"Postgres"`
	Operator                 string               `yaml:"Operator"`
	ApprovalFile             string               `yaml:"ApprovalFile"`
	Provider                 *httpprovider.Config `yaml:"Provider"`
	OperatorProvider         *httpprovider.Config `yaml:"OperatorProvider"`
	DispatchSettleWaitMillis int64                `yaml:"DispatchSettleWaitMillis"`
}

func (c *Config) Base() payrecover.Config {
	if c == nil {
		return payrecover.Config{}
	}
	return payrecover.Config{
		Postgres:     c.Postgres,
		Operator:     c.Operator,
		ApprovalFile: c.ApprovalFile,
	}
}

func (c *Config) Handler(base payrecover.Handler) (payrecover.Handler, error) {
	if c == nil || c.DispatchSettleWaitMillis < 0 || c.DispatchSettleWaitMillis > math.MaxInt64/int64(time.Millisecond) {
		return payrecover.Handler{}, payrecover.ErrDenied
	}
	if c.DispatchSettleWaitMillis > 0 {
		base.DispatchSettleWait = time.Duration(c.DispatchSettleWaitMillis) * time.Millisecond
	}
	if c.Provider != nil {
		client, err := httpprovider.New(*c.Provider)
		if err != nil {
			return payrecover.Handler{}, err
		}
		base.Provider = client
	}
	if c.OperatorProvider != nil {
		opClient, err := httpprovider.New(*c.OperatorProvider)
		if err != nil {
			return payrecover.Handler{}, err
		}
		base.Verify = func(ctx context.Context, paymentID, providerChargeID string) (provider.VerifiedCharge, error) {
			defer opClient.CloseIdleConnections()
			return opClient.VerifyCharge(ctx, paymentID, providerChargeID)
		}
	}
	return base, nil
}

func Main(owner string, base func() (payrecover.Handler, error)) {
	payrecover.MainWith(owner, (*Config).Base, func(c Config) (payrecover.Handler, error) {
		if base == nil {
			return payrecover.Handler{}, payrecover.ErrDenied
		}
		h, err := base()
		if err != nil {
			return payrecover.Handler{}, err
		}
		return c.Handler(h)
	})
}
