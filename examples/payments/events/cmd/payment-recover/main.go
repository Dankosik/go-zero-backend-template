package main

import (
	"context"
	"time"

	"example.com/backend/examples/payments/events/outcome"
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
	return payrecover.Config{
		Postgres:     c.Postgres,
		Operator:     c.Operator,
		ApprovalFile: c.ApprovalFile,
	}
}

func main() {
	payrecover.MainWith("payments", (*Config).Base, func(c Config) (payrecover.Handler, error) {
		onSettled, err := outcome.NewOnSettledTx()
		if err != nil {
			return payrecover.Handler{}, err
		}
		h := payrecover.Handler{
			OnSettledTx:        onSettled,
			CheckAccess:        outcome.CheckAccess,
			DispatchSettleWait: time.Duration(c.DispatchSettleWaitMillis) * time.Millisecond,
		}
		if c.Provider != nil {
			client, err := httpprovider.New(*c.Provider)
			if err != nil {
				return payrecover.Handler{}, err
			}
			h.Provider = client
		}
		if c.OperatorProvider != nil {
			opClient, err := httpprovider.New(*c.OperatorProvider)
			if err != nil {
				return payrecover.Handler{}, err
			}
			h.Verify = func(ctx context.Context, paymentID, providerChargeID string) (provider.VerifiedCharge, error) {
				defer opClient.CloseIdleConnections()
				return opClient.VerifyCharge(ctx, paymentID, providerChargeID)
			}
		}
		return h, nil
	})
}
