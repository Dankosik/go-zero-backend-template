package resendcmd

import (
	"context"

	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
)

type Config struct {
	Postgres     postgres.Config `yaml:"Postgres"`
	Operator     string          `yaml:"Operator"`
	ApprovalFile string          `yaml:"ApprovalFile"`
	Mail         *resend.Config  `yaml:"Mail"`
	OperatorMail *resend.Config  `yaml:"OperatorMail"`
}

func (c *Config) Base() mailrecover.Config {
	return mailrecover.Config{Postgres: c.Postgres, Operator: c.Operator, ApprovalFile: c.ApprovalFile}
}

func Main(owner string, h mailrecover.Handler) {
	mailrecover.MainWith(owner, (*Config).Base, func(c Config) (mailrecover.Handler, error) {
		return c.Handler(h)
	})
}

func NewVerifier(opClient *resend.Client) func(context.Context, string, string) (mailrecover.VerifiedMessage, error) {
	if opClient == nil {
		return nil
	}
	return func(ctx context.Context, deliveryID, providerMessageID string) (mailrecover.VerifiedMessage, error) {
		defer opClient.CloseIdleConnections()
		status, err := opClient.VerifyDelivery(ctx, deliveryID, providerMessageID)
		if err != nil {
			return mailrecover.VerifiedMessage{}, err
		}
		return mailrecover.VerifiedMessage{
			ProviderName:      opClient.ProviderName(),
			ProviderMessageID: status.ID,
			DedupeScope:       opClient.DedupeScope(),
			DeliveryIDTag:     deliveryID,
			AcceptedAt:        status.AcceptedTime(),
		}, nil
	}
}

func (c *Config) Handler(h mailrecover.Handler) (mailrecover.Handler, error) {
	if c.Mail != nil {
		transport, err := resend.New(*c.Mail)
		if err != nil {
			return mailrecover.Handler{}, err
		}
		h.Transport = transport
	}
	if c.OperatorMail != nil {
		opClient, err := resend.New(*c.OperatorMail)
		if err != nil {
			return mailrecover.Handler{}, err
		}
		h.Verify = NewVerifier(opClient)
	}
	return h, nil
}
