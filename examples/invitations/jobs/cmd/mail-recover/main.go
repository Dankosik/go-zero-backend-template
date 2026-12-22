package main

import (
	"context"

	"example.com/backend/examples/invitations/jobs/prepare"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/resend"
	"example.com/backend/internal/platform/postgres"
)

type config struct {
	Postgres     postgres.Config `yaml:"Postgres"`
	Operator     string          `yaml:"Operator"`
	ApprovalFile string          `yaml:"ApprovalFile"`
	Mail         *resend.Config  `yaml:"Mail"`
	OperatorMail *resend.Config  `yaml:"OperatorMail"`
}

func main() {
	mailrecover.MainWith("invitations",
		func(c *config) mailrecover.Config {
			return mailrecover.Config{
				Postgres:     c.Postgres,
				Operator:     c.Operator,
				ApprovalFile: c.ApprovalFile,
			}
		},
		buildHandler,
	)
}

func buildHandler(c config) (mailrecover.Handler, error) {
	h := mailrecover.Handler{
		Prepare:     prepare.Prepare,
		CheckAccess: prepare.CheckSourceAccess,
	}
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
		h.Verify = func(ctx context.Context, deliveryID, providerMessageID string) (mailrecover.VerifiedMessage, error) {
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
	return h, nil
}
