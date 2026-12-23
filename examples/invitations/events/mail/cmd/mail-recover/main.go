package main

import (
	"context"

	"example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer/rpcclient"
	"example.com/backend/internal/platform/peer/rpctls"
)

const maxSourceResponseBytes = 64 << 10

type config struct {
	resendcmd.Config `yaml:",inline"`
	Source           source.Config `yaml:"Source"`
	WorkloadTLS      rpctls.TLS    `yaml:"WorkloadTLS"`
}

func main() {
	mailrecover.MainWith("mail", func(c *config) mailrecover.Config { return c.Base() },
		func(c config) (mailrecover.Handler, error) {
			return c.Handler(mailrecover.Handler{PrepareRemote: c.prepare})
		})
}

func (c config) prepare(ctx context.Context, d mailworker.Delivery) (mailworker.Prepared, error) {
	if c.Source.TimeoutMillis < 100 || c.Source.TimeoutMillis > 3000 {
		return mailworker.Prepared{}, mailrecover.ErrUnavailable
	}
	conn, err := rpcclient.ConnectWorkerTLS("invitations", maxSourceResponseBytes,
		rpcclient.Target{Target: c.Source.Target, TimeoutMillis: c.Source.TimeoutMillis},
		c.WorkloadTLS, c.Source.ServerName,
	)
	if err != nil {
		return mailworker.Prepared{}, mailrecover.ErrUnavailable
	}
	defer func() { _ = conn.Close() }()
	return source.Prepare(ctx, invmailv1.NewInvitationsMailServiceClient(conn), d)
}
