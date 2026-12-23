package main

import (
	"context"

	"example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/peer/rpctls"
)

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
	conn, err := source.Connect(c.Source, c.WorkloadTLS)
	if err != nil {
		return mailworker.Prepared{}, mailrecover.ErrUnavailable
	}
	defer func() { _ = conn.Close() }()
	return source.Prepare(ctx, invmailv1.NewInvitationsMailServiceClient(conn), d)
}
