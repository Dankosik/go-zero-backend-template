package main

import (
	"context"
	"crypto/x509"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/examples/invitations/events/mail/source"
	invmailv1 "example.com/backend/examples/invitations/rpc/gen/invitationsmailv1"
	"example.com/backend/internal/platform/endpoint"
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
	if _, _, err := endpoint.Target(c.Source.Target); err != nil || c.Source.TimeoutMillis < 100 || c.Source.TimeoutMillis > 3000 {
		return mailworker.Prepared{}, mailrecover.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(c.Source.TimeoutMillis)*time.Millisecond)
	defer cancel()
	creds, err := c.WorkloadTLS.Credentials([]string{c.Source.ServerName}, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return mailworker.Prepared{}, err
	}
	conn, err := grpc.NewClient("passthrough:///"+c.Source.Target, grpc.WithTransportCredentials(creds),
		grpc.WithAuthority(c.Source.ServerName), grpc.WithNoProxy(), grpc.WithDisableRetry(),
		grpc.WithDisableServiceConfig(), grpc.WithMaxHeaderListSize(16<<10),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<10), grpc.MaxCallSendMsgSize(64<<10)))
	if err != nil {
		return mailworker.Prepared{}, err
	}
	defer func() { _ = conn.Close() }()
	return source.Prepare(ctx, invmailv1.NewInvitationsMailServiceClient(conn), d)
}
