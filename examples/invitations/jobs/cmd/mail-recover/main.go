package main

import (
	"example.com/backend/examples/invitations/jobs/prepare"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
)

func main() {
	resendcmd.Main("invitations", mailrecover.Handler{
		Prepare:     prepare.Prepare,
		CheckAccess: prepare.CheckSourceAccess,
	})
}
