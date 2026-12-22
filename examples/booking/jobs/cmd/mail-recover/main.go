package main

import (
	"example.com/backend/examples/booking/jobs/prepare"
	mailrecover "example.com/backend/internal/platform/mail/recover"
	"example.com/backend/internal/platform/mail/recover/resendcmd"
)

func main() {
	resendcmd.Main("booking", mailrecover.Handler{
		Prepare:     prepare.Prepare,
		CheckAccess: prepare.CheckSourceAccess,
	})
}
