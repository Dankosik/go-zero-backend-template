package main

import (
	"example.com/backend/examples/invitations/jobs/prepare"
	"example.com/backend/internal/platform/mail/resendworker"
)

func main() {
	resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Main("invitations", "examples/invitations/jobs/cmd/worker/worker.yaml")
}
