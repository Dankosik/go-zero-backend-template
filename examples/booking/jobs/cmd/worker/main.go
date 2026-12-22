package main

import (
	"example.com/backend/examples/booking/jobs/prepare"
	"example.com/backend/internal/platform/mail/resendworker"
)

func main() {
	resendworker.Local{
		CheckAccess: prepare.CheckSourceAccess,
		PrepareTx:   prepare.Prepare,
	}.Main("booking", "examples/booking/jobs/cmd/worker/worker.yaml")
}
