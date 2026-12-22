package main

import (
	"fmt"
	"os"

	"example.com/backend/examples/invitations/events/mail/subscriber"
	"example.com/backend/internal/platform/inbox/redrive"
)

func main() {
	apply, err := subscriber.NewApply()
	if err != nil {
		fmt.Fprintln(os.Stderr, redrive.ErrUnavailable)
		os.Exit(1)
	}
	redrive.Main("mail", redrive.Handler{Apply: apply, Match: subscriber.Match})
}
