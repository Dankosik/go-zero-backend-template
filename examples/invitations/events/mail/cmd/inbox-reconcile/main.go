package main

import (
	"errors"

	"example.com/backend/examples/invitations/events/contract"
	"example.com/backend/internal/platform/inbox/reconcile"
)

var errAccess = errors.New("mail_reconcile_access_failed")

var command = reconcile.Command{
	Owner:       "mail",
	Stream:      contract.Stream,
	Filter:      contract.Created.Subject,
	DefaultFile: "examples/invitations/events/mail/cmd/inbox-reconcile/reconcile.yaml",
	CheckAccess: true,
	AccessError: errAccess,
}

func main() {
	reconcile.Main(command)
}
