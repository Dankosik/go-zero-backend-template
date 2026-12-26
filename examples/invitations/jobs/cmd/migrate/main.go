package main

import (
	"example.com/backend/examples/invitations"
	"example.com/backend/examples/invitations/jobs"
	"example.com/backend/internal/platform/mail/migrate"
)

func main() {
	mailmigrate.AppProducer("invitations", invitations.Migrations(), jobs.Migrations()).Main()
}
