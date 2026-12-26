package main

import (
	"example.com/backend/examples/booking/jobs"
	"example.com/backend/examples/booking/schema"
	"example.com/backend/internal/platform/mail/migrate"
)

func main() {
	mailmigrate.AppProducer("booking", schema.Migrations(), jobs.Migrations()).Main()
}
