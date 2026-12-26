package main

import (
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
	"example.com/backend/examples/invitations/jobs/producer"
)

func main() {
	app.Main(svc.WithDelivery(producer.Attach))
}
