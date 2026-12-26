package main

import (
	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/examples/invitations/internal/app"
	"example.com/backend/examples/invitations/internal/svc"
)

func main() {
	app.Main(svc.WithDelivery(producer.Attach))
}
