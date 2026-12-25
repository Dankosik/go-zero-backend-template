package main

import (
	"example.com/backend/examples/invitations/events/producer"
	"example.com/backend/examples/invitations/internal/app"
)

func main() {
	app.Main(func() (*app.Delivery, error) {
		enqueue, err := producer.New()
		if err != nil {
			return nil, err
		}
		return &app.Delivery{Enqueue: enqueue, AccessSQL: producer.AccessSQL}, nil
	})
}
