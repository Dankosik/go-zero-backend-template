package main

import (
	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/app"
	"example.com/backend/examples/booking/jobs/producer"
)

func main() {
	app.Main(&booking.Delivery{Attach: producer.Attach})
}
