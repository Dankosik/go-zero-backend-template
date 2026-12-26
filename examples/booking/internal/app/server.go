package app

import (
	"time"

	"example.com/backend/examples/booking"
	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/internal/platform/bearerapi"
)

func Options() bearerapi.Options {
	return bearerapi.Options{
		Owner: "booking", ServiceName: "booking-api", StartupTimeout: 3 * time.Second,
		Scope: svc.ScopeRead, WriteReserve: svc.WriteReserve,
	}
}

func Main(delivery *booking.Delivery) {
	bearerapi.Main(Options(), booking.Mount(delivery))
}
