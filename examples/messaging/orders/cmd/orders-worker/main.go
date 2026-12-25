package main

import (
	"example.com/backend/examples/messaging/orders/internal/jobregistry"
	"example.com/backend/examples/messaging/orders/internal/relayworker"
)

func main() {
	relayworker.Main(jobregistry.Relay)
}
