package main

import "example.com/backend/examples/payments/events/worker"

func main() {
	worker.Relay().Main("examples/payments/events/cmd/relay/relay.yaml")
}
