package main

import "example.com/backend/examples/invitations/events/worker"

func main() {
	worker.Relay().Main("examples/invitations/events/cmd/worker/worker.yaml")
}
