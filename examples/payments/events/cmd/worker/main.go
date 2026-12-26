package main

import (
	"example.com/backend/examples/payments/events/jobregistry"
	payworker "example.com/backend/examples/payments/worker"
)

func main() {
	payworker.WorkerCommand("examples/payments/events/cmd/worker/worker.yaml", jobregistry.PaymentWorker).Main()
}
