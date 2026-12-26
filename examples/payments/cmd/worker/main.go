package main

import payworker "example.com/backend/examples/payments/worker"

func main() {
	payworker.WorkerCommand("examples/payments/cmd/worker/worker.yaml", payworker.LocalWorker).Main()
}
