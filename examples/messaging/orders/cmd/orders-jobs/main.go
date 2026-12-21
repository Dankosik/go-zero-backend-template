package main

import (
	"example.com/backend/examples/messaging/orders/internal/expiryworker"
	"example.com/backend/examples/messaging/orders/internal/jobregistry"
)

func main() {
	expiryworker.Main(jobregistry.Local)
}
