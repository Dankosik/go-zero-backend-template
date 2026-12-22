package main

import (
	"example.com/backend/examples/messaging/audit/internal/consumer"
	"example.com/backend/internal/platform/inbox/redrive"
)

func main() {
	redrive.Main("audit", redrive.Handler{Apply: consumer.Apply, Match: consumer.Match})
}
