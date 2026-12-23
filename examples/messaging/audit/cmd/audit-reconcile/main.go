package main

import (
	"example.com/backend/examples/messaging/internal/drafted"
	"example.com/backend/internal/platform/inbox/reconcile"
)

func main() {
	reconcile.Main(reconcile.Command{
		Owner:       "audit",
		Stream:      drafted.Destination,
		Filter:      drafted.Subject,
		DefaultFile: "examples/messaging/audit/etc/audit-reconcile.yaml",
	})
}
