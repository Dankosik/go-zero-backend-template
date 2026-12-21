//go:build integration

package rehearsal

import "example.com/backend/examples/messaging/audit/internal/consumer"

var (
	Apply = consumer.Apply
	Match = consumer.Match
)
