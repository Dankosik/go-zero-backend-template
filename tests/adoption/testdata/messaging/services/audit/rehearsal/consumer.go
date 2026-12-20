//go:build messaging

package rehearsal

import "example.com/backend/tests/adoption/testdata/messaging/services/audit/internal/consumer"

var (
	Apply = consumer.Apply
	Match = consumer.Match
)
