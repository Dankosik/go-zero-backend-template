package idempotency

import "testing"

func TestIntentionalFailure(t *testing.T) { t.Fatalf("intentional-load-failure-sentinel-42") }
