package relayworker

import (
	"testing"

	"example.com/backend/internal/platform/runtime"
)

func TestExampleConfig(t *testing.T) {
	var c config
	if err := local.Load("../../etc/orders-worker.yaml", &c); err != nil {
		t.Fatalf("load orders-worker.yaml: %v", err)
	}
}
