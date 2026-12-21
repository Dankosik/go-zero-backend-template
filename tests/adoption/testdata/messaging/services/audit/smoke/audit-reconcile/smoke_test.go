//go:build smoke

package smoke_test

import (
	"fmt"
	"os"
	"testing"

	"example.com/backend/internal/platform/inbox/reconcile"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	"example.com/backend/tests/adoption/testdata/messaging/internal/smoke"
)

func TestSmoke(t *testing.T) {
	ctx, pool, reader := smoke.Worker(t, "audit", "")
	sub := reconcile.Subscription{LogicalConsumer: "audit.order_drafted", Generation: "g1", Stream: drafted.Destination, Filter: drafted.Subject, Durable: "AUDIT_ORDER_DRAFTED"}
	if os.Getenv("SMOKE_MODE") == "setup" {
		smoke.Check(t, sub.Register(ctx, pool, reader.JS, 1, 0))
		return
	}
	var complete bool
	smoke.Check(t, pool.QueryRow(ctx, `SELECT pass_count=1 AND through_sequence=1 AND completed_at IS NOT NULL AND cardinality(pending_sequences)=0 FROM app.inbox_subscription
     WHERE logical_consumer=$1 AND stream_generation=$2`, sub.LogicalConsumer, sub.Generation).Scan(&complete))
	if !complete {
		t.Fatal("missing completed reconciliation pass")
	}
	fmt.Println("SMOKE_EFFECT")
}
