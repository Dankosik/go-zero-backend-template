//go:build smoke

package smoke_test

import (
	"fmt"
	"testing"
	"time"

	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	v1 "example.com/backend/tests/adoption/testdata/messaging/internal/gen/events/orders/v1"
	"example.com/backend/tests/adoption/testdata/messaging/internal/smoke"
	"github.com/nats-io/nats.go"
)

func TestSmoke(t *testing.T) {
	ctx, pool, publisher := smoke.Worker(t, "audit", "orders_pub")
	const id = "0194f5c5-1234-7000-8000-000000000003"
	const draft = "00000000-0000-4000-8000-000000000004"
	if publisher != nil {
		m, err := drafted.Encode(id, time.Now(), &v1.OrderDrafted{DraftId: draft, ProductId: "00000000-0000-4000-8000-000000000001", Quantity: new(int32(1)), AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7))})
		smoke.Check(t, err)
		_, err = publisher.Publish(ctx, drafted.Destination, &nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data})
		smoke.Check(t, err)
	}
	for {
		var count int
		smoke.Check(t, pool.QueryRow(ctx, `SELECT count(*) FROM app.inbox i JOIN app.audit_entry e USING(logical_consumer,event_id)
       WHERE i.logical_consumer='audit.order_drafted' AND i.event_id=$1 AND e.draft_id=$2 AND e.amount_minor=100 AND i.stream_sequence=1`, id, draft).Scan(&count))
		if count == 1 {
			break
		}
		if publisher == nil || ctx.Err() != nil {
			t.Fatal("missing durable audit entry")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if publisher != nil {
		fmt.Println("SMOKE_EFFECT")
	}
}
