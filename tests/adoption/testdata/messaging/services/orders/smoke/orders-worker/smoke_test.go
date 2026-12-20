//go:build smoke

package smoke_test

import (
	"fmt"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	"example.com/backend/tests/adoption/testdata/messaging/internal/smoke"
)

func TestSmoke(t *testing.T) {
	ctx, pool, observer := smoke.Worker(t, "orders", "audit_recovery")
	var count, completed uint64
	for {
		smoke.Check(t, pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE j.state='completed')
      FROM app.draft_request d LEFT JOIN app.river_job j ON j.id=d.publication_job_id`).Scan(&count, &completed))
		if count != 4 {
			t.Fatalf("expected four accepted drafts, got %d", count)
		}
		if completed == count {
			break
		}
		if observer == nil || ctx.Err() != nil {
			t.Fatal("publication did not complete")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if observer == nil {
		return
	}
	stream, err := observer.JS.Stream(ctx, drafted.Destination)
	smoke.Check(t, err)
	if stream.CachedInfo().State.Msgs != count {
		t.Fatal("published count differs from accepted drafts")
	}
	seen := map[string]bool{}
	for seq := uint64(1); seq <= count; seq++ {
		raw, err := stream.GetMsg(ctx, seq)
		smoke.Check(t, err)
		id, payload, err := drafted.Decode(event.Message{Subject: raw.Subject, Header: raw.Header, Data: raw.Data})
		smoke.Check(t, err)
		var draft string
		smoke.Check(t, pool.QueryRow(ctx, "SELECT draft_id::text FROM app.draft_request WHERE event_id=$1", id.ID).Scan(&draft))
		if draft != payload.DraftId || seen[draft] || payload.GetAmountMinor() != 100 {
			t.Fatal("unexpected or repeated published draft")
		}
		seen[draft] = true
	}
	fmt.Println("SMOKE_EFFECT")
}
