package expiry_test

import (
	"bytes"
	"encoding/json/v2"
	"os"
	"testing"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/tests/fixtures/retained"
)

func TestRetainedExpiryArguments(t *testing.T) {
	retained.Cases{
		"order_draft_expiry_v1.json": checkExpiryV1,
	}.Check(t, os.DirFS("../../../../../tests/compatibility/jobs"), "order_draft_expiry_")
}

func checkExpiryV1(t *testing.T, raw []byte) {
	var got expiry.DraftExpiryCheck
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	want := expiry.DraftExpiryCheck{
		TenantID: "10000000-0000-4000-8000-000000000001",
		DraftID:  "20000000-0000-4000-8000-000000000002",
		Revision: 4,
	}
	if got != want || got.Kind() != "order_draft_expiry_v1" {
		t.Fatal("retained job changed meaning")
	}
	if current, err := json.Marshal(want); err != nil || !bytes.Equal(current, bytes.TrimSpace(raw)) {
		t.Fatal("expiry writer diverged from the v1 contract")
	}
}
