package expiry_test

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/expiry"
)

func TestRetainedExpiryArguments(t *testing.T) {
	raw, err := os.ReadFile("../../../../../../../compatibility/jobs/order_draft_expiry_v1.json")
	if err != nil {
		t.Fatal(err)
	}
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
