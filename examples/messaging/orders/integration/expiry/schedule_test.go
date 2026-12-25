package expiry_test

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"os"
	"testing"
	"time"

	"example.com/backend/examples/messaging/orders/internal/expiry"
	"example.com/backend/tests/fixtures/retained"
)

func TestScheduleRejectsInvalidInput(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		name     string
		check    expiry.DraftExpiryCheck
		deadline time.Time
	}{
		{"empty_tenant", expiry.DraftExpiryCheck{DraftID: "d", Revision: 1}, now},
		{"empty_draft", expiry.DraftExpiryCheck{TenantID: "t", Revision: 1}, now},
		{"zero_revision", expiry.DraftExpiryCheck{TenantID: "t", DraftID: "d", Revision: 0}, now},
		{"zero_deadline", expiry.DraftExpiryCheck{TenantID: "t", DraftID: "d", Revision: 1}, time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := expiry.Schedule(t.Context(), nil, nil, tc.check, tc.deadline); !errors.Is(err, expiry.ErrSchedule) {
				t.Fatalf("got %v, want ErrSchedule", err)
			}
		})
	}
}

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
