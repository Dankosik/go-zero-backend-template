package subscriber

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"example.com/backend/examples/invitations/events/contract"
)

func TestDecodeInvitationCreated(t *testing.T) {
	eventID, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	const invID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 22, 4, 15, 30, 123456000, time.UTC)
	msg, err := contract.EncodeCreated(eventID.String(), invID, at)
	if err != nil {
		t.Fatal(err)
	}

	id, parsed, err := contract.DecodeCreated(msg)
	if err != nil {
		t.Fatalf("valid message rejected: %v", err)
	}
	if id.ID != eventID.String() || parsed.InvitationID != invID || !parsed.OccurredAt.Equal(at) ||
		deliveryKey(parsed.InvitationID) != "invitation:"+invID {
		t.Fatalf("unexpected decoded values: id=%+v parsed=%+v", id, parsed)
	}

	for _, tc := range []struct {
		name            string
		logicalConsumer string
		generation      string
	}{
		{"empty_consumer", "", "g1"},
		{"padded_consumer", " mail.invitation_created ", "g1"},
		{"empty_generation", LogicalConsumer, ""},
		{"padded_generation", LogicalConsumer, " g1 "},
		{"nil_consumer_handle", LogicalConsumer, "g1"},
	} {
		t.Run("run/"+tc.name, func(t *testing.T) {
			if err := Run(t.Context(), nil, nil, tc.logicalConsumer, tc.generation); !errors.Is(err, ErrConfig) {
				t.Fatalf("Run(%s) = %v, want ErrConfig", tc.name, err)
			}
		})
	}
	if err := CheckAccess(t.Context(), nil); !errors.Is(err, ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrAccess", err)
	}
}
