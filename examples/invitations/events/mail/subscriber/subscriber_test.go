package subscriber

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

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

	if apply, err := NewApply(); err != nil || apply == nil {
		t.Fatalf("NewApply = (%v, %v), want non-nil apply", apply, err)
	}
	if err := CheckAccess(t.Context(), nil); !errors.Is(err, ErrAccess) {
		t.Fatalf("CheckAccess(nil) = %v, want ErrAccess", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := CheckAccess(canceled, &pgxpool.Pool{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckAccess(canceled) = %v, want context.Canceled", err)
	}
}
