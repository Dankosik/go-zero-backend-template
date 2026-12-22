package subscriber

import (
	"errors"
	"testing"
	"time"

	"example.com/backend/examples/invitations/events/contract"
	v1 "example.com/backend/examples/invitations/events/internal/gen/events/invitations/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/runtime"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

func TestDecodeInvitationCreated(t *testing.T) {
	eventID, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	const invID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 22, 4, 15, 30, 123456000, time.UTC)
	payload, err := proto.Marshal(&v1.InvitationCreated{InvitationId: invID})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := contract.Created.Encode(eventID.String(), invID, 1, at, payload)
	if err != nil {
		t.Fatal(err)
	}

	id, parsed, err := decode(msg)
	if err != nil {
		t.Fatalf("valid message rejected: %v", err)
	}
	if id.ID != eventID.String() || parsed.id != invID || !parsed.occurredAt.Equal(at) {
		t.Fatalf("unexpected decoded values: id=%+v parsed=%+v", id, parsed)
	}

	for _, tc := range []struct {
		name string
		key  string
		val  string
	}{
		{"quoted", "ce-time", `"` + at.Format("2006-01-02T15:04:05.000000Z") + `"`},
		{"percent_escaped", "Ce-Time", "%32" + at.Format("2006-01-02T15:04:05.000000Z")[1:]},
	} {
		t.Run("ce_time/"+tc.name, func(t *testing.T) {
			encoded, err := contract.Created.Encode(eventID.String(), invID, 1, at, payload)
			if err != nil {
				t.Fatal(err)
			}
			delete(encoded.Header, "ce-time")
			encoded.Header[tc.key] = []string{tc.val}
			gotID, gotParsed, err := decode(encoded)
			if err != nil || gotID.ID != eventID.String() || !gotParsed.occurredAt.Equal(at) {
				t.Fatalf("%s ce-time: got (%+v, %+v, %v), want at=%v", tc.name, gotID, gotParsed, err, at)
			}
		})
	}

	badRev, err := contract.Created.Encode(eventID.String(), invID, 2, at, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decode(badRev); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("revision 2 returned %v, want ErrInvalid", err)
	}

	mismatchPayload, err := proto.Marshal(&v1.InvitationCreated{InvitationId: "019ff8c0-7248-795e-8260-53bec31e66a2"})
	if err != nil {
		t.Fatal(err)
	}
	mismatchMsg, err := contract.Created.Encode(eventID.String(), invID, 1, at, mismatchPayload)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decode(mismatchMsg); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("entity mismatch returned %v, want ErrInvalid", err)
	}

	badBytes, err := contract.Created.Encode(eventID.String(), invID, 1, at, []byte{0xff, 0xff})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decode(badBytes); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("corrupt protobuf returned %v, want ErrInvalid", err)
	}

	nilIDMsg, err := contract.Created.Encode(eventID.String(), uuid.Nil.String(), 1, at, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decode(nilIDMsg); !errors.Is(err, event.ErrInvalid) {
		t.Fatalf("nil invitation UUID returned %v, want ErrInvalid", err)
	}

	wrongType := event.Binding{
		Subject: contract.Created.Subject,
		Source:  contract.Created.Source,
		Type:    "example.invitations.created.v2",
		Schema:  contract.Created.Schema,
	}
	unsupportedMsg, err := wrongType.Encode(eventID.String(), invID, 1, at, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decode(unsupportedMsg); !errors.Is(err, event.ErrUnsupported) {
		t.Fatalf("unsupported type returned %v, want ErrUnsupported", err)
	}
}

func TestSubscriberConfigLoadsExampleYAML(t *testing.T) {
	var cfg Config
	if err := local.LoadWithOptional("../cmd/subscriber/subscriber.yaml", &cfg); err != nil {
		t.Fatalf("subscriber.yaml failed to load: %v", err)
	}
	if cfg.Postgres.Database != "mail" || cfg.Postgres.User != "mail_worker" ||
		cfg.LogicalConsumer != "mail.invitation_created" || cfg.Durable != "MAIL_INVITATION_CREATED" || cfg.Generation != "g1" {
		t.Fatalf("unexpected subscriber.yaml config: %+v", cfg)
	}
}
