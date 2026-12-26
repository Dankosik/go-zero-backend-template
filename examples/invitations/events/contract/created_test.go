package contract_test

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/invitations/events/contract"
	v1 "example.com/backend/examples/invitations/events/internal/gen/events/invitations/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
)

func TestCreatedContract(t *testing.T) {
	eventID := uuid.NewV7().String()
	const invID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 22, 4, 15, 30, 123456000, time.UTC)

	msg, err := contract.EncodeCreated(eventID, invID, at)
	if err != nil {
		t.Fatalf("EncodeCreated valid: %v", err)
	}
	id, fact, err := contract.DecodeCreated(msg)
	if err != nil {
		t.Fatalf("DecodeCreated valid: %v", err)
	}
	if id.ID != eventID || id.Entity != invID || id.Revision != 1 || fact.InvitationID != invID || !fact.OccurredAt.Equal(at) {
		t.Fatalf("unexpected decoded values: id=%+v fact=%+v", id, fact)
	}

	t.Run("additive_unknown_proto_field", func(t *testing.T) {
		withExtra := append([]byte(nil), msg.Data...)
		withExtra = protowire.AppendTag(withExtra, 99, protowire.BytesType)
		withExtra = protowire.AppendString(withExtra, "additive-v1-field")
		extended, err := contract.Created.Encode(eventID, invID, 1, at, withExtra)
		if err != nil {
			t.Fatal(err)
		}
		gotID, gotFact, err := contract.DecodeCreated(extended)
		if err != nil || gotID.ID != eventID || gotFact.InvitationID != invID || !gotFact.OccurredAt.Equal(at) {
			t.Fatalf("additive field: got (%+v, %+v, %v)", gotID, gotFact, err)
		}
	})

	t.Run("encode_rejects_invalid_invitation", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			inv  string
		}{
			{"nil_uuid", uuid.Nil().String()},
			{"uppercase_uuid", "019FF8C0-7248-795E-8260-53BEC31E66A1"},
			{"non_uuid", "not-a-uuid"},
		} {
			if _, err := contract.EncodeCreated(eventID, tc.inv, at); !errors.Is(err, event.ErrInvalid) {
				t.Fatalf("EncodeCreated(%s) = %v, want event.ErrInvalid", tc.name, err)
			}
		}
	})

	payload, err := proto.Marshal(&v1.InvitationCreated{InvitationId: invID})
	if err != nil {
		t.Fatal(err)
	}
	mismatchPayload, err := proto.Marshal(&v1.InvitationCreated{InvitationId: "019ff8c0-7248-795e-8260-53bec31e66a2"})
	if err != nil {
		t.Fatal(err)
	}
	mustEncode := func(b event.Binding, entity string, rev int64, data []byte) event.Message {
		t.Helper()
		m, err := b.Encode(eventID, entity, rev, at, data)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}

	for _, tc := range []struct {
		name string
		msg  event.Message
		want error
	}{
		{
			name: "unsupported_type_v2",
			msg: mustEncode(event.Binding{
				Subject: contract.Created.Subject,
				Source:  contract.Created.Source,
				Type:    "example.invitations.created.v2",
				Schema:  contract.Created.Schema,
			}, invID, 1, payload),
			want: event.ErrUnsupported,
		},
		{"missing_revision", mustEncode(contract.Created, invID, 0, payload), event.ErrInvalid},
		{"revision_2", mustEncode(contract.Created, invID, 2, payload), event.ErrInvalid},
		{"entity_payload_mismatch", mustEncode(contract.Created, invID, 1, mismatchPayload), event.ErrInvalid},
		{"corrupt_protobuf", mustEncode(contract.Created, invID, 1, []byte{0xff, 0xff}), event.ErrInvalid},
		{"nil_uuid", mustEncode(contract.Created, uuid.Nil().String(), 1, payload), event.ErrInvalid},
		{"uppercase_uuid", mustEncode(contract.Created, "019FF8C0-7248-795E-8260-53BEC31E66A1", 1, payload), event.ErrInvalid},
	} {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			if _, _, err := contract.DecodeCreated(tc.msg); !errors.Is(err, tc.want) {
				t.Fatalf("DecodeCreated(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	t.Run("bound_publication", func(t *testing.T) {
		pub, err := outbox.New(contract.Stream, msg)
		if err != nil {
			t.Fatal(err)
		}
		bound, boundID, err := pub.BoundMessage(contract.Created)
		if err != nil || boundID != id {
			t.Fatalf("BoundMessage valid = (%+v, %v), want (%+v, nil)", boundID, err, id)
		}
		pubID, pubFact, err := contract.DecodeCreated(bound)
		if err != nil || pubID != id || pubFact.InvitationID != invID || !pubFact.OccurredAt.Equal(at) {
			t.Fatalf("DecodeCreated bound message = (%+v, %+v, %v)", pubID, pubFact, err)
		}

		badPub, err := outbox.New(contract.Stream, mustEncode(contract.Created, invID, 1, mismatchPayload))
		if err != nil {
			t.Fatal(err)
		}
		bound, _, err = badPub.BoundMessage(contract.Created)
		if err != nil {
			t.Fatalf("BoundMessage with mismatched entity and payload = %v", err)
		}
		if _, _, err := contract.DecodeCreated(bound); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("DecodeCreated with mismatched entity and payload = %v, want event.ErrInvalid", err)
		}

		tamperedPub := pub
		tamperedPub.PayloadSHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
		if _, _, err := tamperedPub.BoundMessage(contract.Created); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("BoundMessage tampered hash = %v, want outbox.ErrInvalid", err)
		}
	})
}
