package contract_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"example.com/backend/examples/invitations/events/contract"
	v1 "example.com/backend/examples/invitations/events/internal/gen/events/invitations/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
)

func TestCreatedContract(t *testing.T) {
	eventID := uuid.Must(uuid.NewV7()).String()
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

	for _, tc := range []struct {
		name string
		key  string
		val  string
	}{
		{"quoted", "ce-time", `"` + at.Format("2006-01-02T15:04:05.000000Z") + `"`},
		{"percent_escaped", "Ce-Time", "%32" + at.Format("2006-01-02T15:04:05.000000Z")[1:]},
	} {
		t.Run("ce_time/"+tc.name, func(t *testing.T) {
			encoded, err := contract.EncodeCreated(eventID, invID, at)
			if err != nil {
				t.Fatal(err)
			}
			delete(encoded.Header, "ce-time")
			encoded.Header[tc.key] = []string{tc.val}
			gotID, gotFact, err := contract.DecodeCreated(encoded)
			if err != nil || gotID.ID != eventID || gotFact.InvitationID != invID || !gotFact.OccurredAt.Equal(at) {
				t.Fatalf("%s ce-time: got (%+v, %+v, %v)", tc.name, gotID, gotFact, err)
			}
		})
	}

	t.Run("encode_rejects_invalid_inputs", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			id   string
			inv  string
			at   time.Time
		}{
			{"nil_invitation", eventID, uuid.Nil.String(), at},
			{"uppercase_invitation", eventID, "019FF8C0-7248-795E-8260-53BEC31E66A1", at},
			{"non_uuid_invitation", eventID, "not-a-uuid", at},
			{"non_v7_event_id", uuid.NewString(), invID, at},
			{"zero_time", eventID, invID, time.Time{}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := contract.EncodeCreated(tc.id, tc.inv, tc.at); !errors.Is(err, event.ErrInvalid) {
					t.Fatalf("EncodeCreated(%s) = %v, want event.ErrInvalid", tc.name, err)
				}
			})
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
		{
			name: "unsupported_schema_v2",
			msg: mustEncode(event.Binding{
				Subject: contract.Created.Subject,
				Source:  contract.Created.Source,
				Type:    contract.Created.Type,
				Schema:  "urn:example:invitations:created:v2",
			}, invID, 1, payload),
			want: event.ErrUnsupported,
		},
		{
			name: "unsupported_content_type",
			msg: func() event.Message {
				m := mustEncode(contract.Created, invID, 1, payload)
				m.Header["ce-datacontenttype"] = []string{"application/json"}
				return m
			}(),
			want: event.ErrUnsupported,
		},
		{
			name: "unsupported_specversion",
			msg: func() event.Message {
				m := mustEncode(contract.Created, invID, 1, payload)
				m.Header["ce-specversion"] = []string{"2.0"}
				return m
			}(),
			want: event.ErrUnsupported,
		},
		{
			name: "wrong_subject",
			msg: mustEncode(event.Binding{
				Subject: "invitations.revoked.v1",
				Source:  contract.Created.Source,
				Type:    contract.Created.Type,
				Schema:  contract.Created.Schema,
			}, invID, 1, payload),
			want: event.ErrInvalid,
		},
		{
			name: "wrong_source",
			msg: mustEncode(event.Binding{
				Subject: contract.Created.Subject,
				Source:  "urn:example:other",
				Type:    contract.Created.Type,
				Schema:  contract.Created.Schema,
			}, invID, 1, payload),
			want: event.ErrInvalid,
		},
		{
			name: "missing_revision",
			msg:  mustEncode(contract.Created, invID, 0, payload),
			want: event.ErrInvalid,
		},
		{
			name: "revision_2",
			msg:  mustEncode(contract.Created, invID, 2, payload),
			want: event.ErrInvalid,
		},
		{
			name: "entity_payload_mismatch",
			msg:  mustEncode(contract.Created, invID, 1, mismatchPayload),
			want: event.ErrInvalid,
		},
		{
			name: "corrupt_protobuf",
			msg:  mustEncode(contract.Created, invID, 1, []byte{0xff, 0xff}),
			want: event.ErrInvalid,
		},
		{
			name: "nil_uuid",
			msg:  mustEncode(contract.Created, uuid.Nil.String(), 1, payload),
			want: event.ErrInvalid,
		},
		{
			name: "uppercase_uuid",
			msg:  mustEncode(contract.Created, "019FF8C0-7248-795E-8260-53BEC31E66A1", 1, payload),
			want: event.ErrInvalid,
		},
	} {
		t.Run("decode/"+tc.name, func(t *testing.T) {
			if _, _, err := contract.DecodeCreated(tc.msg); !errors.Is(err, tc.want) {
				t.Fatalf("DecodeCreated(%s) = %v, want %v", tc.name, err, tc.want)
			}
		})
	}

	t.Run("decode_publication", func(t *testing.T) {
		pub, err := outbox.New(contract.Stream, msg)
		if err != nil {
			t.Fatal(err)
		}
		pubID, pubFact, err := contract.DecodePublication(pub)
		if err != nil || pubID.ID != eventID || pubFact.InvitationID != invID || !pubFact.OccurredAt.Equal(at) {
			t.Fatalf("DecodePublication valid = (%+v, %+v, %v)", pubID, pubFact, err)
		}

		badMsg := mustEncode(contract.Created, invID, 1, mismatchPayload)
		badPub, err := outbox.New(contract.Stream, badMsg)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := contract.DecodePublication(badPub); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("DecodePublication mismatch = %v, want event.ErrInvalid", err)
		}

		tamperedPub := pub
		tamperedPub.PayloadSHA256 = "0000000000000000000000000000000000000000000000000000000000000000"
		if _, _, err := contract.DecodePublication(tamperedPub); !errors.Is(err, event.ErrInvalid) || !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("DecodePublication tampered hash = %v, want event.ErrInvalid and outbox.ErrInvalid", err)
		}

		wrongSubjectPub := pub
		wrongSubjectPub.Subject = "invitations.created.v2"
		if _, _, err := contract.DecodePublication(wrongSubjectPub); !errors.Is(err, event.ErrInvalid) || !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("DecodePublication wrong subject = %v, want event.ErrInvalid and outbox.ErrInvalid", err)
		}

		if _, _, err := contract.DecodePublication(nil); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("DecodePublication nil = %v, want event.ErrInvalid", err)
		}
	})
}
