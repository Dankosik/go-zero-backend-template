package contract

import (
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	v1 "example.com/backend/examples/invitations/events/internal/gen/events/invitations/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/runtime/strict"
)

const Stream = "INVITATIONS"

var Created = event.Binding{
	Subject: "invitations.created.v1",
	Source:  "urn:example:invitations",
	Type:    "example.invitations.created.v1",
	Schema:  "urn:example:invitations:created:v1",
}

type InvitationCreated struct {
	InvitationID string
	OccurredAt   time.Time
}

type BoundPublication interface {
	BoundMessage(event.Binding) (event.Message, event.Identity, error)
}

func EncodeCreated(id, invitation string, at time.Time) (event.Message, error) {
	if !strict.ValidUUID(invitation) {
		return event.Message{}, event.ErrInvalid
	}
	data, err := proto.Marshal(&v1.InvitationCreated{InvitationId: invitation})
	if err != nil {
		return event.Message{}, event.ErrInvalid
	}
	return Created.Encode(id, invitation, 1, at, data)
}

func DecodeCreated(msg event.Message) (event.Identity, InvitationCreated, error) {
	id, err := Created.Parse(msg)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	fact, err := decodePayload(id, msg.Data)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	return id, fact, nil
}

func DecodePublication(pub BoundPublication) (event.Identity, InvitationCreated, error) {
	if pub == nil {
		return event.Identity{}, InvitationCreated{}, event.ErrInvalid
	}
	msg, id, err := pub.BoundMessage(Created)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, errors.Join(event.ErrInvalid, err)
	}
	fact, err := decodePayload(id, msg.Data)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	return id, fact, nil
}

func decodePayload(id event.Identity, raw []byte) (InvitationCreated, error) {
	var data v1.InvitationCreated
	if id.Revision != 1 || !strict.ValidUUID(id.Entity) ||
		proto.Unmarshal(raw, &data) != nil || data.GetInvitationId() != id.Entity {
		return InvitationCreated{}, event.ErrInvalid
	}
	occurredAt, err := id.OccurredAt()
	if err != nil {
		return InvitationCreated{}, event.ErrInvalid
	}
	return InvitationCreated{InvitationID: data.GetInvitationId(), OccurredAt: occurredAt}, nil
}
