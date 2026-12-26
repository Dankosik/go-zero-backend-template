package contract

import (
	"time"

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

func EncodeCreated(id, invitation string, at time.Time) (event.Message, error) {
	if !strict.ValidUUID(invitation) {
		return event.Message{}, event.ErrInvalid
	}
	return Created.EncodeProto(id, invitation, 1, at, &v1.InvitationCreated{InvitationId: invitation})
}

func DecodeCreated(msg event.Message) (event.Identity, InvitationCreated, error) {
	id, data, err := Created.DecodeProto[v1.InvitationCreated](msg)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	if id.Revision != 1 || !strict.ValidUUID(id.Entity) || data.GetInvitationId() != id.Entity {
		return event.Identity{}, InvitationCreated{}, event.ErrInvalid
	}
	occurredAt, err := id.OccurredAt()
	if err != nil {
		return event.Identity{}, InvitationCreated{}, event.ErrInvalid
	}
	return id, InvitationCreated{InvitationID: data.GetInvitationId(), OccurredAt: occurredAt}, nil
}
