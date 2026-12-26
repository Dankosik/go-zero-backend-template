package contract

import (
	"time"

	v1 "example.com/backend/examples/invitations/events/internal/gen/events/invitations/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/runtime/strict"
)

const Stream = "INVITATIONS"

const createdRevision = 1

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

func EncodeCreated(eventID, invitationID string, at time.Time) (event.Message, error) {
	if !strict.ValidUUID(invitationID) {
		return event.Message{}, event.ErrInvalid
	}
	return Created.EncodeProto(eventID, invitationID, createdRevision, at, &v1.InvitationCreated{InvitationId: invitationID})
}

func DecodeCreated(msg event.Message) (event.Identity, InvitationCreated, error) {
	identity, payload, err := Created.DecodeProto[v1.InvitationCreated](msg)
	if err != nil {
		return event.Identity{}, InvitationCreated{}, err
	}
	if identity.Revision != createdRevision || !strict.ValidUUID(identity.Entity) || payload.GetInvitationId() != identity.Entity {
		return event.Identity{}, InvitationCreated{}, event.ErrInvalid
	}
	occurredAt, err := identity.OccurredAt()
	if err != nil {
		return event.Identity{}, InvitationCreated{}, event.ErrInvalid
	}
	return identity, InvitationCreated{InvitationID: payload.GetInvitationId(), OccurredAt: occurredAt}, nil
}
