package contract

import "example.com/backend/internal/platform/event"

const Stream = "INVITATIONS"

var Created = event.Binding{
	Subject: "invitations.created.v1",
	Source:  "urn:example:invitations",
	Type:    "example.invitations.created.v1",
	Schema:  "urn:example:invitations:created:v1",
}
