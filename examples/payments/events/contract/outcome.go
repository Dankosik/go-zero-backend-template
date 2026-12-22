package contract

import "example.com/backend/internal/platform/event"

const Stream = "PAYMENTS"

var Outcome = event.Binding{
	Subject: "payments.outcome.v1",
	Source:  "urn:example:payments",
	Type:    "example.payments.outcome.v1",
	Schema:  "urn:example:payments:outcome:v1",
}
