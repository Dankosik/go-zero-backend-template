package drafted

import (
	"time"

	"google.golang.org/protobuf/proto"

	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	Destination = "ORDERS"
	Subject     = "orders.drafted.v1"
	Schema      = "urn:example:orders:drafted:v1"
)

var binding = event.Binding{
	Subject: Subject,
	Source:  "urn:example:orders",
	Type:    "example.orders.drafted.v1",
	Schema:  Schema,
}

func Encode(id string, at time.Time, payload *v1.OrderDrafted) (event.Message, error) {
	if err := Validate(payload); err != nil {
		return event.Message{}, err
	}
	return binding.EncodeProto(id, payload.GetDraftId(), 1, at, payload)
}

func Decode(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
	id, err := binding.Parse(m)
	if err != nil {
		return event.Identity{}, nil, err
	}
	payload, err := decodePayload(id, m.Data)
	if err != nil {
		return event.Identity{}, nil, err
	}
	return id, payload, nil
}

type BoundPublication interface {
	BoundMessage(event.Binding) (event.Message, event.Identity, error)
}

func DecodePublication(pub BoundPublication) (*v1.OrderDrafted, error) {
	if pub == nil {
		return nil, event.ErrInvalid
	}
	m, id, err := pub.BoundMessage(binding)
	if err != nil {
		return nil, err
	}
	return decodePayload(id, m.Data)
}

func decodePayload(id event.Identity, data []byte) (*v1.OrderDrafted, error) {
	payload := new(v1.OrderDrafted)
	if id.Revision != 1 || id.CausationID != "" || proto.Unmarshal(data, payload) != nil ||
		ValidateSnapshot(id.Entity, payload) != nil {
		return nil, event.ErrInvalid
	}
	return payload, nil
}

// ValidateSnapshot validates the draft snapshot and its event entity.
func ValidateSnapshot(entity string, p *v1.OrderDrafted) error {
	if entity != p.GetDraftId() {
		return event.ErrInvalid
	}
	return Validate(p)
}

func Validate(p *v1.OrderDrafted) error {
	if p == nil || !strict.ValidUUID(p.GetDraftId()) || !strict.ValidUUID(p.GetProductId()) || p.GetQuantity() <= 0 ||
		p.AmountMinor == nil || p.GetAmountMinor() < 0 || p.GetCurrency() != "USD" || p.GetOfferRevision() <= 0 {
		return event.ErrInvalid
	}
	return nil
}
