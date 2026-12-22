package drafted

import (
	"time"

	v1 "example.com/backend/examples/messaging/internal/gen/events/orders/v1"
	"example.com/backend/internal/platform/event"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

const (
	Destination = "ORDERS"
	Subject     = "orders.drafted.v1"
)

var binding = event.Binding{
	Subject: Subject,
	Source:  "urn:example:orders",
	Type:    "example.orders.drafted.v1",
	Schema:  "urn:example:orders:drafted:v1",
}

func Encode(id string, at time.Time, payload *v1.OrderDrafted) (event.Message, error) {
	if err := Validate(payload); err != nil {
		return event.Message{}, err
	}
	data, err := proto.Marshal(payload)
	if err != nil {
		return event.Message{}, event.ErrInvalid
	}
	return binding.Encode(id, payload.GetDraftId(), 1, at, data)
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

type boundPublication interface {
	BoundMessage(event.Binding) (event.Message, event.Identity, error)
}

func DecodePublication(pub boundPublication) (*v1.OrderDrafted, error) {
	m, id, err := pub.BoundMessage(binding)
	if err != nil {
		return nil, err
	}
	return decodePayload(id, m.Data)
}

func decodePayload(id event.Identity, data []byte) (*v1.OrderDrafted, error) {
	payload := new(v1.OrderDrafted)
	if id.Revision != 1 || id.CausationID != "" || proto.Unmarshal(data, payload) != nil ||
		id.Entity != payload.GetDraftId() || Validate(payload) != nil {
		return nil, event.ErrInvalid
	}
	return payload, nil
}

func Validate(p *v1.OrderDrafted) error {
	if p == nil || !identifier(p.GetDraftId()) || !identifier(p.GetProductId()) || p.GetQuantity() <= 0 ||
		p.AmountMinor == nil || p.GetAmountMinor() < 0 || p.GetCurrency() != "USD" || p.GetOfferRevision() <= 0 {
		return event.ErrInvalid
	}
	return nil
}

func identifier(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
