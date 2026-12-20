package drafted

import (
	"time"

	"example.com/backend/internal/platform/event"
	v1 "example.com/backend/tests/adoption/testdata/messaging/internal/gen/events/orders/v1"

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
	return binding.Encode(id, payload.DraftId, 1, at, data)
}

func Decode(m event.Message) (event.Identity, *v1.OrderDrafted, error) {
	id, err := binding.Parse(m)
	if err != nil {
		return event.Identity{}, nil, err
	}
	payload := new(v1.OrderDrafted)
	if id.Revision != 1 || id.CausationID != "" || proto.Unmarshal(m.Data, payload) != nil ||
		id.Entity != payload.DraftId || Validate(payload) != nil {
		return event.Identity{}, nil, event.ErrInvalid
	}
	return id, payload, nil
}

func Validate(p *v1.OrderDrafted) error {
	if p == nil || !identifier(p.DraftId) || !identifier(p.ProductId) || p.GetQuantity() <= 0 ||
		p.AmountMinor == nil || p.GetAmountMinor() < 0 || p.Currency != "USD" || p.GetOfferRevision() <= 0 {
		return event.ErrInvalid
	}
	return nil
}

func identifier(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
