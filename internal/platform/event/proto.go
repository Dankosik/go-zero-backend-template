package event

import (
	"time"

	"google.golang.org/protobuf/proto"
)

// EncodeProto encodes a new occurrence after the caller validates the fact.
// Retry a stored publication with its original bytes.
func (b Binding) EncodeProto(id, entity string, revision int64, at time.Time, payload proto.Message) (Message, error) {
	data, err := proto.Marshal(payload)
	if err != nil || data == nil {
		return Message{}, ErrInvalid
	}
	return b.Encode(id, entity, revision, at, data)
}

// DecodeProto checks the binding before decoding a fresh generated message.
// The caller must still check the entity, revision and business rules.
func (b Binding) DecodeProto[T any, P interface {
	*T
	proto.Message
}](m Message) (Identity, P, error) {
	id, err := b.Parse(m)
	if err != nil {
		return Identity{}, nil, err
	}
	payload := P(new(T))
	if proto.Unmarshal(m.Data, payload) != nil {
		return Identity{}, nil, ErrInvalid
	}
	return id, payload, nil
}
