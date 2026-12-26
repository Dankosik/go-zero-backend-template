package event

import (
	"time"

	"google.golang.org/protobuf/proto"
)

func (b Binding) EncodeProto(id, entity string, revision int64, at time.Time, payload proto.Message) (Message, error) {
	data, err := proto.Marshal(payload)
	if err != nil || data == nil {
		return Message{}, ErrInvalid
	}
	return b.Encode(id, entity, revision, at, data)
}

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
