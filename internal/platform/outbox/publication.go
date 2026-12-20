package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
)

const (
	Kind  = "publish_event_v1"
	Queue = "publish"
)

var ErrInvalid = errors.New("publication_invalid")

type PublishEventV1 struct {
	EnvelopeVersion     int                 `json:"envelope_version"`
	Destination         string              `json:"destination"`
	EventID             string              `json:"event_id"`
	Subject             string              `json:"subject"`
	ImmutableAttributes map[string][]string `json:"immutable_attributes"`
	PayloadBase64       string              `json:"payload_base64"`
	PayloadSHA256       string              `json:"payload_sha256"`
	ApprovedTraceparent string              `json:"approved_traceparent,omitempty"`
}

func (PublishEventV1) Kind() string { return Kind }

func New(destination string, msg event.Message) (PublishEventV1, error) {
	id, err := event.Parse(msg)
	if err != nil || !validDestination(destination) || !producerHeaders(msg.Header, id.ID) {
		return PublishEventV1{}, ErrInvalid
	}
	headers := make(map[string][]string, len(msg.Header))
	for key, values := range msg.Header {
		if !strings.EqualFold(key, "traceparent") {
			headers[key] = slices.Clone(values)
		}
	}
	return PublishEventV1{
		EnvelopeVersion:     1,
		Destination:         destination,
		EventID:             id.ID,
		Subject:             msg.Subject,
		ImmutableAttributes: headers,
		PayloadBase64:       base64.StdEncoding.EncodeToString(msg.Data),
		PayloadSHA256:       id.SHA256,
		ApprovedTraceparent: msg.Traceparent(),
	}, nil
}

func validDestination(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsAny(name, ".*>/\\") &&
		strings.IndexFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}

func producerHeaders(h map[string][]string, id string) bool {
	for key := range h {
		if !strings.HasPrefix(key, "ce-") && key != "Nats-Msg-Id" && key != "traceparent" {
			return false
		}
	}
	return len(h["ce-id"]) == 1 && h["ce-id"][0] == id
}

func (pub PublishEventV1) Binding() [32]byte {
	pub.ApprovedTraceparent = ""
	data, _ := json.Marshal(pub)
	return sha256.Sum256(data)
}

func (pub PublishEventV1) Message() (event.Message, error) {
	if pub.EnvelopeVersion != 1 || !validDestination(pub.Destination) {
		return event.Message{}, ErrInvalid
	}
	data, err := base64.StdEncoding.Strict().DecodeString(pub.PayloadBase64)
	if err != nil || strings.ContainsAny(pub.PayloadBase64, "\r\n") {
		return event.Message{}, ErrInvalid
	}
	headers := make(map[string][]string, len(pub.ImmutableAttributes)+1)
	for key, values := range pub.ImmutableAttributes {
		if strings.EqualFold(key, "traceparent") {
			return event.Message{}, ErrInvalid
		}
		headers[key] = slices.Clone(values)
	}
	if pub.ApprovedTraceparent != "" {
		headers["traceparent"] = []string{pub.ApprovedTraceparent}
	}
	msg := event.Message{Subject: pub.Subject, Header: headers, Data: data}
	id, err := event.Parse(msg)
	if err != nil || id.ID != pub.EventID || id.SHA256 != pub.PayloadSHA256 || !producerHeaders(headers, id.ID) {
		return event.Message{}, ErrInvalid
	}
	return msg, nil
}

func Enqueue(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], pub PublishEventV1) (int64, error) {
	if _, err := pub.Message(); err != nil {
		return 0, err
	}
	result, err := client.InsertTx(ctx, tx, pub, &river.InsertOpts{Queue: Queue})
	if err != nil {
		return 0, err
	}
	return result.Job.ID, nil
}
