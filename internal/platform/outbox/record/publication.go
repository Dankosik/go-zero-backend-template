// Package outbox encodes immutable transactional outbox publication jobs for
// River.
package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/runtime/correlation"
)

const (
	Kind  = "publish_event_v1"
	Queue = "publish"
)

var ErrInvalid = errors.New("publication_invalid")

type Recording struct {
	EventID string
	JobID   int64
	Binding [32]byte
}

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

func (PublishEventV1) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: Queue}
}

func New(destination string, msg event.Message) (PublishEventV1, error) {
	id, err := event.Parse(msg)
	if err != nil {
		return PublishEventV1{}, ErrInvalid
	}
	if !validDestination(destination) || !producerHeaders(msg.Header, id.ID) {
		return PublishEventV1{}, ErrInvalid
	}
	headers := make(map[string][]string, len(msg.Header))
	var traceparent string
	for key, values := range msg.Header {
		if key == "traceparent" {
			traceparent = values[0]
			continue
		}
		headers[key] = slices.Clone(values)
	}
	return PublishEventV1{
		EnvelopeVersion:     1,
		Destination:         destination,
		EventID:             id.ID,
		Subject:             msg.Subject,
		ImmutableAttributes: headers,
		PayloadBase64:       base64.StdEncoding.EncodeToString(msg.Data),
		PayloadSHA256:       id.SHA256,
		ApprovedTraceparent: traceparent,
	}, nil
}

func validDestination(name string) bool {
	return name != "" && utf8.ValidString(name) && !strings.ContainsAny(name, ".*>/\\") &&
		!strings.ContainsFunc(name, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

func producerHeaders(h map[string][]string, id string) bool {
	for key := range h {
		if !strings.HasPrefix(key, "ce-") && key != "Nats-Msg-Id" && key != "traceparent" {
			return false
		}
	}
	return len(h["ce-id"]) == 1 && h["ce-id"][0] == id
}

// Binding returns the deterministic SHA-256 digest of pub excluding ApprovedTraceparent.
// The encoding/json/v2 options pin canonical formatting (including v1-compatible escaping,
// nil-as-null, and AllowInvalidUTF8 so non-UTF8 inputs cannot cause Marshal errors).
// Verify that upgrades preserve the digests of previously recorded publications.
func (pub PublishEventV1) Binding() [32]byte {
	canonical := pub
	canonical.ApprovedTraceparent = ""
	data, _ := json.Marshal( //nolint:errchkjson // PublishEventV1 contains only JSON-serializable fields
		canonical,
		json.Deterministic(true),
		json.FormatNilMapAsNull(true),
		json.FormatNilSliceAsNull(true),
		jsontext.EscapeForHTML(true),
		jsontext.EscapeForJS(true),
		jsontext.AllowInvalidUTF8(true),
		jsontext.AllowDuplicateNames(true),
	)
	return sha256.Sum256(data)
}

func (pub PublishEventV1) Message() (event.Message, error) {
	msg, _, err := pub.message(event.Parse)
	return msg, err
}

func (pub PublishEventV1) BoundMessage(binding event.Binding) (event.Message, event.Identity, error) {
	return pub.message(binding.Parse)
}

func (pub PublishEventV1) message(parse func(event.Message) (event.Identity, error)) (event.Message, event.Identity, error) {
	if pub.EnvelopeVersion != 1 || !validDestination(pub.Destination) {
		return event.Message{}, event.Identity{}, ErrInvalid
	}
	data, err := base64.StdEncoding.Strict().DecodeString(pub.PayloadBase64)
	if err != nil || strings.ContainsAny(pub.PayloadBase64, "\r\n") {
		return event.Message{}, event.Identity{}, ErrInvalid
	}
	headers := make(map[string][]string, len(pub.ImmutableAttributes)+1)
	for key, values := range pub.ImmutableAttributes {
		if strings.EqualFold(key, "traceparent") {
			return event.Message{}, event.Identity{}, ErrInvalid
		}
		headers[key] = slices.Clone(values)
	}
	if pub.ApprovedTraceparent != "" {
		headers["traceparent"] = []string{pub.ApprovedTraceparent}
	}
	msg := event.Message{Subject: pub.Subject, Header: headers, Data: data}
	id, err := parse(msg)
	if err != nil || id.ID != pub.EventID || id.SHA256 != pub.PayloadSHA256 || !producerHeaders(headers, id.ID) {
		return event.Message{}, event.Identity{}, ErrInvalid
	}
	return msg, id, nil
}

// Record enqueues a publication to the caller's chosen destination in tx.
// The returned Recording identifies the event and job for callers that persist
// their own publication receipts. Other callers may discard it.
func Record(ctx context.Context, tx pgx.Tx, client *river.Client[pgx.Tx], destination string, msg event.Message) (Recording, error) {
	pub, err := New(destination, msg)
	if err != nil {
		return Recording{}, err
	}
	if pub.ApprovedTraceparent == "" {
		pub.ApprovedTraceparent = correlation.Traceparent(ctx)
	}
	result, err := client.InsertTx(ctx, tx, pub, nil)
	if err != nil {
		return Recording{}, err
	}
	return Recording{EventID: pub.EventID, JobID: result.Job.ID, Binding: pub.Binding()}, nil
}
