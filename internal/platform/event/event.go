package event

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

var (
	ErrUnsupported = errors.New("unsupported event contract")
	ErrInvalid     = errors.New("invalid event")
)

const (
	microseconds = "2006-01-02T15:04:05.000000Z"
	nanoseconds  = "2006-01-02T15:04:05.000000000Z"
	contentType  = "application/protobuf"
)

type Message struct {
	Subject string
	Header  map[string][]string
	Data    []byte
}

type Binding struct {
	Subject string
	Source  string
	Type    string
	Schema  string
}

type Identity struct {
	Subject     string
	ID          string
	CausationID string
	Source      string
	Type        string
	Entity      string
	TimeRaw     string
	Schema      string
	Revision    int64
	SHA256      string
}

func (b Binding) Encode(id, entity string, revision int64, at time.Time, data []byte) (Message, error) {
	if at.IsZero() {
		return Message{}, ErrInvalid
	}
	m := Message{
		Subject: b.Subject,
		Header: map[string][]string{
			"Nats-Msg-Id":        {id},
			"ce-id":              {id},
			"ce-specversion":     {"1.0"},
			"ce-source":          {encodeAttribute(b.Source)},
			"ce-type":            {encodeAttribute(b.Type)},
			"ce-subject":         {encodeAttribute(entity)},
			"ce-time":            {at.UTC().Truncate(time.Microsecond).Format(microseconds)},
			"ce-dataschema":      {encodeAttribute(b.Schema)},
			"ce-datacontenttype": {contentType},
		},
		Data: data,
	}
	if revision != 0 {
		m.Header["ce-entityrevision"] = []string{strconv.FormatInt(revision, 10)}
	}
	if _, err := b.parse(m, false); err != nil {
		return Message{}, err
	}
	return m, nil
}

func (b Binding) Parse(m Message) (Identity, error) {
	return b.parse(m, true)
}

func (b Binding) parse(m Message, hashPayload bool) (Identity, error) {
	id, err := parse(m, hashPayload)
	if err != nil {
		return Identity{}, err
	}
	if b.Subject != id.Subject || b.Source != id.Source {
		return Identity{}, ErrInvalid
	}
	if b.Type != id.Type || b.Schema != id.Schema {
		return Identity{}, ErrUnsupported
	}
	return id, nil
}

func Parse(m Message) (Identity, error) {
	return parse(m, true)
}

func parse(m Message, hashPayload bool) (Identity, error) {
	if !validSubject(m.Subject) {
		return Identity{}, ErrInvalid
	}
	h, timeRaw, err := attributes(m.Header)
	if err != nil {
		return Identity{}, err
	}
	if h["ce-specversion"] != "1.0" || h["ce-datacontenttype"] != contentType {
		return Identity{}, ErrUnsupported
	}
	if !validID(h["ce-id"]) || h["ce-id"] != h["nats-msg-id"] {
		return Identity{}, ErrInvalid
	}
	if cause, ok := h["ce-causationid"]; ok && (!validID(cause) || cause == h["ce-id"]) {
		return Identity{}, ErrInvalid
	}
	if _, err := url.Parse(h["ce-source"]); err != nil {
		return Identity{}, ErrInvalid
	}
	if schema, err := url.Parse(h["ce-dataschema"]); err != nil || !schema.IsAbs() {
		return Identity{}, ErrInvalid
	}
	raw := h["ce-time"]
	layout := microseconds
	if len(raw) == len(nanoseconds) {
		layout = nanoseconds
	}
	if at, err := time.Parse(layout, raw); err != nil || at.IsZero() || at.Format(layout) != raw {
		return Identity{}, ErrInvalid
	}
	var revision int64
	if v, ok := h["ce-entityrevision"]; ok {
		revision, err = strconv.ParseInt(v, 10, 64)
		if err != nil || revision <= 0 || strconv.FormatInt(revision, 10) != v {
			return Identity{}, ErrInvalid
		}
	}
	if v, ok := h["traceparent"]; ok && !parseTraceparent(v).IsValid() {
		return Identity{}, ErrInvalid
	}
	id := Identity{
		Subject:     m.Subject,
		ID:          h["ce-id"],
		CausationID: h["ce-causationid"],
		Source:      h["ce-source"],
		Type:        h["ce-type"],
		Entity:      h["ce-subject"],
		TimeRaw:     timeRaw,
		Schema:      h["ce-dataschema"],
		Revision:    revision,
	}
	if hashPayload {
		id.SHA256 = fmt.Sprintf("%x", sha256.Sum256(m.Data))
	}
	return id, nil
}

func validSubject(subject string) bool {
	return subject != "" && utf8.ValidString(subject) && !strings.ContainsAny(subject, "*>") &&
		!strings.Contains(subject, "..") && subject[0] != '.' && subject[len(subject)-1] != '.' &&
		strings.IndexFunc(subject, unicode.IsSpace) == -1 && strings.IndexFunc(subject, unicode.IsControl) == -1
}

func validID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == s
}

func ExtractID(m Message) string {
	s := single(m.Header, "ce-id")
	if !printable(s) {
		return ""
	}
	id, err := decodeAttribute(s)
	if err != nil || !validID(id) || single(m.Header, "Nats-Msg-Id") != id {
		return ""
	}
	return id
}

func (m Message) Traceparent() string {
	s := single(m.Header, "traceparent")
	if !parseTraceparent(s).IsValid() {
		return ""
	}
	return s
}

func single(h map[string][]string, key string) string {
	var value string
	for name, values := range h {
		if strings.EqualFold(name, key) {
			if len(values) != 1 || values[0] == "" || value != "" {
				return ""
			}
			value = values[0]
		}
	}
	return value
}
