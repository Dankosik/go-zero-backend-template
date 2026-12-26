package event_test

import (
	"bytes"
	"errors"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"example.com/backend/internal/platform/event"
)

func TestProtobufBinding(t *testing.T) {
	b := event.Binding{Subject: "meters.reading.v1", Source: "urn:meters", Type: "reading.v1", Schema: "urn:reading:v1"}
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 21, 1, 2, 3, 0, time.UTC)
	msg, err := b.EncodeProto(id, "meter", 2, at, &wrapperspb.StringValue{Value: "ok"})
	if err != nil || string(msg.Data) != "\x0a\x02ok" {
		t.Fatalf("encoded %x, error %v", msg.Data, err)
	}
	for _, invalid := range []*wrapperspb.StringValue{nil, {Value: "\xff"}} {
		if _, err := b.EncodeProto(id, "meter", 2, at, invalid); !errors.Is(err, event.ErrInvalid) {
			t.Errorf("invalid payload returned %v", err)
		}
	}
	got, value, err := b.DecodeProto[wrapperspb.StringValue](msg)
	if err != nil || got.ID != id || got.Entity != "meter" || got.Revision != 2 || value.GetValue() != "ok" {
		t.Fatalf("decoded %+v, %v, error %v", got, value, err)
	}
	msg.Data = append(msg.Data, 0x80)
	if got, value, err := b.DecodeProto[wrapperspb.StringValue](msg); !errors.Is(err, event.ErrInvalid) || got != (event.Identity{}) || value != nil {
		t.Fatalf("partial decode returned %+v, %v, error %v", got, value, err)
	}
	msg.Header["ce-dataschema"] = []string{"urn:reading:v2"}
	if _, _, err := b.DecodeProto[wrapperspb.StringValue](msg); !errors.Is(err, event.ErrUnsupported) {
		t.Fatalf("unsupported schema with unreadable payload returned %v", err)
	}
}

func TestBinaryProfile(t *testing.T) {
	b := event.Binding{
		Subject: "accounts.created.v1",
		Source:  "urn:example:accounts",
		Type:    "example.accounts.created.v1",
		Schema:  "https://example.org/account%20created/v1",
	}
	const eventID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	const parentID = "019ff8c0-725f-7c88-9a0f-1e886dd9ea31"
	const entity = `"€" + %21 😀`
	at := time.Date(2026, 12, 21, 1, 2, 3, 123456999, time.FixedZone("local", 3600*2))
	message, err := b.Encode(eventID, entity, 2, at, []byte{8, 1})
	if err != nil {
		t.Fatal(err)
	}
	message.Header["ce-causationid"] = []string{parentID}
	id, err := b.Parse(message)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("encode_and_parse_round_trip", func(t *testing.T) {
		if message.Header["ce-subject"][0] != "%22%E2%82%AC%22%20+%20%2521%20%F0%9F%98%80" ||
			message.Header["ce-dataschema"][0] != "https://example.org/account%2520created/v1" {
			t.Fatalf("incorrect escaping %v", message.Header)
		}
		if id.Entity != entity || id.Revision != 2 || id.CausationID != parentID ||
			id.TimeRaw != "2026-12-20T23:02:03.123456Z" || event.ExtractID(message) != eventID {
			t.Fatalf("identity %+v", id)
		}
		withCT := message
		withCT.Header = maps.Clone(message.Header)
		withCT.Header["Content-Type"] = []string{"Application/Protobuf"}
		if got, err := b.Parse(withCT); err != nil || got != id {
			t.Fatalf("ASCII mixed-case Content-Type = (%+v, %v), want %+v", got, err, id)
		}
	})

	t.Run("case_folded_duplicates_include_extensions", func(t *testing.T) {
		m := message
		m.Header = maps.Clone(message.Header)
		m.Header["X-Delivery"] = []string{"a"}
		m.Header["X-Other"] = []string{"b"}
		if got, err := b.Parse(m); err != nil || got != id {
			t.Fatalf("extension headers changed identity: %+v, %v", got, err)
		}
		m.Header["x-delivery"] = []string{"c"}
		if _, err := b.Parse(m); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("duplicate extension = %v", err)
		}
	})

	t.Run("historical_quoted_and_escaped_headers", func(t *testing.T) {
		legacy := message
		legacy.Header = maps.Clone(message.Header)
		legacy.Header["Ce-Subject"] = []string{`"\"%e2%82%ac\" + %2521 %f0%9f%98%80"`}
		delete(legacy.Header, "ce-subject")
		legacy.Header["ce-source"] = []string{"%75rn:example:accounts"}
		legacy.Header["Traceparent"] = []string{"00-f0c9980aca0b4915bf7dccba125d65b2-ab426f9f223a4044-01"}
		if got, err := b.Parse(legacy); err != nil || got != id || legacy.Traceparent() != legacy.Header["Traceparent"][0] {
			t.Fatalf("historical headers %+v, error %v", got, err)
		}
		wantAt := at.UTC().Truncate(time.Microsecond)
		legacy.Header["ce-time"] = []string{`"2026-12-20T23:02:03.123456Z"`}
		if got, err := b.Parse(legacy); err != nil || got == id || got.TimeRaw != legacy.Header["ce-time"][0] {
			t.Fatalf("raw occurrence lost %+v, error %v", got, err)
		} else if parsedAt, err := got.OccurredAt(); err != nil || !parsedAt.Equal(wantAt) {
			t.Fatalf("quoted OccurredAt = (%v, %v), want %v", parsedAt, err, wantAt)
		}
		delete(legacy.Header, "ce-time")
		legacy.Header["Ce-Time"] = []string{"%32026-12-20T23:02:03.123456Z"}
		if got, err := b.Parse(legacy); err != nil || got.TimeRaw != legacy.Header["Ce-Time"][0] {
			t.Fatalf("escaped raw occurrence lost %+v, error %v", got, err)
		} else if parsedAt, err := got.OccurredAt(); err != nil || !parsedAt.Equal(wantAt) {
			t.Fatalf("escaped OccurredAt = (%v, %v), want %v", parsedAt, err, wantAt)
		}
		legacy.Header["Ce-Time"] = []string{"2026-12-20T23:02:03.123456789Z"}
		wantNano := time.Date(2026, 12, 20, 23, 2, 3, 123456789, time.UTC)
		if got, err := b.Parse(legacy); err != nil || got.TimeRaw != "2026-12-20T23:02:03.123456789Z" {
			t.Fatalf("nanosecond occurrence lost %+v, error %v", got, err)
		} else if parsedAt, err := got.OccurredAt(); err != nil || !parsedAt.Equal(wantNano) {
			t.Fatalf("nanosecond OccurredAt = (%v, %v), want %v", parsedAt, err, wantNano)
		}
		if _, err := (event.Identity{TimeRaw: `"not-a-time"`}).OccurredAt(); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("invalid OccurredAt returned %v, want ErrInvalid", err)
		}
		legacy.Header["ce-time"] = []string{id.TimeRaw}
		if _, err := b.Parse(legacy); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("duplicate time accepted, error %v", err)
		}
	})

	t.Run("invalid_encoded_subjects", func(t *testing.T) {
		for _, invalid := range []string{
			"", "literal space", "€", `in"valid`, `"unclosed`, `"in"valid"`, `"trailing\"`,
			"%", "%f", "%XX", "%C0%A0", "%ED%A0%80", "%00", "%7f", "%C2%91", "value\r\nInjected: value",
		} {
			m := message
			m.Header = maps.Clone(message.Header)
			m.Header["ce-subject"] = []string{invalid}
			if _, err := b.Parse(m); !errors.Is(err, event.ErrInvalid) {
				t.Errorf("subject %q returned %v", invalid, err)
			}
		}
	})

	t.Run("invalid_event_ids", func(t *testing.T) {
		for _, invalid := range []string{
			strings.ToUpper(eventID), "019ff8c0-7248-495e-8260-53bec31e66a1",
			"019ff8c0-7248-795e-6260-53bec31e66a1", "019ff8c0-7248-795e-c260-53bec31e66a1",
			"urn:uuid:" + eventID, strings.ReplaceAll(eventID, "-", ""),
		} {
			if _, err := b.Encode(invalid, entity, 1, at, message.Data); !errors.Is(err, event.ErrInvalid) {
				t.Errorf("id %q returned %v", invalid, err)
			}
		}
	})

	t.Run("missing_required_vs_optional_headers", func(t *testing.T) {
		for key := range message.Header {
			m := message
			m.Header = maps.Clone(message.Header)
			delete(m.Header, key)
			optional := key == "ce-entityrevision" || key == "ce-causationid"
			if _, err := b.Parse(m); (err == nil) != optional {
				t.Errorf("missing %s returned %v", key, err)
			}
		}
	})

	t.Run("header_validation_and_contract_errors", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			values []string
			want   error
		}{
			{"Ce-Id", []string{eventID}, event.ErrInvalid},
			{"nats-msg-id", []string{eventID}, event.ErrInvalid},
			{"Nats-Msg-Id", []string{parentID}, event.ErrInvalid},
			{"ce-source", []string{b.Source, b.Source}, event.ErrInvalid},
			{"ce-source", []string{"urn:example:someoneelse"}, event.ErrInvalid},
			{"ce-type", []string{"example.accounts.created.v2"}, event.ErrUnsupported},
			{"ce-specversion", []string{"2.0"}, event.ErrUnsupported},
			{"ce-unknown", []string{"true"}, event.ErrUnsupported},
			{"ce-datacontenttype", []string{"application/json"}, event.ErrUnsupported},
			{"ce-dataschema", []string{"urn:other"}, event.ErrUnsupported},
			{"Content-Type", []string{"Application/CloudEvents+JSON"}, event.ErrUnsupported},
			{"ce-entityrevision", []string{"0"}, event.ErrInvalid},
			{"ce-entityrevision", []string{"01"}, event.ErrInvalid},
			{"ce-entityrevision", []string{"9223372036854775808"}, event.ErrInvalid},
			{"ce-causationid", []string{eventID}, event.ErrInvalid},
			{"ce-time", []string{"2026-12-20T23:02:03,123456Z"}, event.ErrInvalid},
			{"ce-time", []string{"2026-12-20T23:02:03.123456+00:00"}, event.ErrInvalid},
			{"traceparent", []string{"00-00000000000000000000000000000000-ab426f9f223a4044-01"}, event.ErrInvalid},
			{"traceparent", []string{"01-f0c9980aca0b4915bf7dccba125d65b2-ab426f9f223a4044-01"}, event.ErrInvalid},
			{"traceparent", []string{"00-f0c9980aca0b4915bf7dccba125d65b2-ab426f9f223a4044-01-"}, event.ErrInvalid},
		} {
			m := message
			m.Header = maps.Clone(message.Header)
			m.Header[tc.name] = tc.values
			if _, err := b.Parse(m); !errors.Is(err, tc.want) {
				t.Errorf("%s %q returned %v, want %v", tc.name, tc.values, err, tc.want)
			}
			if tc.name == "traceparent" && m.Traceparent() != "" {
				t.Errorf("propagated invalid trace context %q", tc.values)
			}
		}
		for _, key := range []string{"ce-entityrevision", "ce-causationid"} {
			m := message
			m.Header = maps.Clone(message.Header)
			m.Header[key] = []string{""}
			if _, err := b.Parse(m); !errors.Is(err, event.ErrInvalid) {
				t.Errorf("empty %s returned %v", key, err)
			}
			m.Header["ce-specversion"] = []string{"2.0"}
			if _, err := b.Parse(m); !errors.Is(err, event.ErrUnsupported) {
				t.Errorf("unsupported version with empty %s returned %v", key, err)
			}
		}
	})

	t.Run("invalid_subjects", func(t *testing.T) {
		for _, subject := range []string{"", "a..b", ".*", "a.>", "a.b\n", "a. b", "other.events.v1"} {
			m := message
			m.Subject = subject
			if _, err := b.Parse(m); !errors.Is(err, event.ErrInvalid) {
				t.Errorf("subject %q returned %v", subject, err)
			}
		}
	})
}

func TestEncodeContract(t *testing.T) {
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	b := event.Binding{Subject: "accounts.created.v1", Source: "/accounts", Type: "created", Schema: "urn:created"}
	at := time.Date(2026, 12, 21, 1, 2, 3, 123456999, time.UTC)
	for _, invalid := range []string{"", "\xff", "name\n", "\u0091"} {
		for _, field := range []string{"source", "schema", "type", "entity"} {
			changed, entity := b, "account"
			switch field {
			case "source":
				changed.Source = invalid
			case "schema":
				changed.Schema = invalid
			case "type":
				changed.Type = invalid
			case "entity":
				entity = invalid
			}
			if _, err := changed.Encode(id, entity, 0, at, nil); !errors.Is(err, event.ErrInvalid) {
				t.Errorf("accepted %s %q: %v", field, invalid, err)
			}
		}
	}
	for _, invalid := range []time.Time{{}, time.Time{}.Add(time.Nanosecond), at.AddDate(10000, 0, 0), at.AddDate(-3000, 0, 0)} {
		if _, err := b.Encode(id, "account", 1, invalid, nil); !errors.Is(err, event.ErrInvalid) {
			t.Errorf("accepted timestamp %v: %v", invalid, err)
		}
	}
	if _, err := b.Encode(id, "account", -1, at, nil); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("negative revision accepted")
	}
	m, err := b.Encode(id, "account", 0, at, []byte("abc"))
	if err != nil {
		t.Fatal(err)
	}
	identity, err := b.Parse(m)
	if err != nil || identity.TimeRaw != "2026-12-21T01:02:03.123456Z" || identity.Revision != 0 ||
		identity.SHA256 != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatalf("wrong encoding: %+v, %v", identity, err)
	}
	b.Schema = "/relative"
	if _, err := b.Encode(id, "account", 0, at, nil); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("relative schema accepted")
	}
	b.Schema, b.Source = "urn:created", "/invalid%zz"
	if _, err := b.Encode(id, "account", 0, at, nil); !errors.Is(err, event.ErrInvalid) {
		t.Fatal("invalid source accepted")
	}
}

func TestExtractIDRejectsNonASCIIHeaderFold(t *testing.T) {
	const eventID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	valid := event.Message{
		Header: map[string][]string{
			"ce-id":       {eventID},
			"Nats-Msg-Id": {eventID},
		},
	}
	if got := event.ExtractID(valid); got != eventID {
		t.Fatalf("ExtractID(valid) = %q, want %q", got, eventID)
	}
	folded := event.Message{
		Header: map[string][]string{
			"ce-id":            {eventID},
			"Nat\u017f-Msg-Id": {eventID},
		},
	}
	if got := event.ExtractID(folded); got != "" {
		t.Fatalf("ExtractID(Nat\\u017f-Msg-Id) = %q, want empty", got)
	}
}

func TestParseDeterministicInvalidPrecedenceOverUnsupported(t *testing.T) {
	b := event.Binding{
		Subject: "accounts.created.v1",
		Source:  "urn:example:accounts",
		Type:    "example.accounts.created.v1",
		Schema:  "https://example.org/account/v1",
	}
	const eventID = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 21, 1, 2, 3, 0, time.UTC)
	base, err := b.Encode(eventID, "acct-1", 1, at, []byte{1})
	if err != nil {
		t.Fatal(err)
	}

	structured := event.Message{
		Subject: b.Subject,
		Header: map[string][]string{
			"Content-Type": {"application/cloudevents+json"},
		},
	}
	if _, err := b.Parse(structured); !errors.Is(err, event.ErrUnsupported) {
		t.Fatalf("valid structured content-type without binary headers = %v, want ErrUnsupported", err)
	}

	for range 64 {
		m := base
		m.Header = maps.Clone(base.Header)
		m.Header["ce-unknown"] = []string{"1"}
		m.Header["Content-Type"] = []string{"application/cloudevents+json"}
		m.Header["bad name"] = []string{"x"}
		if _, err := b.Parse(m); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("invalid + unsupported headers = %v, want ErrInvalid", err)
		}
	}
}

func TestHeaderEvidence(t *testing.T) {
	header := map[string][]string{
		"Ce-id":   {"first", "second", "first"},
		"ce-ID":   {"other"},
		"bad\xff": {"\x00\x80", "", "\r\n"},
		"empty":   {},
		"nil":     nil,
	}
	raw, err := event.MarshalHeader(header)
	if err != nil {
		t.Fatal(err)
	}
	const wantWire = `{"Q2UtaWQ=":["Zmlyc3Q=","c2Vjb25k","Zmlyc3Q="],"Y2UtSUQ=":["b3RoZXI="],"YmFk/w==":["AIA=","","DQo="],"ZW1wdHk=":[],"bmls":null}`
	if string(raw) != wantWire {
		t.Fatalf("wire evidence = %s, want %s", raw, wantWire)
	}
	restored, err := event.UnmarshalHeader(raw)
	if err != nil || !reflect.DeepEqual(restored, header) {
		t.Fatalf("restored %#v, error %v", restored, err)
	}
	again, err := event.MarshalHeader(restored)
	if err != nil || !bytes.Equal(again, raw) {
		t.Fatalf("unstable evidence %q vs %q, error %v", raw, again, err)
	}
	nullWire, err := event.MarshalHeader(nil)
	if err != nil || string(nullWire) != "null" {
		t.Fatalf("nil header = (%q, %v), want null", nullWire, err)
	}
	if restoredNil, err := event.UnmarshalHeader(nullWire); err != nil || restoredNil != nil {
		t.Fatalf("unmarshal null = (%#v, %v), want nil", restoredNil, err)
	}
	emptyWire, err := event.MarshalHeader(map[string][]string{})
	if err != nil || string(emptyWire) != "{}" {
		t.Fatalf("empty header = (%q, %v), want {}", emptyWire, err)
	}
	if restoredEmpty, err := event.UnmarshalHeader(emptyWire); err != nil || restoredEmpty == nil || len(restoredEmpty) != 0 {
		t.Fatalf("unmarshal {} = (%#v, %v), want empty non-nil map", restoredEmpty, err)
	}
	for _, invalid := range []string{
		`{"!":[]}`,
		`{"YQ==":[null]}`,
		`{"YQ==":["!"]}`,
		`{"YQ==":["YQ=="],"YQ==":["Yg=="]}`,
		`false`,
	} {
		if _, err := event.UnmarshalHeader([]byte(invalid)); !errors.Is(err, event.ErrInvalid) {
			t.Fatalf("corrupted headers %q returned %v, want ErrInvalid", invalid, err)
		}
	}
}
