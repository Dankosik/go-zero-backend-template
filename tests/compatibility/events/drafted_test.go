package events_test

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/testkit/retained"
)

func TestRetainedIdentities(t *testing.T) {
	retained.Cases{
		"drafted.json":             checkDrafted,
		"drafted_unsupported.json": checkUnsupportedType,
	}.Check(t, os.DirFS("."), "drafted")
}

func checkUnsupportedType(t *testing.T, raw []byte) {
	var messages map[string]event.Message
	if err := json.Unmarshal(raw, &messages); err != nil {
		t.Fatal(err)
	}
	id, err := event.Parse(messages["current"])
	if len(messages) != 1 || err != nil || id.Type != "example.orders.drafted.v2" {
		t.Fatalf("expected a well-formed envelope with the unsupported type, got %+v, error %v", id, err)
	}
	binding := event.Binding{
		Subject: "orders.drafted.v1", Source: "urn:example:orders",
		Type: "example.orders.drafted.v1", Schema: "urn:example:orders:drafted:v1",
	}
	if _, err := binding.Parse(messages["current"]); !errors.Is(err, event.ErrUnsupported) {
		t.Fatalf("unsupported type returned %v", err)
	}
}

func checkDrafted(t *testing.T, raw []byte) {
	var messages map[string]event.Message
	if err := json.Unmarshal(raw, &messages); err != nil {
		t.Fatal(err)
	}
	current := event.Identity{
		Subject:  "orders.drafted.v1",
		ID:       "019ff8c0-7248-795e-8260-53bec31e66a1",
		Source:   "urn:example:orders",
		Type:     "example.orders.drafted.v1",
		Entity:   "018f6be9-72e8-724f-810a-6181444396ef",
		TimeRaw:  "2026-12-20T12:30:45.123456Z",
		Schema:   "urn:example:orders:drafted:v1",
		Revision: 1,
		SHA256:   "59469e6071f684a8409f723c3171e4245c1cf44f2708bf9645cb29cb218e253c",
	}
	legacy := current
	legacy.ID = "019ff8c0-725f-7c88-9a0f-1e886dd9ea31"
	legacy.Entity = "018f6be9-72e8-724f-810a-6181444396ed"
	legacy.TimeRaw = "2026-12-19T13:14:15.876543000Z"
	legacy.SHA256 = "6ff40f8808599bddec7ab381f370e54bbe5e4dd966294d5719792f4871573dc6"
	conflict := legacy
	conflict.TimeRaw = "2026-12-19T13:14:15.876543Z"
	valid := map[string]event.Identity{
		"current": current, "legacy": legacy, "duplicate": legacy, "conflict": conflict,
	}
	for name := range messages {
		if _, ok := valid[name]; !ok && name != "ambiguous" {
			t.Errorf("%s: missing reader expectation", name)
		}
	}
	for name, want := range valid {
		t.Run(name, func(t *testing.T) {
			m := messages[name]
			got, err := event.Parse(m)
			if err != nil || got != want || event.ExtractID(m) != want.ID {
				t.Errorf("identity %+v, error %v", got, err)
			}
		})
	}
	parseTime := func(s string) time.Time {
		at, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatal(err)
		}
		return at
	}
	if !parseTime(legacy.TimeRaw).Equal(parseTime(conflict.TimeRaw)) {
		t.Fatal("timestamp conflict must describe the same instant")
	}
	original, next := messages["legacy"], messages["duplicate"]
	const received = "Fixture-Received-At"
	if len(next.Header[received]) != 1 || len(original.Header[received]) != 1 ||
		original.Traceparent() == next.Traceparent() ||
		parseTime(next.Header[received][0]).Sub(parseTime(original.Header[received][0])) < 24*time.Hour {
		t.Fatal("duplicate must be a later attempt with different trace context")
	}
	ambiguous, ok := messages["ambiguous"]
	if !ok || len(ambiguous.Header["ce-type"]) != 2 || len(ambiguous.Header["Ce-Id"]) != 1 || len(ambiguous.Header["ce-id"]) != 1 {
		t.Fatal("missing malformed multivalue fixture")
	}
	if _, err := event.Parse(ambiguous); !errors.Is(err, event.ErrInvalid) || event.ExtractID(ambiguous) != "" {
		t.Fatalf("ambiguous identity accepted, error %v", err)
	}
	evidence, err := event.MarshalHeader(ambiguous.Header)
	if err != nil {
		t.Fatal(err)
	}
	header, err := event.UnmarshalHeader(evidence)
	if err != nil || !reflect.DeepEqual(header, ambiguous.Header) {
		t.Fatalf("lost malformed evidence %v, error %v", header, err)
	}
}
