package drafted_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"reflect"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox"
	"example.com/backend/internal/platform/testkit/retained"
	"example.com/backend/tests/adoption/testdata/messaging/internal/drafted"
	v1 "example.com/backend/tests/adoption/testdata/messaging/internal/gen/events/orders/v1"

	"google.golang.org/protobuf/proto"
)

func snapshot() *v1.OrderDrafted {
	return &v1.OrderDrafted{
		DraftId:       "018f6be9-72e8-724f-810a-6181444396ef",
		ProductId:     "c3ea8174-bda8-4d58-a270-8c8fe353628a",
		Quantity:      new(int32(2)),
		AmountMinor:   new(int64(0)),
		Currency:      "USD",
		OfferRevision: new(int64(7)),
	}
}

func TestOrderDrafted(t *testing.T) {
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	at := time.Date(2026, 12, 20, 12, 30, 45, 123456987, time.UTC)
	message, err := drafted.Encode(id, at, snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := drafted.Decode(message); err != nil || !proto.Equal(got, snapshot()) {
		t.Fatalf("explicit zero amount %v, error %v", got, err)
	}
	pub, err := outbox.New(drafted.Destination, message)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := drafted.DecodePublication(pub); err != nil || !proto.Equal(got, snapshot()) {
		t.Fatalf("publication yielded %v, error %v", got, err)
	}
	for name, mutate := range map[string]func(*v1.OrderDrafted){
		"missing draft":        func(p *v1.OrderDrafted) { p.DraftId = "" },
		"nil product":          func(p *v1.OrderDrafted) { p.ProductId = "00000000-0000-0000-0000-000000000000" },
		"product spelling":     func(p *v1.OrderDrafted) { p.ProductId = "C3EA8174-BDA8-4D58-A270-8C8FE353628A" },
		"missing quantity":     func(p *v1.OrderDrafted) { p.Quantity = nil },
		"zero quantity":        func(p *v1.OrderDrafted) { *p.Quantity = 0 },
		"negative amount":      func(p *v1.OrderDrafted) { *p.AmountMinor = -1 },
		"missing amount":       func(p *v1.OrderDrafted) { p.AmountMinor = nil },
		"unsupported currency": func(p *v1.OrderDrafted) { p.Currency = "EUR" },
		"missing revision":     func(p *v1.OrderDrafted) { p.OfferRevision = nil },
		"zero revision":        func(p *v1.OrderDrafted) { *p.OfferRevision = 0 },
	} {
		p := snapshot()
		mutate(p)
		if _, err := drafted.Encode(id, at, p); !errors.Is(err, event.ErrInvalid) {
			t.Errorf("producer accepted %s, error %v", name, err)
		}
		m := message
		m.Data, err = proto.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := drafted.Decode(m); !errors.Is(err, event.ErrInvalid) {
			t.Errorf("reader accepted %s, error %v", name, err)
		}
	}
	for name, mutate := range map[string]func(*event.Message){
		"entity":           func(m *event.Message) { m.Header["ce-subject"] = []string{snapshot().ProductId} },
		"revision":         func(m *event.Message) { m.Header["ce-entityrevision"] = []string{"2"} },
		"missing revision": func(m *event.Message) { delete(m.Header, "ce-entityrevision") },
		"cause":            func(m *event.Message) { m.Header["ce-causationid"] = []string{snapshot().DraftId} },
		"routing":          func(m *event.Message) { m.Subject = "orders.amended.v1" },
		"malformed":        func(m *event.Message) { m.Data = append(bytes.Clone(m.Data), 0x80) },
	} {
		m := message
		m.Header = maps.Clone(m.Header)
		mutate(&m)
		if _, _, err := drafted.Decode(m); !errors.Is(err, event.ErrInvalid) {
			t.Errorf("reader accepted %s, error %v", name, err)
		}
		pub, err := outbox.New(drafted.Destination, m)
		if err != nil {
			t.Fatalf("publication fixture %s returned %v", name, err)
		}
		if _, err := drafted.DecodePublication(pub); err == nil {
			t.Errorf("publication reader accepted %s", name)
		}
	}
}

func TestRetainedOrders(t *testing.T) {
	retained.Cases{
		"drafted.json":             checkDrafted,
		"drafted_unsupported.json": checkUnsupportedType,
	}.Check(t, os.DirFS("../../../../../compatibility/events"), "drafted")
}

func checkUnsupportedType(t *testing.T, data []byte) {
	var messages map[string]event.Message
	if err := json.Unmarshal(data, &messages); err != nil {
		t.Fatal(err)
	}
	if _, got, err := drafted.Decode(messages["current"]); len(messages) != 1 || !errors.Is(err, event.ErrUnsupported) || got != nil {
		t.Fatalf("unsupported type returned %v, error %v", got, err)
	}
}

func checkDrafted(t *testing.T, data []byte) {
	var messages map[string]event.Message
	if err := json.Unmarshal(data, &messages); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 20, 12, 30, 45, 123456987, time.UTC)
	current, err := drafted.Encode("019ff8c0-7248-795e-8260-53bec31e66a1", at, snapshot())
	if err != nil || !reflect.DeepEqual(current, messages["current"]) || drafted.Destination != "ORDERS" {
		t.Fatalf("current publication %+v, error %v", current, err)
	}
	legacy := snapshot()
	legacy.DraftId = "018f6be9-72e8-724f-810a-6181444396ed"
	legacy.ProtoReflect().SetUnknown([]byte{0x38, 4})
	type outcome struct {
		payload *v1.OrderDrafted
		digest  string
		err     error
	}
	old := outcome{payload: legacy, digest: "6ff40f8808599bddec7ab381f370e54bbe5e4dd966294d5719792f4871573dc6"}
	outcomes := map[string]outcome{
		"current":   {payload: snapshot(), digest: "59469e6071f684a8409f723c3171e4245c1cf44f2708bf9645cb29cb218e253c"},
		"legacy":    old,
		"duplicate": old,
		"conflict":  old,
		"ambiguous": {err: event.ErrInvalid},
	}
	for name := range messages {
		if _, ok := outcomes[name]; !ok {
			t.Errorf("%s: missing reader expectation", name)
		}
	}
	for name, want := range outcomes {
		t.Run(name, func(t *testing.T) {
			m, ok := messages[name]
			if !ok {
				t.Fatal("missing retained event")
			}
			original := bytes.Clone(m.Data)
			id, got, err := drafted.Decode(m)
			if !errors.Is(err, want.err) || !bytes.Equal(m.Data, original) ||
				!proto.Equal(got, want.payload) || id.SHA256 != want.digest {
				t.Errorf("decoded %+v as %v, error %v", id, got, err)
			}
		})
	}
}
