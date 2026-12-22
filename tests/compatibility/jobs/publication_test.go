package jobs_test

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"

	"example.com/backend/internal/platform/outbox/record"
	"example.com/backend/tests/fixtures/retained"
)

func TestRetainedPublication(t *testing.T) {
	retained.Cases{
		"publish_event_v1.json": checkPublicationV1,
	}.Check(t, os.DirFS("."), "publish_event_")
}

func checkPublicationV1(t *testing.T, raw []byte) {
	var pub outbox.PublishEventV1
	if err := json.Unmarshal(raw, &pub); err != nil {
		t.Fatal(err)
	}
	msg, err := pub.Message()
	if err != nil {
		t.Fatal(err)
	}
	const eventID = "019b9523-d718-7871-9e50-8abedb47bcb7"
	const body = "\x0a\x24019b9523-bb75-7370-be43-7d3fe8c3ae37\x12\x24019b9523-d560-7231-bfb1-c51e4fb513f5\x18\x02\x20\x64\x2a\x03USD\x30\x07"
	if pub.Kind() != "publish_event_v1" || pub.Destination != "ORDERS" || pub.EventID != eventID ||
		msg.Subject != "orders.drafted.v1" || string(msg.Data) != body || msg.Header["ce-id"][0] != eventID ||
		msg.Header["Nats-Msg-Id"][0] != eventID || msg.Header["ce-time"][0] != "2026-12-20T12:30:45.123456789Z" ||
		msg.Traceparent() != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatal("retained job no longer produces the original publication")
	}
	binding := pub.Binding()
	if hex.EncodeToString(binding[:]) != "5bcf346c2f5a5fe2d6eec696c5cc4f901c096fae0027543ce6f7de9b1fd8e34b" {
		t.Fatal("stored decision no longer matches")
	}
	same, err := outbox.New("ORDERS", msg)
	if err != nil || !reflect.DeepEqual(same, pub) {
		t.Fatal("writer changed the persisted attributes")
	}
	changed, err := outbox.New("ORDERS_NEXT", msg)
	if err != nil || changed.Binding() == binding || pub.Destination != "ORDERS" {
		t.Fatal("destination change was not isolated to new work")
	}
	delete(msg.Header, "traceparent")
	withoutTrace, err := outbox.New("ORDERS", msg)
	if err != nil || withoutTrace.Binding() != binding {
		t.Fatal("tracing changed the publication identity")
	}
	msg.Header["ce-time"][0] = "2026-12-20T12:30:45.123456Z"
	changedTime, err := outbox.New("ORDERS", msg)
	if err != nil || changedTime.Binding() == binding || same.Binding() != binding || pub.Binding() != binding {
		t.Fatal("timestamp change was lost or altered the saved obligation")
	}
	for name, mutate := range map[string]func(*outbox.PublishEventV1){
		"version":        func(p *outbox.PublishEventV1) { p.EnvelopeVersion++ },
		"destination":    func(p *outbox.PublishEventV1) { p.Destination = ">*" },
		"identity":       func(p *outbox.PublishEventV1) { p.EventID = "" },
		"digest":         func(p *outbox.PublishEventV1) { p.PayloadSHA256 = "" },
		"payload":        func(p *outbox.PublishEventV1) { p.PayloadBase64 = "YQ==" },
		"malformed":      func(p *outbox.PublishEventV1) { p.PayloadBase64 += "\n" },
		"duplicate":      func(p *outbox.PublishEventV1) { p.ImmutableAttributes["Ce-Id"] = []string{eventID} },
		"routing header": func(p *outbox.PublishEventV1) { p.ImmutableAttributes["Nats-Expected-Stream"] = []string{"OTHER"} },
		"trace":          func(p *outbox.PublishEventV1) { p.ApprovedTraceparent = "bogus" },
	} {
		t.Run(name, func(t *testing.T) {
			var bad outbox.PublishEventV1
			if err := json.Unmarshal(raw, &bad); err != nil {
				t.Fatal(err)
			}
			mutate(&bad)
			if _, err := bad.Message(); !errors.Is(err, outbox.ErrInvalid) {
				t.Fatalf("invalid job returned %v", err)
			}
		})
	}
}
