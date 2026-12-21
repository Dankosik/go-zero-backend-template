package outbox_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"example.com/backend/internal/platform/event"
	"example.com/backend/internal/platform/outbox/record"
)

func TestPublicationMessage(t *testing.T) {
	binding := event.Binding{
		Subject: "records.created.v1",
		Source:  "urn:example:records",
		Type:    "example.records.created.v1",
		Schema:  "urn:example:records:created:v1",
	}
	const id = "019ff8c0-7248-795e-8260-53bec31e66a1"
	const parent = "00-f0c9980aca0b4915bf7dccba125d65b2-ab426f9f223a4044-01"
	body := []byte{8, 1}
	message, err := binding.Encode(id, id, 1, time.Date(2026, 12, 21, 1, 2, 3, 123456000, time.UTC), bytes.Clone(body))
	if err != nil {
		t.Fatal(err)
	}
	message.Header["traceparent"] = []string{parent}
	identity, err := binding.Parse(message)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := outbox.New("RECORDS", message)
	if err != nil {
		t.Fatal(err)
	}
	message.Header["ce-subject"][0] = "changed"
	message.Header["traceparent"][0] = ""
	message.Data[0] = 0

	for _, decode := range []func() (event.Message, error){
		pub.Message,
		func() (event.Message, error) {
			got, gotID, err := pub.BoundMessage(binding)
			if err == nil && gotID != identity {
				t.Fatalf("identity %+v, want %+v", gotID, identity)
			}
			return got, err
		},
	} {
		got, err := decode()
		if err != nil || !bytes.Equal(got.Data, body) || got.Traceparent() != parent || got.Header["ce-subject"][0] != id {
			t.Fatalf("publication changed %+v, error %v", got, err)
		}
		got.Header["ce-subject"][0] = "changed again"
		got.Data[0] = 0
	}
	if pub.ImmutableAttributes["ce-subject"][0] != id {
		t.Fatal("returned message modified the publication")
	}

	wrong := binding
	wrong.Type = "example.records.amended.v1"
	if _, _, err := pub.BoundMessage(wrong); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("wrong binding returned %v", err)
	}
	pub.PayloadSHA256 = "stale"
	if _, _, err := pub.BoundMessage(binding); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("wrong payload hash returned %v", err)
	}
	if _, err := outbox.Enqueue(t.Context(), nil, nil, pub); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("invalid enqueue returned %v", err)
	}
}
