package mailenqueue

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestSpecValidation(t *testing.T) {
	valid := Spec{
		DeliveryKey:     "invitation:019ff8c0-7248-795e-8260-53bec31e66a1",
		SourceKind:      "invitation",
		SourceID:        "019ff8c0-7248-795e-8260-53bec31e66a1",
		TemplateName:    "invitation",
		TemplateVersion: 1,
		SendBy:          time.Now().UTC().Add(time.Hour),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid spec rejected: %v", err)
	}
	if (Args{}).Kind() != Kind {
		t.Fatalf("unexpected kind %q", (Args{}).Kind())
	}
	bad := []struct {
		name   string
		mutate func(*Spec)
	}{
		{name: "empty_delivery_key", mutate: func(s *Spec) { s.DeliveryKey = "" }},
		{name: "delivery_key_too_long", mutate: func(s *Spec) { s.DeliveryKey = strings.Repeat("a", 257) }},
		{name: "delivery_key_control_char", mutate: func(s *Spec) { s.DeliveryKey = "bad\nkey" }},
		{name: "empty_source_kind", mutate: func(s *Spec) { s.SourceKind = "" }},
		{name: "blank_source_kind", mutate: func(s *Spec) { s.SourceKind = " " }},
		{name: "padded_delivery_key", mutate: func(s *Spec) { s.DeliveryKey += " " }},
		{name: "nil_source_id", mutate: func(s *Spec) { s.SourceID = "00000000-0000-0000-0000-000000000000" }},
		{name: "uppercase_source_id", mutate: func(s *Spec) { s.SourceID = strings.ToUpper(valid.SourceID) }},
		{name: "invalid_template_name", mutate: func(s *Spec) { s.TemplateName = "Bad Name" }},
		{name: "zero_template_version", mutate: func(s *Spec) { s.TemplateVersion = 0 }},
		{name: "zero_send_by", mutate: func(s *Spec) { s.SendBy = time.Time{} }},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			s := valid
			tc.mutate(&s)
			if err := s.Validate(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("got %v, want ErrInvalid", err)
			}
		})
	}
	if created, err := RecordTx(t.Context(), nil, nil, valid); created || !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil handles returned (%t, %v), want (false, ErrInvalid)", created, err)
	}
}
