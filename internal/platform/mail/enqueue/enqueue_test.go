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
	bad := []Spec{
		func() Spec { s := valid; s.DeliveryKey = ""; return s }(),
		func() Spec { s := valid; s.DeliveryKey = strings.Repeat("a", 257); return s }(),
		func() Spec { s := valid; s.DeliveryKey = "bad\nkey"; return s }(),
		func() Spec { s := valid; s.SourceKind = ""; return s }(),
		func() Spec { s := valid; s.SourceID = "00000000-0000-0000-0000-000000000000"; return s }(),
		func() Spec { s := valid; s.SourceID = strings.ToUpper(valid.SourceID); return s }(),
		func() Spec { s := valid; s.TemplateName = "Bad Name"; return s }(),
		func() Spec { s := valid; s.TemplateVersion = 0; return s }(),
		func() Spec { s := valid; s.SendBy = time.Time{}; return s }(),
	}
	for i, s := range bad {
		if err := s.Validate(); !errors.Is(err, ErrInvalid) {
			t.Errorf("case %d: got %v, want ErrInvalid", i, err)
		}
	}
	if _, _, err := RecordTx(t.Context(), nil, nil, valid); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil handles returned %v, want ErrInvalid", err)
	}
}
