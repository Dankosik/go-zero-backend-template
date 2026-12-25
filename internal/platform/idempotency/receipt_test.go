package idempotency

import (
	"encoding/json/jsontext"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestJSONTextParamEncodesRawJSONAndNull(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		in   jsontext.Value
		want string
	}{
		{"object", jsontext.Value(`{"quantity":1}`), `{"quantity":1}`},
		{"string", jsontext.Value(`"accepted"`), `"accepted"`},
		{"json_null", jsontext.Value(`null`), `null`},
		{"empty_non_nil", jsontext.Value{}, ``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := pgtype.NewMap()
			param := jsonTextParam(tc.in)
			if param == nil {
				t.Fatalf("jsonTextParam(%q) returned nil", string(tc.in))
			}
			encoded, err := m.Encode(0, pgtype.TextFormatCode, param, []byte{})
			if err != nil {
				t.Fatalf("Encode(%q) returned error: %v", string(tc.in), err)
			}
			if encoded == nil {
				t.Fatalf("Encode(%q) returned SQL NULL", string(tc.in))
			}
			if strings.HasPrefix(string(encoded), `\x`) {
				t.Fatalf("Encode(%q) produced hex bytea %q", string(tc.in), string(encoded))
			}
			if string(encoded) != tc.want {
				t.Fatalf("Encode(%q) = %q, want %q", string(tc.in), string(encoded), tc.want)
			}
		})
	}

	t.Run("nil_preserves_sql_null", func(t *testing.T) {
		t.Parallel()
		m := pgtype.NewMap()
		param := jsonTextParam(nil)
		if param != nil {
			t.Fatalf("jsonTextParam(nil) = %q, want nil", *param)
		}
		encoded, err := m.Encode(0, pgtype.TextFormatCode, param, []byte{})
		if err != nil {
			t.Fatalf("Encode(nil) returned error: %v", err)
		}
		if encoded != nil {
			t.Fatalf("Encode(nil) = %q, want SQL NULL (nil)", string(encoded))
		}
	})
}
