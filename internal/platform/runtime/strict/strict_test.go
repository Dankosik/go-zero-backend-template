package strict_test

import (
	"strings"
	"testing"

	"example.com/backend/internal/platform/runtime/strict"
)

func TestParseAndValidUUID(t *testing.T) {
	t.Parallel()
	const valid = "8e03978e-40d5-43e8-bc93-6894a57f9324"
	id, ok := strict.ParseUUID(valid)
	if !ok || id.String() != valid || !strict.ValidUUID(valid) {
		t.Fatalf("ParseUUID(%q) = (%v, %v), want canonical match", valid, id, ok)
	}
	for _, bad := range []string{
		"",
		"00000000-0000-0000-0000-000000000000",
		strings.ToUpper(valid),
		strings.ReplaceAll(valid, "-", ""),
		"{" + valid + "}",
		"urn:uuid:" + valid,
		" " + valid,
		valid + " ",
		"not-a-uuid",
	} {
		if _, ok := strict.ParseUUID(bad); ok || strict.ValidUUID(bad) {
			t.Errorf("accepted invalid UUID %q", bad)
		}
	}
}

func TestCleanHelpers(t *testing.T) {
	t.Parallel()
	if !strict.CleanText("hello world") || !strict.CleanText("") {
		t.Fatal("CleanText rejected valid text")
	}
	for _, bad := range []string{"bad\x00text", "bad\ntext", "bad\rtext", "bad\ttext", string([]byte{0xff})} {
		if strict.CleanText(bad) || strict.CleanBounded(bad, 64) || strict.CleanOptional(bad, 64) || strict.CleanOptionalTrimmed(bad, 64) {
			t.Errorf("accepted control or invalid UTF-8 string %q", bad)
		}
	}
	if !strict.CleanBounded("ok", 2) || strict.CleanBounded("too", 2) || strict.CleanBounded("", 2) || strict.CleanBounded(" ok", 4) || strict.CleanBounded("ok ", 4) {
		t.Fatal("CleanBounded boundary checks failed")
	}
	if !strict.CleanOptional("", 4) || !strict.CleanOptional(" ok ", 4) || strict.CleanOptional("12345", 4) {
		t.Fatal("CleanOptional boundary checks failed")
	}
	if !strict.CleanOptionalTrimmed("", 4) || !strict.CleanOptionalTrimmed("ok", 4) || strict.CleanOptionalTrimmed(" ok", 4) || strict.CleanOptionalTrimmed("12345", 4) {
		t.Fatal("CleanOptionalTrimmed boundary checks failed")
	}
}

func TestValidBareEmail(t *testing.T) {
	t.Parallel()
	if !strict.ValidBareEmail("alice@example.test") {
		t.Fatal("ValidBareEmail rejected valid address")
	}
	for _, bad := range []string{
		"",
		" alice@example.test",
		"alice@example.test ",
		"Alice <alice@example.test>",
		"<alice@example.test>",
		"\"a\tb\"@example.test",
		"\"a\nb\"@example.test",
		"not-an-email",
	} {
		if strict.ValidBareEmail(bad) {
			t.Errorf("ValidBareEmail accepted %q", bad)
		}
	}
}

func TestEqualFoldASCII(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{"", "", true},
		{"MaxWorkers", "maxworkers", true},
		{"MAXWORKERS", "maxworkers", true},
		{"a-z_09", "A-Z_09", true},
		{"\u017f", "\u017f", true},
		{"\u017f", "s", false},
		{"\u017f", "S", false},
		{"MaxByte\u017f", "MaxBytes", false},
		{"\u212a", "k", false},
		{"\u212a", "K", false},
		{"MaxWor\u212aers", "MaxWorkers", false},
		{"@", "`", false},
		{"[", "{", false},
		{"abc", "abcd", false},
	} {
		if got := strict.EqualFoldASCII(tc.a, tc.b); got != tc.want {
			t.Errorf("EqualFoldASCII(%q, %q) = %t, want %t", tc.a, tc.b, got, tc.want)
		}
		if got := strict.EqualFoldASCII(tc.b, tc.a); got != tc.want {
			t.Errorf("EqualFoldASCII(%q, %q) = %t, want %t", tc.b, tc.a, got, tc.want)
		}
	}
}

func TestLowerASCII(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		in   string
		want string
		ok   bool
	}{
		{"", "", true},
		{"already_lower-09", "already_lower-09", true},
		{"MaxWorkers", "maxworkers", true},
		{"AZ@[`{", "az@[`{", true},
		{"\u017f", "", false},
		{"\u212a", "", false},
		{"MaxWor\u212aers", "", false},
		{"demo\u00e9", "", false},
		{string([]byte{0x80}), "", false},
	} {
		got, ok := strict.LowerASCII(tc.in)
		if ok != tc.ok || got != tc.want {
			t.Errorf("LowerASCII(%q) = (%q, %t), want (%q, %t)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestLowerASCIIZeroAllocOnLowercase(t *testing.T) {
	const input = "already_lowercase_ascii_key"
	allocs := testing.AllocsPerRun(50, func() {
		got, ok := strict.LowerASCII(input)
		if !ok || got != input {
			t.Fatalf("LowerASCII(%q) = (%q, %t)", input, got, ok)
		}
	})
	if allocs != 0 {
		t.Fatalf("LowerASCII(%q) allocated %.1f times, want 0", input, allocs)
	}
}
