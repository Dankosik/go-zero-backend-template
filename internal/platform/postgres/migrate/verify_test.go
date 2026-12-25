package migrate

import (
	"slices"
	"testing"
)

func TestVerifyQueriesPreservesOrder(t *testing.T) {
	opts := Options{
		Base: Input{VerifySQL: " SELECT true /* base */ "},
		Extra: []Input{
			{VerifySQL: "SELECT true /* first extension */"},
			{VerifySQL: " "},
			{VerifySQL: "SELECT true /* second extension */"},
		},
		SchemaVerifySQL: []string{
			"SELECT true /* first schema check */",
			"SELECT true /* second schema check */",
		},
	}
	want := []string{
		"SELECT true /* base */",
		"SELECT true /* first extension */",
		"SELECT true /* second extension */",
		"SELECT true /* first schema check */",
		"SELECT true /* second schema check */",
	}
	if got := opts.verifyQueries(); !slices.Equal(got, want) {
		t.Fatalf("verifyQueries() = %q, want %q", got, want)
	}
}
