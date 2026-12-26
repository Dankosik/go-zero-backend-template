package bearerapi

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestChecksRequireSchemaAndCurrentAccess(t *testing.T) {
	var calls []string
	revoke := errors.New("access revoked")
	checks := Checks{
		Schema: func(context.Context) error { calls = append(calls, "schema"); return nil },
		Access: func(context.Context) error { calls = append(calls, "access"); return nil },
	}
	for _, invalid := range []Checks{{Schema: checks.Schema}, {Access: checks.Access}} {
		if invalid.startup(t.Context()) == nil || invalid.ready(t.Context()) {
			t.Fatal("missing check did not stop admission")
		}
	}
	if err := checks.startup(t.Context()); err != nil || !checks.ready(t.Context()) || !slices.Equal(calls, []string{"schema", "access", "access"}) {
		t.Fatalf("startup and readiness calls %v, error %v", calls, err)
	}
	checks.Access = func(context.Context) error { return revoke }
	if !errors.Is(checks.startup(t.Context()), revoke) || checks.ready(t.Context()) {
		t.Fatal("revocation not observed")
	}
}
