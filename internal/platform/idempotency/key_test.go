package idempotency

import (
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestKey(t *testing.T) {
	const id = "8e03978e-40d5-43e8-bc93-6894a57f9324"
	const key = `"` + id + `"`
	for _, values := range [][]string{
		nil,
		{""},
		{id},
		{`"` + id},
		{id + `"`},
		{key, key},
		{key + ", " + key},
		{key + ";param"},
		{`"00000000-0000-0000-0000-000000000000"`},
		{`"8e03978e-40d5-43e8-bc93-6894a57f932x"`},
		{strings.ReplaceAll(key, "-", "")},
	} {
		if _, err := Key(http.Header{"Idempotency-Key": values}); !errors.Is(err, ErrKey) {
			t.Errorf("expected malformed key error, got %v", err)
		}
	}
	for _, value := range []string{key, strings.ToUpper(key)} {
		got, err := Key(http.Header{"Idempotency-Key": {value}})
		if err != nil || got != id {
			t.Fatalf("UUID normalization failed: %v", err)
		}
	}
}

func TestScopeRef(t *testing.T) {
	base := Scope{
		TenantID:    "10000000-0000-4000-8000-000000000001",
		PrincipalID: "20000000-0000-4000-8000-000000000001",
		Operation:   "invitations.create",
		Key:         "30000000-0000-4000-8000-000000000001",
	}
	ref := base.Ref()
	if len(ref) != 16 || ref != base.Ref() {
		t.Fatalf("invalid deterministic ref %q", ref)
	}
	for _, b := range []byte(ref) {
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			t.Fatalf("non-hex character in ref %q", ref)
		}
	}
	for _, secret := range []string{base.TenantID, base.PrincipalID, base.Operation, base.Key, base.Key[:8]} {
		if strings.Contains(ref, secret) {
			t.Fatalf("ref %q leaked scope component %q", ref, secret)
		}
	}
	for _, other := range []Scope{
		{TenantID: "10000000-0000-4000-8000-000000000002", PrincipalID: base.PrincipalID, Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: "20000000-0000-4000-8000-000000000002", Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: "invitations.get", Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: base.Operation, Key: "30000000-0000-4000-8000-000000000002"},
	} {
		if other.Ref() == "" || other.Ref() == ref {
			t.Fatalf("distinct scope %+v collided with %q", other, ref)
		}
	}
	for _, invalid := range []Scope{
		{},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: base.Operation},
		{TenantID: "a|b", PrincipalID: base.PrincipalID, Operation: base.Operation, Key: base.Key},
		{TenantID: base.TenantID, PrincipalID: base.PrincipalID, Operation: "op\x00x", Key: base.Key},
	} {
		if got := invalid.Ref(); got != "" {
			t.Fatalf("invalid scope %+v produced %q", invalid, got)
		}
	}
}
