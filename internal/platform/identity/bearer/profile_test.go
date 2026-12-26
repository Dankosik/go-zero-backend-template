package identity_test

import (
	"testing"

	identity "example.com/backend/internal/platform/identity/bearer"
)

func TestAccessHasExactScopes(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		scope string
		want  []string
		match bool
	}{
		{name: "same_set", scope: "read write read", want: []string{"write", "read", "write"}, match: true},
		{name: "unexpected_scope", scope: "read write", want: []string{"read"}},
		{name: "missing_scope", scope: "read", want: []string{"read", "write"}},
		{name: "partial_scope", scope: "read_all", want: []string{"read"}},
		{name: "empty_requested_element", scope: "read", want: []string{"read", ""}},
		{name: "empty_granted_element", scope: "read  write", want: []string{"read", "write"}},
		{name: "empty_grant_and_request"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			access := identity.Access{Scope: tt.scope}
			if got := access.HasExactScopes(tt.want); got != tt.match {
				t.Fatalf("HasExactScopes(%q) for %q = %t, want %t", tt.want, tt.scope, got, tt.match)
			}
		})
	}
}
