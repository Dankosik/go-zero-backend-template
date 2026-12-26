package web

import (
	"fmt"
	"net/http"
	"slices"
)

// RoutePolicy binds an operation's required Bearer scopes to the middleware
// that enforces them and any service-specific checks before parameter binding.
type RoutePolicy struct {
	Scopes  []string
	Protect func(http.Handler) http.Handler
}

// MustProtect returns a registration callback for generated protected routes.
// The contract owns ServeMux patterns. The service owns policies by operation ID.
// Like ServeMux.Handle, registration panics on a programming error, including
// missing policies and disagreement with the contract's required scopes.
func MustProtect(mux *http.ServeMux, policies map[string]RoutePolicy) func(pattern, operation string, scopes []string, next http.HandlerFunc) {
	return func(pattern, operation string, scopes []string, next http.HandlerFunc) {
		if operation == "" {
			panic("missing operation ID for " + pattern)
		}
		p := policies[operation]
		if p.Protect == nil {
			panic(fmt.Sprintf("missing route policy middleware for operation %q at %s", operation, pattern))
		}
		if len(scopes) == 0 {
			panic(fmt.Sprintf("missing contract scopes for operation %q at %s", operation, pattern))
		}
		if !slices.Equal(slices.Sorted(slices.Values(scopes)), slices.Sorted(slices.Values(p.Scopes))) {
			panic(fmt.Sprintf("route policy scope mismatch for %s %s: expected %q, configured %q", operation, pattern, scopes, p.Scopes))
		}
		mux.Handle(pattern, p.Protect(next))
	}
}
