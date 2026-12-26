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
		p := policies[operation]
		if operation == "" || p.Protect == nil || len(scopes) == 0 {
			panic("missing or inconsistent route policy for " + operation + " " + pattern)
		}
		if !slices.Equal(slices.Sorted(slices.Values(scopes)), slices.Sorted(slices.Values(p.Scopes))) {
			panic(fmt.Sprintf("route policy scope mismatch for %s %s: expected %q, configured %q", operation, pattern, scopes, p.Scopes))
		}
		mux.Handle(pattern, p.Protect(next))
	}
}
