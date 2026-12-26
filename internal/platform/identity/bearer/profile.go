package identity

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
)

// Profile identifies the expected client and audience for direct API Bearer access tokens.
type Profile struct {
	ClientID string `yaml:"ClientID"`
	Audience string `yaml:"Audience"`
}

// Validate checks that ClientID and Audience are non-empty canonical identifiers.
func (p Profile) Validate() error {
	if !validName(p.ClientID) || !validName(p.Audience) {
		return fmt.Errorf("identity client and audience are required: %w", ErrConfig)
	}
	return nil
}

// DelegatedProfile identifies the expected delegating client and downstream audience
// for RFC 8693 delegated access tokens.
type DelegatedProfile struct {
	DelegatorClientID string `yaml:"DelegatorClientID"`
	Audience          string `yaml:"Audience"`
}

// Validate requires a non-empty client ID without whitespace or control characters
// and a non-empty, trimmed audience without control characters.
func (p DelegatedProfile) Validate() error {
	if !ValidStrictName(p.DelegatorClientID) || !validName(p.Audience) {
		return fmt.Errorf("delegated identity client and audience are required: %w", ErrConfig)
	}
	return nil
}

func validName(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) == -1
}

// ValidStrictName reports whether s is non-empty and contains no Unicode
// whitespace or control characters.
func ValidStrictName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
}

// Access holds the verified identity and scopes extracted from a Bearer access token.
type Access struct {
	Issuer    string
	Subject   string
	ClientID  string
	SID       string
	Scope     string
	ExpiresAt time.Time
}

// ValidScope reports whether scope is a single valid RFC 6749 scope token.
func ValidScope(scope string) bool {
	for _, ch := range scope {
		if ch < '!' || ch > '~' || ch == '"' || ch == '\\' {
			return false
		}
	}
	return scope != ""
}

// HasScope reports whether scope is present as an exact space-delimited entry in a.Scope.
func (a Access) HasScope(scope string) bool {
	for s := range strings.SplitSeq(a.Scope, " ") {
		if scope != "" && s == scope {
			return true
		}
	}
	return false
}

// HasAllScopes reports whether a.Scope contains every required scope.
// An empty list of requirements is denied.
func (a Access) HasAllScopes(required []string) bool {
	if len(required) == 0 {
		return false
	}
	for _, scope := range required {
		if !a.HasScope(scope) {
			return false
		}
	}
	return true
}

// HasExactScopes reports whether a.Scope and want contain the same scopes.
// Order and duplicates are ignored. Empty scope entries are rejected.
func (a Access) HasExactScopes(want []string) bool {
	if !a.HasAllScopes(want) {
		return false
	}
	for scope := range strings.SplitSeq(a.Scope, " ") {
		if !slices.Contains(want, scope) {
			return false
		}
	}
	return true
}
