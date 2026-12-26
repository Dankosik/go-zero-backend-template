package identity

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
)

type Profile struct {
	ClientID string `yaml:"ClientID"`
	Audience string `yaml:"Audience"`
}

func (p Profile) Validate() error {
	if !validName(p.ClientID) || !validName(p.Audience) {
		return fmt.Errorf("identity client and audience are required: %w", ErrConfig)
	}
	return nil
}

type DelegatedProfile struct {
	DelegatorClientID string `yaml:"DelegatorClientID"`
	Audience          string `yaml:"Audience"`
}

func (p DelegatedProfile) Validate() error {
	if !ValidStrictName(p.DelegatorClientID) || !validName(p.Audience) {
		return fmt.Errorf("delegated identity client and audience are required: %w", ErrConfig)
	}
	return nil
}

func validName(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) == -1
}

func ValidStrictName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return unicode.IsControl(r) || unicode.IsSpace(r)
	})
}

type Access struct {
	Issuer    string
	Subject   string
	ClientID  string
	SID       string
	Scope     string
	ExpiresAt time.Time
}

func ValidScope(scope string) bool {
	for _, ch := range scope {
		if ch < '!' || ch > '~' || ch == '"' || ch == '\\' {
			return false
		}
	}
	return scope != ""
}

func (a Access) HasScope(scope string) bool {
	for s := range strings.SplitSeq(a.Scope, " ") {
		if scope != "" && s == scope {
			return true
		}
	}
	return false
}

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
