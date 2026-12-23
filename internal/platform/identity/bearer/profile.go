package identity

import (
	"fmt"
	"strings"
	"time"
	"unicode"
)

type Profile struct {
	ClientID string
	Audience string
}

func (p Profile) Validate() error {
	if !validName(p.ClientID) || !validName(p.Audience) {
		return fmt.Errorf("%w: identity client and audience are required", ErrConfig)
	}
	return nil
}

type DelegatedProfile struct {
	DelegatorClientID string
	Audience          string
}

func (p DelegatedProfile) Validate() error {
	if !validName(p.DelegatorClientID) || !validName(p.Audience) {
		return fmt.Errorf("%w: delegated identity client and audience are required", ErrConfig)
	}
	return nil
}

func validName(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) == -1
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
