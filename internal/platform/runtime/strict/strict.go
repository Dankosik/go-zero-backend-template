package strict

import (
	"net/mail"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

const CanonicalUUIDLen = 36

func ParseUUID(raw string) (uuid.UUID, bool) {
	if len(raw) != CanonicalUUIDLen {
		return uuid.Nil, false
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil || id.String() != raw {
		return uuid.Nil, false
	}
	return id, true
}

func ValidUUID(raw string) bool {
	_, ok := ParseUUID(raw)
	return ok
}

func CleanText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}

func CleanBounded(s string, maxLen int) bool {
	return s != "" && len(s) <= maxLen && strings.TrimSpace(s) == s && CleanText(s)
}

func CleanOptional(s string, maxLen int) bool {
	return s == "" || (len(s) <= maxLen && CleanText(s))
}

func CleanOptionalTrimmed(s string, maxLen int) bool {
	return s == "" || CleanBounded(s, maxLen)
}

func ValidBareEmail(addr string) bool {
	if addr == "" || strings.TrimSpace(addr) != addr || !CleanText(addr) {
		return false
	}
	parsed, err := mail.ParseAddress(addr)
	return err == nil && parsed.Name == "" && parsed.Address == addr
}
