package strict

import (
	"net/mail"
	"strings"
	"unicode"
	"unicode/utf8"
	"uuid"
)

const CanonicalUUIDLen = 36

func ParseUUID(raw string) (uuid.UUID, bool) {
	if len(raw) != CanonicalUUIDLen {
		return uuid.Nil(), false
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() || strings.ContainsAny(raw, "ABCDEF") {
		return uuid.Nil(), false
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

func EqualFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range len(a) {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

func LowerASCII(s string) (string, bool) {
	hasUpper := false
	for i := range len(s) {
		c := s[i]
		if c >= utf8.RuneSelf {
			return "", false
		}
		if c >= 'A' && c <= 'Z' {
			hasUpper = true
		}
	}
	if !hasUpper {
		return s, true
	}
	buf := make([]byte, len(s))
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		buf[i] = c
	}
	return string(buf), true
}
