package idempotency

import (
	"errors"
	"net/http"
	"strings"
	"uuid"
)

const canonicalUUIDLen = 36

var ErrKey = errors.New("expected a single quoted nonzero UUID")

func Key(header http.Header) (string, error) {
	values := header.Values("Idempotency-Key")
	if len(values) != 1 {
		return "", ErrKey
	}
	return ParseKey(values[0])
}

func ParseKey(value string) (string, error) {
	raw, hasPrefix := strings.CutPrefix(value, `"`)
	raw, hasSuffix := strings.CutSuffix(raw, `"`)
	if !hasPrefix || !hasSuffix || len(raw) != canonicalUUIDLen {
		return "", ErrKey
	}
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() {
		return "", ErrKey
	}
	return id.String(), nil
}
