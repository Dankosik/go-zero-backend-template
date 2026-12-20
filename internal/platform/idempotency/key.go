package idempotency

import (
	"errors"
	"net/http"

	"github.com/google/uuid"
)

var ErrKey = errors.New("expected a single quoted nonzero UUID")

func Key(header http.Header) (string, error) {
	values := header.Values("Idempotency-Key")
	if len(values) != 1 || len(values[0]) != 38 || values[0][0] != '"' || values[0][37] != '"' {
		return "", ErrKey
	}
	id, err := uuid.Parse(values[0][1:37])
	if err != nil || id == uuid.Nil {
		return "", ErrKey
	}
	return id.String(), nil
}
