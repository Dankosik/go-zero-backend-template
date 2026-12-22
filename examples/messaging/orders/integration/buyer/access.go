package buyer

import (
	"errors"
	"io"
	"net/http"
	"os"

	"github.com/google/uuid"

	"example.com/backend/examples/messaging/orders/internal/handler"
)

func Access(path string) func(*http.Request) handler.Buyer {
	return func(r *http.Request) handler.Buyer {
		auth := r.Header.Values("Authorization")
		if len(auth) != 1 || auth[0] != "Bearer fixture-buyer" {
			return handler.Buyer{}
		}
		b := handler.Buyer{
			TenantID:    uuid.MustParse("10000000-0000-4000-8000-000000000001"),
			PrincipalID: uuid.MustParse("20000000-0000-4000-8000-000000000001"),
		}
		if path == "" || hasGrant(path) {
			b.CanOrder = func(id uuid.UUID) bool {
				return id.String() == "00000000-0000-4000-8000-000000000001"
			}
		}
		return b
	}
}

func hasGrant(path string) bool {
	const allow = "allow"
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	var grant [len(allow) + 1]byte
	n, err := io.ReadFull(file, grant[:])
	closeErr := file.Close()
	return errors.Is(err, io.ErrUnexpectedEOF) && closeErr == nil && string(grant[:n]) == allow
}
