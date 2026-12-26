package secretfile

import (
	"errors"
	"fmt"
	"strings"

	"example.com/backend/internal/platform/regfile"
)

const maxSecretBytes int64 = 1 << 20

var (
	ErrNotRegular = errors.New("secret file must be a regular file")
	ErrRead       = errors.New("secret file cannot be read")
	ErrInvalid    = errors.New("secret must be one non-blank line without NUL or line breaks")
)

func Read(path string) (string, error) {
	data, err := regfile.Read(path, maxSecretBytes)
	if err != nil {
		if errors.Is(err, regfile.ErrNotRegular) {
			return "", ErrNotRegular
		}
		if errors.Is(err, regfile.ErrTooLarge) {
			return "", fmt.Errorf("%w: exceeds %d bytes", ErrRead, maxSecretBytes)
		}
		return "", ErrRead
	}
	secret := string(data)
	if line, ok := strings.CutSuffix(secret, "\n"); ok {
		secret = strings.TrimSuffix(line, "\r")
	}
	if strings.TrimSpace(secret) == "" || strings.ContainsAny(secret, "\x00\r\n") {
		return "", ErrInvalid
	}
	return secret, nil
}
