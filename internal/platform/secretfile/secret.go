package secretfile

import (
	"errors"
	"io"
	"os"
	"strings"
)

const maxSecretBytes = 64 << 10

var (
	ErrNotRegular = errors.New("secret file must be a regular file")
	ErrRead       = errors.New("secret file cannot be read")
	ErrInvalid    = errors.New("secret must be one non-blank line without NUL or line breaks")
)

func Read(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", ErrRead
	}
	if !info.Mode().IsRegular() {
		return "", ErrNotRegular
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-configured secret file path
	if err != nil {
		return "", ErrRead
	}
	defer func() { _ = f.Close() }()
	info, err = f.Stat()
	if err != nil {
		return "", ErrRead
	}
	if !info.Mode().IsRegular() {
		return "", ErrNotRegular
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSecretBytes+1))
	if err != nil {
		return "", ErrRead
	}
	if len(data) > maxSecretBytes {
		return "", ErrInvalid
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
