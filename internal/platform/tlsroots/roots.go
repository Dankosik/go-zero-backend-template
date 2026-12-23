package tlsroots

import (
	"crypto/x509"
	"errors"
	"io"
	"os"
)

const maxBundleBytes = 1 << 20

var (
	ErrNotRegular = errors.New("CA file must be a regular file")
	ErrRead       = errors.New("CA file cannot be read")
	ErrInvalid    = errors.New("CA file must contain valid PEM certificates")
)

func ValidPath(path string) bool {
	return path != "" && path != "system"
}

func LoadFile(path string) (*x509.CertPool, error) {
	if !ValidPath(path) {
		return nil, ErrInvalid
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, ErrRead
	}
	if !info.Mode().IsRegular() {
		return nil, ErrNotRegular
	}
	f, err := os.Open(path) //nolint:gosec // G304: operator-configured CA bundle path
	if err != nil {
		return nil, ErrRead
	}
	defer func() { _ = f.Close() }()
	info, err = f.Stat()
	if err != nil {
		return nil, ErrRead
	}
	if !info.Mode().IsRegular() {
		return nil, ErrNotRegular
	}
	pemBytes, err := io.ReadAll(io.LimitReader(f, maxBundleBytes+1))
	if err != nil {
		return nil, ErrRead
	}
	if len(pemBytes) > maxBundleBytes {
		return nil, ErrInvalid
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemBytes) {
		return nil, ErrInvalid
	}
	return roots, nil
}
