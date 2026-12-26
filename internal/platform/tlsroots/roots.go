package tlsroots

import (
	"crypto/x509"
	"errors"
	"fmt"

	"example.com/backend/internal/platform/regfile"
)

const (
	System               = "system"
	maxBundleBytes int64 = 4 << 20
)

var (
	ErrNotRegular = errors.New("CA file must be a regular file")
	ErrRead       = errors.New("CA certificates cannot be read")
	ErrInvalid    = errors.New("CA file must contain valid PEM certificates")
)

func Load(source string) (*x509.CertPool, error) {
	if source == System {
		roots, err := x509.SystemCertPool()
		if err != nil || roots == nil {
			return nil, ErrRead
		}
		return roots, nil
	}
	return LoadFile(source)
}

func LoadFile(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, ErrInvalid
	}
	pemBytes, err := regfile.Read(path, maxBundleBytes)
	if err != nil {
		if errors.Is(err, regfile.ErrNotRegular) {
			return nil, ErrNotRegular
		}
		if errors.Is(err, regfile.ErrTooLarge) {
			return nil, fmt.Errorf("%w: file exceeds %d bytes", ErrRead, maxBundleBytes)
		}
		return nil, ErrRead
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemBytes) {
		return nil, ErrInvalid
	}
	return roots, nil
}
