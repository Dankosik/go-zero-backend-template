// Package tlsroots loads TLS root certificate pools fail-closed.
package tlsroots

import (
	"crypto/x509"
	"errors"

	"example.com/backend/internal/platform/regfile"
)

const maxBundleBytes int64 = 4 << 20

var (
	// ErrNotRegular reports that the configured CA path is not a regular file.
	ErrNotRegular = errors.New("CA file must be a regular file")
	// ErrRead reports that the configured CA file or system trust store cannot be read.
	ErrRead = errors.New("CA file cannot be read")
	// ErrInvalid reports that the CA path is empty or does not contain valid PEM certificates.
	ErrInvalid = errors.New("CA file must contain valid PEM certificates")
)

// Load returns the host system certificate pool when caFile is "system", or
// loads a PEM certificate bundle from a regular file via LoadFile otherwise.
// It fails closed with ErrRead if the system trust store cannot be loaded or
// returns a nil pool.
func Load(caFile string) (*x509.CertPool, error) {
	if caFile == "system" {
		roots, err := x509.SystemCertPool()
		if err != nil || roots == nil {
			return nil, ErrRead
		}
		return roots, nil
	}
	return LoadFile(caFile)
}

// LoadFile loads PEM-encoded X.509 certificates from a regular file up to 4 MiB.
// Unlike Load, it treats every non-empty path, including "system", as a file path.
func LoadFile(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, ErrInvalid
	}
	pemBytes, err := regfile.Read(path, maxBundleBytes)
	if err != nil {
		if errors.Is(err, regfile.ErrNotRegular) {
			return nil, ErrNotRegular
		}
		return nil, ErrRead
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pemBytes) {
		return nil, ErrInvalid
	}
	return roots, nil
}
