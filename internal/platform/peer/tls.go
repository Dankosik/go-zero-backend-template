package peer

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"slices"
	"time"

	"example.com/backend/internal/platform/endpoint"

	"google.golang.org/grpc/credentials"
)

type TLS struct {
	CAFile   string
	CertFile string
	KeyFile  string
}

func (f TLS) credentials(peerName string, usage x509.ExtKeyUsage) (credentials.TransportCredentials, error) {
	if !endpoint.DNSName(peerName) {
		return nil, errors.New("RPC requires an explicit peer DNS name")
	}
	for _, path := range []string{f.CAFile, f.CertFile, f.KeyFile} {
		if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
			return nil, errors.New("RPC requires mounted TLS files")
		}
	}
	roots := x509.NewCertPool()
	ca, err := os.ReadFile(f.CAFile)
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid RPC trust bundle")
	}
	pair, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
	if err != nil {
		return nil, errors.New("invalid RPC key pair")
	}
	now, leaf := time.Now(), pair.Leaf
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) || len(leaf.DNSNames) == 0 ||
		len(leaf.ExtKeyUsage) > 0 && !slices.Contains(leaf.ExtKeyUsage, usage) && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil, errors.New("unusable RPC identity")
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pair},
		VerifyConnection: func(state tls.ConnectionState) error {
			if !slices.Contains(state.PeerCertificates[0].DNSNames, peerName) {
				return errors.New("unauthorized RPC identity")
			}
			return nil
		},
	}
	if usage == x509.ExtKeyUsageServerAuth {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = roots
	} else {
		cfg.ServerName = peerName
		cfg.RootCAs = roots
	}
	return credentials.NewTLS(cfg), nil
}
