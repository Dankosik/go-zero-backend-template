package rpctls

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"slices"
	"time"

	"google.golang.org/grpc/credentials"

	"example.com/backend/internal/platform/endpoint"
)

type TLS struct {
	CAFile   string `json:"CAFile" yaml:"CAFile"`
	CertFile string `json:"CertFile" yaml:"CertFile"`
	KeyFile  string `json:"KeyFile" yaml:"KeyFile"`
}

func trustBundle(data []byte, now time.Time) *x509.CertPool {
	roots := x509.NewCertPool()
	current := false
	for block, rest := pem.Decode(data); block != nil; block, rest = pem.Decode(rest) {
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !cert.IsCA || cert.KeyUsage != 0 && cert.KeyUsage&x509.KeyUsageCertSign == 0 {
			continue
		}
		roots.AddCert(cert)
		if !now.Before(cert.NotBefore) && !now.After(cert.NotAfter) {
			current = true
		}
	}
	if !current {
		return nil
	}
	return roots
}

func NormalizePeers(names []string) ([]string, error) {
	if len(names) == 0 {
		return nil, errors.New("RPC requires at least one explicit peer DNS name")
	}
	peers := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if !endpoint.DNSName(name) {
			return nil, errors.New("RPC requires an explicit peer DNS name")
		}
		if _, dup := seen[name]; dup {
			return nil, errors.New("RPC peer DNS names must be unique")
		}
		seen[name] = struct{}{}
		peers = append(peers, name)
	}
	slices.Sort(peers)
	return peers, nil
}

func MatchPeer(state tls.ConnectionState, allowed []string) (string, bool) {
	if state.Version != tls.VersionTLS13 || len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return "", false
	}
	var matched string
	for _, san := range state.VerifiedChains[0][0].DNSNames {
		if !slices.Contains(allowed, san) {
			continue
		}
		if matched != "" && matched != san {
			return "", false
		}
		matched = san
	}
	return matched, matched != ""
}

func (f TLS) Credentials(allowed []string, usage x509.ExtKeyUsage) (credentials.TransportCredentials, error) {
	if usage != x509.ExtKeyUsageClientAuth && usage != x509.ExtKeyUsageServerAuth {
		return nil, errors.New("invalid RPC certificate usage")
	}
	peers, err := NormalizePeers(allowed)
	if err != nil {
		return nil, err
	}
	if usage == x509.ExtKeyUsageClientAuth && len(peers) != 1 {
		return nil, errors.New("RPC client requires one explicit server DNS name")
	}
	for _, path := range []string{f.CAFile, f.CertFile, f.KeyFile} {
		if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
			return nil, errors.New("RPC requires mounted TLS files")
		}
	}
	ca, err := os.ReadFile(f.CAFile)
	if err != nil {
		return nil, errors.New("cannot read RPC trust bundle")
	}
	now := time.Now()
	roots := trustBundle(ca, now)
	if roots == nil {
		return nil, errors.New("invalid RPC trust bundle")
	}
	pair, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
	if err != nil {
		return nil, errors.New("invalid RPC key pair")
	}
	leaf := pair.Leaf
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) || len(leaf.DNSNames) == 0 ||
		len(leaf.ExtKeyUsage) > 0 && !slices.Contains(leaf.ExtKeyUsage, usage) && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
		return nil, errors.New("unusable RPC identity")
	}
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{pair},
		VerifyConnection: func(state tls.ConnectionState) error {
			if _, ok := MatchPeer(state, peers); !ok {
				return errors.New("unauthorized RPC identity")
			}
			return nil
		},
	}
	if usage == x509.ExtKeyUsageServerAuth {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = roots
	} else {
		cfg.ServerName = peers[0]
		cfg.RootCAs = roots
	}
	return credentials.NewTLS(cfg), nil
}
