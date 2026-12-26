package rpctls

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc/credentials"

	"example.com/backend/internal/platform/endpoint"
	"example.com/backend/internal/platform/regfile"
	"example.com/backend/internal/platform/tlsroots"
)

const maxTLSFileBytes int64 = 4 << 20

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
	for _, name := range names {
		if !endpoint.ValidDNSName(name) {
			return nil, errors.New("RPC requires an explicit peer DNS name")
		}
	}
	peers := slices.Clone(names)
	slices.Sort(peers)
	if len(slices.Compact(peers)) != len(names) {
		return nil, errors.New("RPC peer DNS names must be unique")
	}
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

func (f TLS) ClientCredentials(serverName string) (credentials.TransportCredentials, error) {
	if !endpoint.ValidDNSName(serverName) {
		return nil, errors.New("RPC requires an explicit peer DNS name")
	}
	return f.credentials([]string{serverName}, x509.ExtKeyUsageClientAuth)
}

func (f TLS) ServerCredentials(allowedPeers []string) (credentials.TransportCredentials, error) {
	peers, err := NormalizePeers(allowedPeers)
	if err != nil {
		return nil, err
	}
	return f.credentials(peers, x509.ExtKeyUsageServerAuth)
}

func (f TLS) credentials(peers []string, usage x509.ExtKeyUsage) (credentials.TransportCredentials, error) {
	if f.CAFile == tlsroots.System {
		return nil, errors.New("RPC requires an explicit CA file")
	}
	ca, err := regfile.Read(f.CAFile, maxTLSFileBytes)
	if err != nil {
		return nil, errors.New("RPC requires mounted TLS files")
	}
	now := time.Now()
	roots := trustBundle(ca, now)
	if roots == nil {
		return nil, errors.New("invalid RPC trust bundle")
	}
	certPEM, err := regfile.Read(f.CertFile, maxTLSFileBytes)
	if err != nil {
		return nil, errors.New("RPC requires mounted TLS files")
	}
	keyPEM, err := regfile.Read(f.KeyFile, maxTLSFileBytes)
	if err != nil {
		return nil, errors.New("RPC requires mounted TLS files")
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil || pair.Leaf == nil {
		return nil, errors.New("invalid RPC key pair")
	}
	leaf := pair.Leaf
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) || !slices.ContainsFunc(leaf.DNSNames, endpoint.ValidDNSName) ||
		(len(leaf.ExtKeyUsage) > 0 || len(leaf.UnknownExtKeyUsage) > 0) &&
			!slices.Contains(leaf.ExtKeyUsage, usage) && !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageAny) {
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
