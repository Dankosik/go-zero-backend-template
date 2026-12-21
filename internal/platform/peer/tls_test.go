package peer

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/runtime"

	"google.golang.org/grpc"
)

func certificates(t *testing.T, now time.Time) string {
	t.Helper()
	dir := t.TempDir()
	write := func(name, kind string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var ca *x509.Certificate
	var signer ed25519.PrivateKey
	for i, name := range []string{"ca", "server", "quotes.test", "legacy"} {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i) + 1), NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		}
		switch name {
		case "ca":
			cert.IsCA, cert.BasicConstraintsValid, cert.KeyUsage = true, true, x509.KeyUsageCertSign
			ca, signer = cert, key
		case "server":
			cert.DNSNames, cert.ExtKeyUsage = []string{"server.test"}, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		default:
			cert.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
			if name != "legacy" {
				cert.DNSNames = []string{name}
			}
		}
		raw, err := x509.CreateCertificate(rand.Reader, cert, ca, pub, signer)
		if err != nil {
			t.Fatal(err)
		}
		write(name+".pem", "CERTIFICATE", raw)
		if name != "ca" {
			der, err := x509.MarshalPKCS8PrivateKey(key)
			if err != nil {
				t.Fatal(err)
			}
			write(name+".key", "PRIVATE KEY", der)
		}
	}
	return dir
}

func TestTLSRequiresTrustBeforeStartup(t *testing.T) {
	dir := certificates(t, time.Now())
	c := local.Server{ListenOn: "[::]:8443", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000}
	p := local.Peer{Target: "rates.test:8444", TimeoutMillis: 250}
	for _, offset := range []time.Duration{-2 * time.Hour, 2 * time.Hour} {
		expired := certificates(t, time.Now().Add(offset))
		trust := TLS{CAFile: expired + "/ca.pem", CertFile: dir + "/quotes.test.pem", KeyFile: dir + "/quotes.test.key"}
		if conn, err := ConnectTLS(c, p, trust, "server.test"); err == nil || conn != nil {
			if conn != nil {
				conn.Close()
			}
			t.Errorf("accepted client with only a CA offset by %v", offset)
		}
		trust = TLS{CAFile: dir + "/ca.pem", CertFile: expired + "/server.pem", KeyFile: expired + "/server.key"}
		if server, err := NewTLSServer("rates", c, trust, "quotes.test", func(*grpc.Server) {}); err == nil || server != nil {
			t.Errorf("accepted server offset %v", offset)
		}
		trust.CertFile, trust.KeyFile = expired+"/quotes.test.pem", expired+"/quotes.test.key"
		if conn, err := ConnectTLS(c, p, trust, "server.test"); err == nil || conn != nil {
			t.Errorf("accepted client offset %v", offset)
		}
	}
	bad := c
	bad.MaxConcurrent = 0
	trust := TLS{CAFile: dir + "/ca.pem", CertFile: dir + "/server.pem", KeyFile: dir + "/server.key"}
	if server, err := NewTLSServer("rates", bad, trust, "quotes.test", func(*grpc.Server) {}); err == nil || server != nil {
		t.Fatal("invalid TLS server accepted")
	}
	trust.CertFile, trust.KeyFile = dir+"/quotes.test.pem", dir+"/quotes.test.key"
	if conn, err := ConnectTLS(bad, p, trust, "server.test"); err == nil || conn != nil {
		t.Fatal("invalid caller accepted")
	}
	if conn, err := ConnectTLS(c, local.Peer{Target: p.Target, TimeoutMillis: 1000}, trust, "server.test"); err == nil || conn != nil {
		t.Fatal("missing caller reserve accepted")
	}
	for _, role := range []string{"server", "quotes.test"} {
		files := func(name string) TLS {
			return TLS{
				CAFile:   filepath.Join(dir, "ca.pem"),
				CertFile: filepath.Join(dir, name+".pem"),
				KeyFile:  filepath.Join(dir, name+".key"),
			}
		}
		wrongUsage := "server"
		usage := x509.ExtKeyUsageClientAuth
		if role == "server" {
			wrongUsage = "quotes.test"
			usage = x509.ExtKeyUsageServerAuth
		}
		if _, err := files(role).credentials("peer.test", usage); err != nil {
			t.Fatalf("valid %s credentials rejected: %v", role, err)
		}
		for _, invalid := range []struct {
			name string
			edit func(*TLS, *string)
		}{
			{"missingName", func(_ *TLS, name *string) { *name = "" }},
			{"wildcard", func(_ *TLS, name *string) { *name = "*.test" }},
			{"missingCA", func(f *TLS, _ *string) { f.CAFile = filepath.Join(dir, "missing") }},
			{"invalidCA", func(f *TLS, _ *string) { f.CAFile = f.KeyFile }},
			{"leafAsCA", func(f *TLS, _ *string) { f.CAFile = f.CertFile }},
			{"missingKey", func(f *TLS, _ *string) { f.KeyFile = "" }},
			{"mismatch", func(f *TLS, _ *string) { f.CertFile = f.CAFile }},
			{"missingSAN", func(f *TLS, _ *string) { *f = files("legacy") }},
			{"wrongUsage", func(f *TLS, _ *string) { *f = files(wrongUsage) }},
		} {
			t.Run(role+"/"+invalid.name, func(t *testing.T) {
				trust, identity := files(role), "peer.test"
				invalid.edit(&trust, &identity)
				var err error
				if role == "server" {
					_, err = NewTLSServer("rates", c, trust, identity, func(*grpc.Server) {})
				} else {
					conn, openErr := ConnectTLS(c, p, trust, identity)
					if conn != nil {
						conn.Close()
					}
					err = openErr
				}
				if err == nil || strings.Contains(err.Error(), dir) {
					t.Errorf("expected safe startup refusal, got %v", err)
				}
			})
		}
	}
}
