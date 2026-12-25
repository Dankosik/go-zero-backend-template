package mtls

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func Write(dir string, roles ...string) error {
	return WriteServer(dir, "server.test", time.Now(), roles...)
}

func WriteServer(dir, serverName string, now time.Time, roles ...string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	ca := &x509.Certificate{
		Subject:   pkix.Name{CommonName: "Disposable test CA"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		SerialNumber: big.NewInt(1), KeyUsage: x509.KeyUsageCertSign,
		IsCA: true, BasicConstraintsValid: true,
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	raw, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		return err
	}
	if err := write(root, "ca.pem", "CERTIFICATE", raw); err != nil {
		return err
	}
	for i, name := range append([]string{"server"}, roles...) {
		if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." || name == "ca" || (name == "server" && i != 0) {
			return errors.New("invalid certificate name")
		}
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i) + 2),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage:    x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}
		if i == 0 {
			leaf.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
			leaf.DNSNames = []string{serverName}
			leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		} else if strings.Contains(name, ".") {
			leaf.DNSNames = []string{name}
		}
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		cert, err := x509.CreateCertificate(rand.Reader, leaf, ca, public, key)
		if err != nil {
			return err
		}
		if err := write(root, name+".pem", "CERTIFICATE", cert); err != nil {
			return err
		}
		pkcs8, err := x509.MarshalPKCS8PrivateKey(private)
		if err != nil {
			return err
		}
		if err := write(root, name+".key", "PRIVATE KEY", pkcs8); err != nil {
			return err
		}
	}
	return nil
}

func write(root *os.Root, name, kind string, data []byte) error {
	return root.WriteFile(name, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600)
}
