package peertest

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"

	"example.com/backend/internal/platform/peer/rpctls"
)

type CertSpec struct {
	Name       string
	CommonName string
	SANs       []string
	IPs        []net.IP
	EKU        []x509.ExtKeyUsage
	UnknownEKU []asn1.ObjectIdentifier
	KeyUsage   x509.KeyUsage
	IsCA       bool
}

func WritePKIToDir(dir string, now time.Time, specs ...CertSpec) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	writePEM := func(name, kind string, data []byte) error {
		return root.WriteFile(name, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600)
	}

	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	ca := &x509.Certificate{
		Subject:               pkix.Name{CommonName: "Disposable test CA"},
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	if err != nil {
		return err
	}
	if err := writePEM("ca.pem", "CERTIFICATE", caDER); err != nil {
		return err
	}

	seen := make(map[string]bool, len(specs))
	for i, spec := range specs {
		if !filepath.IsLocal(spec.Name) || filepath.Base(spec.Name) != spec.Name ||
			spec.Name == "." || spec.Name == "ca" || seen[spec.Name] {
			return errors.New("invalid certificate name")
		}
		seen[spec.Name] = true
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		ku := spec.KeyUsage
		if ku == 0 {
			ku = x509.KeyUsageDigitalSignature
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(int64(i) + 2),
			Subject:               pkix.Name{CommonName: spec.CommonName},
			NotBefore:             now.Add(-time.Minute),
			NotAfter:              now.Add(time.Hour),
			DNSNames:              spec.SANs,
			IPAddresses:           spec.IPs,
			ExtKeyUsage:           spec.EKU,
			UnknownExtKeyUsage:    spec.UnknownEKU,
			KeyUsage:              ku,
			IsCA:                  spec.IsCA,
			BasicConstraintsValid: spec.IsCA,
		}
		parent := ca
		signer := caKey
		if spec.IsCA {
			parent = tmpl
			signer = key
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
		if err != nil {
			return err
		}
		if err := writePEM(spec.Name+".pem", "CERTIFICATE", der); err != nil {
			return err
		}
		if !spec.IsCA {
			keyDER, err := x509.MarshalPKCS8PrivateKey(key)
			if err != nil {
				return err
			}
			if err := writePEM(spec.Name+".key", "PRIVATE KEY", keyDER); err != nil {
				return err
			}
		}
	}
	return nil
}

func WritePKI(t testing.TB, now time.Time, specs ...CertSpec) string {
	t.Helper()
	dir := t.TempDir()
	if err := WritePKIToDir(dir, now, specs...); err != nil {
		t.Fatal(err)
	}
	return dir
}

func WriteStandardPKI(t testing.TB, now time.Time, clients ...string) string {
	t.Helper()
	specs := make([]CertSpec, 0, len(clients)+1)
	specs = append(specs, CertSpec{
		Name: "server",
		SANs: []string{"server.test"},
		EKU:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	for _, client := range clients {
		specs = append(specs, CertSpec{
			Name: client,
			SANs: []string{client},
			EKU:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		})
	}
	return WritePKI(t, now, specs...)
}

func TLSFiles(dir, name string) rpctls.TLS {
	return rpctls.TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, name+".pem"),
		KeyFile:  filepath.Join(dir, name+".key"),
	}
}

func StartServer(t testing.TB, register func(*grpc.Server), opts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	ServeOn(t, lis, register, opts...)
	return addr
}

func ServeOn(t testing.TB, lis net.Listener, register func(*grpc.Server), opts ...grpc.ServerOption) {
	t.Helper()
	started := false
	defer func() {
		if !started {
			_ = lis.Close()
		}
	}()
	srv := grpc.NewServer(opts...)
	if register != nil {
		register(srv)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(lis) }()
	started = true
	t.Cleanup(func() {
		srv.Stop()
		if err := <-stopped; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
}
