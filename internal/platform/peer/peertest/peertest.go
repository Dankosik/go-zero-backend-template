package peertest

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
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
	Name     string
	SANs     []string
	EKU      []x509.ExtKeyUsage
	KeyUsage x509.KeyUsage
	IsCA     bool
}

func WritePKI(t testing.TB, now time.Time, specs ...CertSpec) string {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	}()
	write := func(name, kind string, data []byte) {
		t.Helper()
		if err := root.WriteFile(name, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	if err != nil {
		t.Fatal(err)
	}
	write("ca.pem", "CERTIFICATE", caDER)

	for i, spec := range specs {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		ku := spec.KeyUsage
		if ku == 0 {
			ku = x509.KeyUsageDigitalSignature
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(int64(i) + 2),
			NotBefore:             now.Add(-time.Minute),
			NotAfter:              now.Add(time.Hour),
			DNSNames:              spec.SANs,
			ExtKeyUsage:           spec.EKU,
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
			t.Fatal(err)
		}
		write(spec.Name+".pem", "CERTIFICATE", der)
		if !spec.IsCA {
			keyDER, err := x509.MarshalPKCS8PrivateKey(key)
			if err != nil {
				t.Fatal(err)
			}
			write(spec.Name+".key", "PRIVATE KEY", keyDER)
		}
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
