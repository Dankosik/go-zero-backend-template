package contract_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"net/http"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/platform/peer/peertest"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func TestTLSIdentityUsageMatchesCertificateVerifier(t *testing.T) {
	unknown := []asn1.ObjectIdentifier{{1, 3, 6, 1, 4, 1, 32473, 1}}
	for _, spec := range []peertest.CertSpec{
		{Name: "none"},
		{Name: "unknown_only", UnknownEKU: unknown},
		{Name: "server", EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}},
		{Name: "client", EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}},
		{Name: "both", EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, UnknownEKU: unknown},
		{Name: "any", EKU: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}, UnknownEKU: unknown},
	} {
		t.Run(spec.Name, func(t *testing.T) {
			spec.SANs = []string{"example.test"}
			dir := peertest.WritePKI(t, time.Now(), spec)
			files := peertest.TLSFiles(dir, spec.Name)
			roots := x509.NewCertPool()
			pem, err := os.ReadFile(files.CAFile)
			if err != nil {
				t.Fatal(err)
			}
			if !roots.AppendCertsFromPEM(pem) {
				t.Fatal("failed to load test CA")
			}
			pair, err := tls.LoadX509KeyPair(files.CertFile, files.KeyFile)
			if err != nil {
				t.Fatal(err)
			}
			verify := func(usage x509.ExtKeyUsage) error {
				_, err := pair.Leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: "example.test", KeyUsages: []x509.ExtKeyUsage{usage}})
				return err
			}
			cfg := local.Server{ListenOn: "127.0.0.1:8443", TimeoutMillis: 1000, ShutdownWaitMillis: 5000, MaxBytes: 4096, MaxConcurrent: 2}
			_, webErr := web.NewWithAuth(t.Context(), cfg, http.NotFoundHandler(),
				func(h http.Handler) http.Handler { return h },
				func(context.Context) bool { return true },
				web.WithTLS(web.TLS{CertFile: files.CertFile, KeyFile: files.KeyFile}),
			)
			_, serverErr := files.ServerCredentials([]string{"example.test"})
			_, clientErr := files.ClientCredentials("example.test")
			for _, tc := range []struct {
				name            string
				startup, verify error
			}{
				{"HTTPS", webErr, verify(x509.ExtKeyUsageServerAuth)},
				{"RPC server", serverErr, verify(x509.ExtKeyUsageServerAuth)},
				{"RPC client", clientErr, verify(x509.ExtKeyUsageClientAuth)},
			} {
				if (tc.startup == nil) != (tc.verify == nil) {
					t.Errorf("%s startup=%v verify=%v", tc.name, tc.startup, tc.verify)
				}
			}
		})
	}
}
