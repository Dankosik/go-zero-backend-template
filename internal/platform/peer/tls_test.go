package peer

import (
	"path/filepath"
	"strings"
	"testing"

	"example.com/backend/internal/platform/local"
	"example.com/backend/internal/platform/testkit/mtls"

	"google.golang.org/grpc"
)

func TestTLSRequiresTrustBeforeStartup(t *testing.T) {
	dir := t.TempDir()
	if err := mtls.Write(dir, "quotes.test", "legacy"); err != nil {
		t.Fatal(err)
	}
	c := local.Server{ListenOn: "[::]:8443", TimeoutMillis: 1000, MaxBytes: 4096, MaxConcurrent: 2, ShutdownWaitMillis: 4000}
	p := local.Peer{Target: "rates.test:8444", TimeoutMillis: 250}
	for _, role := range []string{"server", "quotes.test"} {
		files := func(name string) TLS {
			return TLS{
				CAFile:   filepath.Join(dir, "ca.pem"),
				CertFile: filepath.Join(dir, name+".pem"),
				KeyFile:  filepath.Join(dir, name+".key"),
			}
		}
		wrongUsage := "server"
		if role == "server" {
			wrongUsage = "quotes.test"
		}
		for _, invalid := range []struct {
			name string
			edit func(*TLS, *string)
		}{
			{"missingName", func(_ *TLS, name *string) { *name = "" }},
			{"wildcard", func(_ *TLS, name *string) { *name = "*.test" }},
			{"missingCA", func(f *TLS, _ *string) { f.CAFile = filepath.Join(dir, "missing") }},
			{"invalidCA", func(f *TLS, _ *string) { f.CAFile = f.KeyFile }},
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
