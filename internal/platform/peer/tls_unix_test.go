//go:build unix

package peer

import (
	"crypto/x509"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRPCTLSRejectsFIFOWithoutBlockingOrDisclosure(t *testing.T) {
	const canary = "rpcTlsFifoCanary519"
	dir := certificates(t, time.Now())
	fifo := filepath.Join(dir, "fifo_"+canary)
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}

	base := TLS{
		CAFile:   filepath.Join(dir, "ca.pem"),
		CertFile: filepath.Join(dir, "server.pem"),
		KeyFile:  filepath.Join(dir, "server.key"),
	}
	for _, tc := range []struct {
		name string
		edit func(*TLS)
	}{
		{"ca_fifo", func(f *TLS) { f.CAFile = fifo }},
		{"cert_fifo", func(f *TLS) { f.CertFile = fifo }},
		{"key_fifo", func(f *TLS) { f.KeyFile = fifo }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := base
			tc.edit(&files)
			done := make(chan error, 1)
			go func() {
				_, err := files.Credentials([]string{"quotes.test"}, x509.ExtKeyUsageServerAuth)
				done <- err
			}()
			select {
			case err := <-done:
				if err == nil {
					t.Fatalf("Credentials(%s) succeeded on FIFO", tc.name)
				}
				if strings.Contains(err.Error(), canary) || strings.Contains(err.Error(), dir) {
					t.Fatalf("Credentials(%s) disclosed path: %q", tc.name, err.Error())
				}
			case <-time.After(time.Second):
				t.Fatalf("Credentials(%s) blocked on FIFO", tc.name)
			}
		})
	}
}
