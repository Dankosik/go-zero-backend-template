//go:build unix

package web_test

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
)

func TestNewProtectedRejectsFIFOWithoutBlocking(t *testing.T) {
	discardLogs(t)
	dir := t.TempDir()
	now := time.Now()
	validFiles := writeProtectedCertPair(t, dir, "valid", now.Add(-time.Hour), now.Add(time.Hour), []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	fifo := filepath.Join(dir, "trust.fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	httpsCfg := local.Server{
		ListenOn:           "127.0.0.1:8443",
		TimeoutMillis:      1000,
		ShutdownWaitMillis: 5000,
		MaxBytes:           4096,
		MaxConcurrent:      2,
	}
	authMW := func(next http.Handler) http.Handler { return next }
	authReady := func(context.Context) bool { return true }
	if _, err := web.NewWithAuth(t.Context(), httpsCfg, http.NewServeMux(), authMW, authReady, web.WithTLS(validFiles)); err != nil {
		t.Fatalf("NewWithAuth(valid TLS) = %v", err)
	}
	for _, tc := range []struct {
		name  string
		files web.TLS
	}{
		{"fifo_as_cert", web.TLS{CertFile: fifo, KeyFile: validFiles.KeyFile}},
		{"fifo_as_key", web.TLS{CertFile: validFiles.CertFile, KeyFile: fifo}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := web.NewWithAuth(t.Context(), httpsCfg, http.NewServeMux(), authMW, authReady, web.WithTLS(tc.files))
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, web.ErrTrust) {
					t.Fatalf("New(%s) = %v, want ErrTrust", tc.name, err)
				}
			case <-time.After(time.Second):
				t.Fatalf("New(%s) blocked instead of refusing non-regular file", tc.name)
			}
		})
	}
}
