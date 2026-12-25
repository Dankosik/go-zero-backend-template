package paymenttest_test

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/backend/tests/fixtures/paymenttest"
)

func newPaymentTestClient(t *testing.T, caFile string) *http.Client {
	t.Helper()
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("failed to parse CA cert")
	}
	return &http.Client{
		Transport: &http.Transport{
			TLSClientConfig:   &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13},
			DisableKeepAlives: true,
		},
		Timeout: 5 * time.Second,
	}
}

func TestServerRotateAPIKeySurvivesSubtestAndConcurrentAccess(t *testing.T) {
	srv := paymenttest.Start(t, nil)
	initialKey := srv.APIKey
	initialFile := srv.APIKeyFile
	if srv.CurrentAPIKey() != initialKey || srv.CurrentAPIKeyFile() != initialFile {
		t.Fatalf("initial key mismatch: got (%q, %q), want (%q, %q)", srv.CurrentAPIKey(), srv.CurrentAPIKeyFile(), initialKey, initialFile)
	}

	var rotatedKey, rotatedFile string
	t.Run("rotate_in_subtest", func(t *testing.T) {
		rotatedKey = srv.RotateAPIKey(t)
		rotatedFile = srv.CurrentAPIKeyFile()
	})

	if srv.APIKey != initialKey || srv.APIKeyFile != initialFile {
		t.Fatalf("initial exported fields mutated: got (%q, %q), want (%q, %q)", srv.APIKey, srv.APIKeyFile, initialKey, initialFile)
	}
	if rotatedKey == initialKey || rotatedFile == initialFile {
		t.Fatalf("rotation did not produce distinct key/file: key=%q file=%q", rotatedKey, rotatedFile)
	}
	if srv.CurrentAPIKey() != rotatedKey || srv.Config().APIKeyFile != rotatedFile {
		t.Fatalf("rotated getters/Config mismatch: key=%q cfgFile=%q", srv.CurrentAPIKey(), srv.Config().APIKeyFile)
	}
	raw, err := os.ReadFile(rotatedFile)
	if err != nil || strings.TrimSpace(string(raw)) != rotatedKey {
		t.Fatalf("rotated key file did not survive subtest cleanup: err=%v content=%q", err, raw)
	}

	client := newPaymentTestClient(t, srv.CAFile)
	doReq := func(method, path, key string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+path, http.NoBody)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("User-Agent", "paymenttest-unit/1.0")
		return client.Do(req)
	}

	oldResp, err := doReq(http.MethodGet, "/v1/charges", initialKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = oldResp.Body.Close()
	if oldResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("old key status = %d, want 401", oldResp.StatusCode)
	}

	newResp, err := doReq(http.MethodGet, "/v1/charges", rotatedKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = newResp.Body.Close()
	if newResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("rotated key missing merchant_ref status = %d, want 400", newResp.StatusCode)
	}

	opPost, err := doReq(http.MethodPost, "/v1/charges", srv.OperatorAPIKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = opPost.Body.Close()
	if opPost.StatusCode != http.StatusForbidden {
		t.Fatalf("operator POST status = %d, want 403", opPost.StatusCode)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for range 4 {
		wg.Go(func() {
			for range 5 {
				cfg := srv.Config()
				if cfg.APIKeyFile == "" || srv.CurrentAPIKey() == "" || srv.CurrentAPIKeyFile() == "" {
					errCh <- errors.New("empty key or file during concurrent rotation")
					return
				}
				resp, err := doReq(http.MethodGet, "/v1/charges", srv.OperatorAPIKey)
				if err != nil {
					errCh <- err
					return
				}
				_ = resp.Body.Close()
			}
		})
	}
	for range 5 {
		_ = srv.RotateAPIKey(t)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
