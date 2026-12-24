package httpprovider_test

import (
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/httpprovider"
	"example.com/backend/examples/payments/provider"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
)

func testTLSFiles(t *testing.T, srv *httptest.Server, apiKey string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	keyPath := filepath.Join(dir, "api.key")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte(apiKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return caPath, keyPath
}

func TestClientConfigAndDedupeScopeExcludesSecret(t *testing.T) {
	t.Chdir(t.TempDir())
	var srvHits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		srvHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	const secretMarker = "secret-payment-key-xyz"
	caPath, keyPath := testTLSFiles(t, srv, secretMarker)

	client, err := httpprovider.New(httpprovider.Config{
		BaseURL:    srv.URL + "/",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
		CAFile:     caPath,
	})
	if err != nil {
		t.Fatalf("valid config failed: %v", err)
	}
	caps := client.Capabilities()
	if strings.Contains(caps.DedupeScope, secretMarker) {
		t.Fatalf("dedupe scope leaked secret: %q", caps.DedupeScope)
	}
	if caps.DedupeScope != "simpay|"+strings.ToLower(srv.URL)+"|merchant-01" {
		t.Fatalf("unexpected dedupe scope: %q", caps.DedupeScope)
	}
	if !caps.LookupByReference || caps.IdempotencyWindow <= 0 {
		t.Fatalf("unexpected default capabilities: %+v", caps)
	}

	if _, err := httpprovider.New(httpprovider.Config{
		BaseURL:    "http://insecure.example.test",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
	}); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("non-https URL got %v, want ErrConfig", err)
	}
	if _, err := httpprovider.New(httpprovider.Config{
		BaseURL:    srv.URL + "/v1|bad",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
		CAFile:     caPath,
	}); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("pipe in URL path got %v, want ErrConfig", err)
	}
	if _, err := httpprovider.New(httpprovider.Config{
		BaseURL:    "https://api.example.test/" + strings.Repeat("a", 340),
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
		CAFile:     caPath,
	}); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("oversized base URL got %v, want ErrConfig", err)
	}
	if _, err := httpprovider.New(httpprovider.Config{
		ProviderName: strings.Repeat("p", 128),
		BaseURL:      "https://api.example.test/" + strings.Repeat("a", 300),
		AccountID:    strings.Repeat("m", 128),
		APIKeyFile:   keyPath,
		CAFile:       caPath,
	}); !errors.Is(err, jobs.ErrConfig) {
		t.Fatalf("oversized dedupe scope got %v, want ErrConfig", err)
	}

	systemClient, err := httpprovider.New(httpprovider.Config{
		BaseURL:    srv.URL,
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
	})
	if err != nil {
		t.Fatalf("omitted CAFile should use system roots, got %v", err)
	}
	sysOut, err := systemClient.PrepareCharge(provider.ChargeRequest{
		PaymentID: "10000000-0000-7000-8000-000000000099", ReservationID: "10000000-0000-4000-8000-000000000098",
		AmountMinor: 500, Currency: "USD", PaymentToken: "tok_sys", AttemptID: "10000000-0000-7000-8000-000000000097",
	})
	if err != nil {
		t.Fatalf("PrepareCharge failed: %v", err)
	}
	_, sysErr := sysOut.Send(t.Context())
	pe, ok := errors.AsType[*provider.Error](sysErr)
	if !ok || pe.Kind != provider.OutcomeUnavailablePreSend || !errors.Is(sysErr, payenqueue.ErrProviderUnavailable) || srvHits.Load() != 0 {
		t.Fatalf("system roots against self-signed server = %v (hits=%d), want OutcomeUnavailablePreSend with 0 hits", sysErr, srvHits.Load())
	}

	badCA := filepath.Join(t.TempDir(), "bad.crt")
	if err := os.WriteFile(badCA, []byte("not pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, ca := range map[string]string{
		"missing_system": "system",
		"directory":      t.TempDir(),
		"missing":        filepath.Join(t.TempDir(), "missing.crt"),
		"invalid_pem":    badCA,
	} {
		t.Run("ca_"+name, func(t *testing.T) {
			if _, err := httpprovider.New(httpprovider.Config{
				BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: ca,
			}); !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("CA %s got %v, want ErrConfig", name, err)
			}
		})
	}

	const canary = "paymentsSecretCanary812"
	for name, raw := range map[string]string{
		"empty":       "",
		"blank":       " \t\r\n",
		"internal_lf": canary + "\nnext",
		"internal_cr": canary + "\rnext",
		"bare_cr":     canary + "\r",
		"nul":         canary + "\x00end",
		"double_lf":   canary + "\n\n",
	} {
		t.Run("secret_"+name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "key")
			if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := httpprovider.New(httpprovider.Config{
				BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: p, CAFile: caPath,
			}); !errors.Is(err, jobs.ErrConfig) || strings.Contains(err.Error(), canary) {
				t.Fatalf("secret %s got %v, want ErrConfig without disclosure", name, err)
			}
		})
	}

	const spacedKey = " spaced pay key"
	var gotAuth string
	authSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"charges":[]}`))
	}))
	t.Cleanup(authSrv.Close)
	authCA, _ := testTLSFiles(t, authSrv, "unused")
	if err := os.Symlink(authCA, "system"); err != nil {
		t.Fatal(err)
	}
	spacedFile := filepath.Join(t.TempDir(), "spaced_key")
	if err := os.WriteFile(spacedFile, []byte(spacedKey+"\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spacedClient, err := httpprovider.New(httpprovider.Config{
		BaseURL: authSrv.URL, AccountID: "merchant-01", APIKeyFile: spacedFile, CAFile: "system",
	})
	if err != nil {
		t.Fatalf("spaced CRLF key rejected: %v", err)
	}
	if _, err := spacedClient.Inquire(t.Context(), "10000000-0000-7000-8000-000000000010", ""); err != nil {
		t.Fatalf("Inquire with spaced key failed: %v", err)
	}
	if gotAuth != "Bearer "+spacedKey {
		t.Fatalf("Authorization = %q, want %q", gotAuth, "Bearer "+spacedKey)
	}
}

func TestClientChargeAndInquiryClassifications(t *testing.T) {
	var handler http.HandlerFunc
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	caPath, keyPath := testTLSFiles(t, srv, "test-secret")
	client, err := httpprovider.New(httpprovider.Config{
		BaseURL:    srv.URL,
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
		CAFile:     caPath,
	})
	if err != nil {
		t.Fatal(err)
	}

	req := provider.ChargeRequest{
		PaymentID:     "10000000-0000-7000-8000-000000000010",
		ReservationID: "10000000-0000-4000-8000-000000000011",
		AmountMinor:   2500,
		Currency:      "USD",
		PaymentToken:  "tok_synth_ok",
		AttemptID:     "10000000-0000-7000-8000-000000000012",
	}
	t.Run("verify_charge_with_original_long_provider_name", func(t *testing.T) {
		name := strings.Repeat("x", 65)
		legacy, err := httpprovider.New(httpprovider.Config{
			ProviderName: name, BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath,
		})
		if err != nil {
			t.Fatal(err)
		}
		handler = func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("verification sent %s", r.Method)
			}
			_, _ = w.Write([]byte(`{"id":"chg-1","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"USD","status":"succeeded"}`))
		}
		charge, err := legacy.VerifyCharge(t.Context(), req.PaymentID, "chg-1")
		if err != nil || charge.ProviderName != name || charge.DedupeScope != name+"|"+srv.URL+"|merchant-01" {
			t.Fatalf("verification changed provider identity: name=%q scope=%q err=%v", charge.ProviderName, charge.DedupeScope, err)
		}
	})

	t.Run("currency_format_before_dispatch", func(t *testing.T) {
		for _, code := range []string{"usd", "UsD", "123", "US", "USD "} {
			bad := req
			bad.Currency = code
			_, err := client.PrepareCharge(bad)
			pe, ok := errors.AsType[*provider.Error](err)
			if !ok || pe.Kind != provider.OutcomeRejectedPermanent || !errors.Is(err, payenqueue.ErrRejected) {
				t.Errorf("prepare %q: got %v, want permanent rejection", code, err)
			}
		}
	})

	out1, err := client.PrepareCharge(req)
	if err != nil {
		t.Fatal(err)
	}
	out2, err := client.PrepareCharge(req)
	if err != nil {
		t.Fatal(err)
	}
	if out1.RequestSHA256 != out2.RequestSHA256 {
		t.Fatal("RequestSHA256 is not deterministic")
	}

	t.Run("currency_evidence", func(t *testing.T) {
		for _, tc := range []struct {
			currency string
			kind     provider.OutcomeKind
			code     error
		}{
			{"usd", provider.OutcomeConflict, payenqueue.ErrConflict},
			{"123", provider.OutcomeConflict, payenqueue.ErrConflict},
			{"US", provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply},
		} {
			handler = func(w http.ResponseWriter, r *http.Request) {
				body := `{"id":"chg-1","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"` + tc.currency + `","status":"succeeded"}`
				if r.Method == http.MethodGet && r.URL.Query().Has("merchant_ref") {
					body = `{"charges":[` + body + `]}`
				}
				_, _ = w.Write([]byte(body))
			}
			_, postErr := out1.Send(t.Context())
			_, listErr := client.Inquire(t.Context(), req.PaymentID, "")
			_, verifyErr := client.VerifyCharge(t.Context(), req.PaymentID, "chg-1")
			for op, err := range map[string]error{"post": postErr, "inquire": listErr, "verify": verifyErr} {
				pe, ok := errors.AsType[*provider.Error](err)
				if !ok || pe.Kind != tc.kind || !errors.Is(err, tc.code) {
					t.Errorf("%s %q: got %v, want %v", op, tc.currency, err, tc.code)
				}
			}
		}
	})

	t.Run("post_conflict_distinguishes_concurrent_and_mismatch", func(t *testing.T) {
		handler = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"concurrent_idempotent_request"}`))
		}
		_, err := out1.Send(t.Context())
		pe, ok := errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeConcurrent || !errors.Is(err, payenqueue.ErrConcurrent) {
			t.Fatalf("concurrent conflict got %v", err)
		}

		handler = func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"idempotency_payload_mismatch"}`))
		}
		_, err = out1.Send(t.Context())
		pe, ok = errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeConflict || !errors.Is(err, payenqueue.ErrConflict) {
			t.Fatalf("payload mismatch got %v", err)
		}
	})

	t.Run("post_drop_after_write_is_unconfirmed", func(t *testing.T) {
		handler = func(http.ResponseWriter, *http.Request) {
			panic(http.ErrAbortHandler)
		}
		_, err := out1.Send(t.Context())
		pe, ok := errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeUnconfirmed || !errors.Is(err, payenqueue.ErrUnconfirmed) {
			t.Fatalf("drop after write got %v", err)
		}
	})

	t.Run("inquiry_not_found_and_duplicate_conflict", func(t *testing.T) {
		handler = func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[]}`))
		}
		res, err := client.Inquire(t.Context(), req.PaymentID, "")
		if err != nil || res.Found {
			t.Fatalf("empty lookup got res=%+v err=%v", res, err)
		}

		handler = func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[
				{"id":"chg-1","merchant_ref":"10000000-0000-7000-8000-000000000010","amount_minor":2500,"currency":"USD","status":"succeeded"},
				{"id":"chg-2","merchant_ref":"10000000-0000-7000-8000-000000000010","amount_minor":2500,"currency":"USD","status":"succeeded"}
			]}`))
		}
		_, err = client.Inquire(t.Context(), req.PaymentID, "")
		pe, ok := errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeConflict || !errors.Is(err, payenqueue.ErrConflict) {
			t.Fatalf("duplicate charges got %v, want OutcomeConflict", err)
		}
	})

	t.Run("inquiry_mismatched_merchant_ref_is_conflict", func(t *testing.T) {
		handler = func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[
				{"id":"chg-1","merchant_ref":"99999999-0000-7000-8000-000000000099","amount_minor":2500,"currency":"USD","status":"succeeded"}
			]}`))
		}
		_, err := client.Inquire(t.Context(), req.PaymentID, "")
		pe, ok := errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeConflict {
			t.Fatalf("mismatched merchant_ref got %v, want OutcomeConflict", err)
		}
	})

	t.Run("dial_failure_is_pre_send_unavailable", func(t *testing.T) {
		closedSrv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedCA, closedKey := testTLSFiles(t, closedSrv, "closed-secret")
		closedURL := closedSrv.URL
		closedSrv.Close()
		deadClient, err := httpprovider.New(httpprovider.Config{
			BaseURL:    closedURL,
			AccountID:  "merchant-01",
			APIKeyFile: closedKey,
			CAFile:     closedCA,
		})
		if err != nil {
			t.Fatal(err)
		}
		deadOut, err := deadClient.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = deadOut.Send(t.Context())
		pe, ok := errors.AsType[*provider.Error](err)
		if !ok || pe.Kind != provider.OutcomeUnavailablePreSend {
			t.Fatalf("dial failure got %v, want OutcomeUnavailablePreSend", err)
		}
	})

	t.Run("redirects_not_followed_and_rejects_control_wire_fields", func(t *testing.T) {
		var redirectTargets int
		handler = func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/redirected" {
				redirectTargets++
			}
			w.Header().Set("Location", "/redirected")
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = w.Write([]byte(`{"code":"redirect"}`))
		}
		out, err := client.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := out.Send(t.Context()); !errors.Is(err, payenqueue.ErrUnconfirmed) {
			t.Fatalf("3xx POST got %v, want ErrUnconfirmed", err)
		}
		if _, err := client.Inquire(t.Context(), req.PaymentID, ""); !errors.Is(err, payenqueue.ErrProviderUnavailable) {
			t.Fatalf("3xx GET got %v, want ErrProviderUnavailable", err)
		}
		if redirectTargets != 0 {
			t.Fatalf("redirect target called %d times, want 0", redirectTargets)
		}

		handler = func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg\nbad","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"USD","status":"succeeded"}`))
		}
		if _, err := out.Send(t.Context()); !errors.Is(err, payenqueue.ErrInvalidReply) {
			t.Fatalf("control char charge id got %v, want ErrInvalidReply", err)
		}

		handler = func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-1","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"USD","status":"declined","decline_code":"bad\tcode"}`))
		}
		if _, err := out.Send(t.Context()); !errors.Is(err, payenqueue.ErrInvalidReply) {
			t.Fatalf("control char decline_code got %v, want ErrInvalidReply", err)
		}
	})
}
