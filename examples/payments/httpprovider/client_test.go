package httpprovider_test

import (
	"context"
	"crypto/sha256"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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

type providerHarness struct {
	srv     *httptest.Server
	client  *httpprovider.Client
	caPath  string
	keyPath string
	apiKey  string
	handler atomic.Pointer[http.HandlerFunc]
}

func newProviderHarness(t *testing.T, apiKey string) *providerHarness {
	t.Helper()
	h := &providerHarness{apiKey: apiKey}
	h.srv = httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fn := h.handler.Load(); fn != nil && *fn != nil {
			(*fn)(w, r)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	h.srv.StartTLS()
	h.caPath, h.keyPath = testTLSFiles(t, h.srv, apiKey)
	client, err := httpprovider.New(httpprovider.Config{
		BaseURL:    h.srv.URL,
		AccountID:  "merchant-01",
		APIKeyFile: h.keyPath,
		CAFile:     h.caPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	h.client = client
	return h
}

func (h *providerHarness) setHandler(fn http.HandlerFunc) {
	h.handler.Store(&fn)
}

func (h *providerHarness) prepareCharge(t *testing.T, req provider.ChargeRequest) provider.OutboundCharge {
	t.Helper()
	out, err := h.client.PrepareCharge(req)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func sampleChargeRequest() provider.ChargeRequest {
	return provider.ChargeRequest{
		PaymentID:     "10000000-0000-7000-8000-000000000051",
		ReservationID: "10000000-0000-4000-8000-000000000052",
		AmountMinor:   4200,
		Currency:      "USD",
		PaymentToken:  "tok_synth_test",
		AttemptID:     "10000000-0000-7000-8000-000000000053",
	}
}

func assertProviderError(t *testing.T, err error, wantKind provider.OutcomeKind, wantCode error, canaries ...string) {
	t.Helper()
	pe, ok := errors.AsType[*provider.Error](err)
	if !ok || pe.Kind != wantKind || !errors.Is(err, wantCode) {
		t.Fatalf("got error %v (ok=%v), want kind=%v code=%v", err, ok, wantKind, wantCode)
	}
	for _, secret := range canaries {
		if secret != "" && strings.Contains(err.Error(), secret) {
			t.Fatalf("error %q leaked canary %q", err.Error(), secret)
		}
	}
}

func TestClientConfigAndDedupeScopeExcludesSecret(t *testing.T) {
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.StartTLS()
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
	t.Cleanup(client.CloseIdleConnections)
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

	normalized, err := httpprovider.New(httpprovider.Config{
		BaseURL:    "HTTPS://API.EXAMPLE.TEST:8443/pay/",
		AccountID:  "merchant-01",
		APIKeyFile: keyPath,
		CAFile:     caPath,
	})
	if err != nil {
		t.Fatalf("valid explicit port URL rejected: %v", err)
	}
	t.Cleanup(normalized.CloseIdleConnections)
	if got := normalized.Capabilities().DedupeScope; got != "simpay|https://api.example.test:8443/pay|merchant-01" {
		t.Fatalf("DedupeScope = %q, want normalized scope", got)
	}

	t.Run("client_redacts_api_key_in_formatting_and_slog", func(t *testing.T) {
		var nilClient *httpprovider.Client
		nilClient.CloseIdleConnections()
		var logBuf, jsonBuf strings.Builder
		slog.New(slog.NewTextHandler(&logBuf, nil)).Info("client", "ptr", client, "val", *client, "nil", nilClient)
		slog.New(slog.NewJSONHandler(&jsonBuf, nil)).Info("client", "ptr", client, "val", *client, "nil", nilClient)
		if !strings.Contains(jsonBuf.String(), `"ptr":"[redacted]"`) || !strings.Contains(jsonBuf.String(), `"nil":"[redacted]"`) || strings.Contains(jsonBuf.String(), "LogValue") {
			t.Fatalf("unexpected slog JSON redaction output: %q", jsonBuf.String())
		}
		for surface, rendered := range map[string]string{
			"string":    client.String(),
			"plusv":     fmt.Sprintf("%+v", client),
			"sharp":     fmt.Sprintf("%#v", client),
			"valv":      fmt.Sprintf("%+v", *client),
			"valsharp":  fmt.Sprintf("%#v", *client),
			"slog_text": logBuf.String(),
			"slog_json": jsonBuf.String(),
		} {
			if strings.Contains(rendered, secretMarker) {
				t.Fatalf("%s leaked apiKey: %q", surface, rendered)
			}
		}
	})

	const maxDurationMillis = math.MaxInt64 / int64(time.Millisecond)
	for name, cfg := range map[string]httpprovider.Config{
		"non_https_url": {
			BaseURL: "http://insecure.example.test", AccountID: "merchant-01", APIKeyFile: keyPath,
		},
		"pipe_in_url": {
			BaseURL: srv.URL + "/v1|bad", AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath,
		},
		"oversized_base_url": {
			BaseURL: "https://api.example.test/" + strings.Repeat("a", 340), AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath,
		},
		"oversized_dedupe_scope": {
			ProviderName: strings.Repeat("p", 128), BaseURL: "https://api.example.test/" + strings.Repeat("a", 300), AccountID: strings.Repeat("m", 128), APIKeyFile: keyPath, CAFile: caPath,
		},
		"missing_ca": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: filepath.Join(t.TempDir(), "missing.crt"),
		},
		"negative_idempotency_window": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath, IdempotencyWindowMillis: -1,
		},
		"overflow_idempotency_window_by_one": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath, IdempotencyWindowMillis: maxDurationMillis + 1,
		},
		"overflow_idempotency_window_max_int64": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath, IdempotencyWindowMillis: math.MaxInt64,
		},
		"overflow_idempotency_window_even_when_disabled": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath, DisableIdempotency: true, IdempotencyWindowMillis: maxDurationMillis + 1,
		},
		"negative_lookup_lag_grace": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath, LookupLagGraceMillis: -1,
		},
		"overflow_lookup_lag_grace_by_one": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath, LookupLagGraceMillis: maxDurationMillis + 1,
		},
		"overflow_lookup_lag_grace_max_int64": {
			BaseURL: srv.URL, AccountID: "merchant-01", APIKeyFile: keyPath, CAFile: caPath, LookupLagGraceMillis: math.MaxInt64,
		},
	} {
		t.Run("reject_"+name, func(t *testing.T) {
			if _, err := httpprovider.New(cfg); !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("%s got %v, want ErrConfig", name, err)
			}
		})
	}

	t.Run("max_valid_duration_millis_boundary", func(t *testing.T) {
		bounded, err := httpprovider.New(httpprovider.Config{
			BaseURL:                 srv.URL,
			AccountID:               "merchant-01",
			APIKeyFile:              keyPath,
			CAFile:                  caPath,
			IdempotencyWindowMillis: maxDurationMillis,
			LookupLagGraceMillis:    maxDurationMillis,
		})
		if err != nil {
			t.Fatalf("max valid duration millis failed: %v", err)
		}
		t.Cleanup(bounded.CloseIdleConnections)
		want := time.Duration(maxDurationMillis) * time.Millisecond
		got := bounded.Capabilities()
		if got.IdempotencyWindow != want || got.LookupLagGrace != want {
			t.Fatalf("capabilities = %+v, want IdempotencyWindow=%v LookupLagGrace=%v", got, want, want)
		}
	})

	const canary = "paymentsSecretCanary812"
	for name, raw := range map[string]string{
		"internal_lf": canary + "\nnext",
		"del":         canary + "\x7fval\n",
		"esc":         canary + "\x1bval\n",
		"tab":         canary + "\tval\n",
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
}

func TestClientChargeWireContractAndValidation(t *testing.T) {
	h := newProviderHarness(t, "test-secret")
	req := sampleChargeRequest()

	t.Run("wire_contract_hash_headers_and_extra_fields", func(t *testing.T) {
		wireReq := sampleChargeRequest()
		wireReq.PaymentToken = "tok_synth_<&>"
		const wantBody = `{"merchant_ref":"10000000-0000-7000-8000-000000000051","reservation_ref":"10000000-0000-4000-8000-000000000052","amount_minor":4200,"currency":"USD","payment_token":"tok_synth_\u003c\u0026\u003e"}`
		h.setHandler(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+h.apiKey {
				t.Errorf("Authorization mismatch")
			}
			if r.Method == http.MethodPost {
				raw, err := io.ReadAll(r.Body)
				if err != nil || string(raw) != wantBody ||
					r.Header.Get("Idempotency-Key") != wireReq.PaymentID ||
					r.Header.Get("X-Attempt-Id") != wireReq.AttemptID {
					t.Errorf("charge payload or headers changed: body=%q idem=%q attempt=%q err=%v", raw, r.Header.Get("Idempotency-Key"), r.Header.Get("X-Attempt-Id"), err)
				}
				w.Header().Set("Idempotent-Replayed", "true")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"chg-ok-1","merchant_ref":"` + wireReq.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded","settled_at":"2026-12-23T12:00:00Z","extra":{"ref":1}}`))
				return
			}
			_, _ = w.Write([]byte(`{"charges":[{"id":"chg-ok-1","merchant_ref":"` + wireReq.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded","settled_at":"2026-12-23T12:00:00Z","extra":{"ref":1}}],"page":1}`))
		})
		out := h.prepareCharge(t, wireReq)
		if out.RequestSHA256 != sha256.Sum256([]byte(wireReq.PaymentID+"\x00"+wantBody)) {
			t.Fatal("request hash does not cover the original key, separator and body")
		}
		res, err := out.Send(t.Context())
		if err != nil || res.ProviderChargeID != "chg-ok-1" || !res.Replayed || res.Status != provider.StatusSucceeded || res.SettledAt.IsZero() {
			t.Fatalf("charge got res=%+v err=%v", res, err)
		}
		inq, err := h.client.Inquire(t.Context(), wireReq.PaymentID, "")
		if err != nil || !inq.Found || inq.Charge.ProviderChargeID != "chg-ok-1" {
			t.Fatalf("inquire got res=%+v err=%v", inq, err)
		}
	})

	t.Run("verify_charge_with_original_long_provider_name", func(t *testing.T) {
		name := strings.Repeat("x", 65)
		legacy, err := httpprovider.New(httpprovider.Config{
			ProviderName: name, BaseURL: h.srv.URL, AccountID: "merchant-01", APIKeyFile: h.keyPath, CAFile: h.caPath,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(legacy.CloseIdleConnections)
		h.setHandler(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("verification sent %s", r.Method)
			}
			_, _ = w.Write([]byte(`{"id":"chg-1","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		charge, err := legacy.VerifyCharge(t.Context(), req.PaymentID, "chg-1")
		if err != nil || charge.ProviderName != name || charge.DedupeScope != name+"|"+h.srv.URL+"|merchant-01" {
			t.Fatalf("verification changed provider identity: name=%q scope=%q err=%v", charge.ProviderName, charge.DedupeScope, err)
		}
	})

	t.Run("deterministic_request_hash", func(t *testing.T) {
		out1 := h.prepareCharge(t, req)
		out2 := h.prepareCharge(t, req)
		if out1.RequestSHA256 != out2.RequestSHA256 {
			t.Fatal("RequestSHA256 is not deterministic")
		}
	})

	t.Run("currency_format_before_dispatch", func(t *testing.T) {
		for _, code := range []string{"usd", "UsD", "123", "US", "USD "} {
			bad := req
			bad.Currency = code
			_, err := h.client.PrepareCharge(bad)
			assertProviderError(t, err, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected)
		}
	})

	t.Run("prepare_charge_rejects_control_characters_in_headers", func(t *testing.T) {
		badPaymentID := req
		badPaymentID.PaymentID = "pay\r\nbad"
		_, err := h.client.PrepareCharge(badPaymentID)
		assertProviderError(t, err, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected)

		badAttemptID := req
		badAttemptID.AttemptID = "att\r\nbad"
		_, err = h.client.PrepareCharge(badAttemptID)
		assertProviderError(t, err, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected)
	})

	t.Run("pre_canceled_and_nil_context_fail_closed", func(t *testing.T) {
		out := h.prepareCharge(t, req)
		var hits atomic.Int32
		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		})
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := out.Send(canceledCtx)
		assertProviderError(t, err, provider.OutcomeUnavailablePreSend, payenqueue.ErrProviderUnavailable, h.apiKey, req.PaymentToken)
		var nilCtx context.Context
		_, sendErr := out.Send(nilCtx)
		assertProviderError(t, sendErr, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected, h.apiKey, req.PaymentToken)
		_, inqErr := h.client.Inquire(nilCtx, req.PaymentID, "")
		assertProviderError(t, inqErr, provider.OutcomeInquiryUnavailable, payenqueue.ErrProviderUnavailable, h.apiKey)
		if hits.Load() != 0 {
			t.Fatalf("pre-canceled/nil ctx hit server %d times, want 0", hits.Load())
		}
	})
}

func TestClientChargeFailureClassifications(t *testing.T) {
	h := newProviderHarness(t, "test-secret")
	req := provider.ChargeRequest{
		PaymentID:     "10000000-0000-7000-8000-000000000010",
		ReservationID: "10000000-0000-4000-8000-000000000011",
		AmountMinor:   2500,
		Currency:      "USD",
		PaymentToken:  "tok_synth_ok",
		AttemptID:     "10000000-0000-7000-8000-000000000012",
	}
	out := h.prepareCharge(t, req)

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
			h.setHandler(func(w http.ResponseWriter, r *http.Request) {
				body := `{"id":"chg-1","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"` + tc.currency + `","status":"succeeded"}`
				if r.Method == http.MethodGet && r.URL.Query().Has("merchant_ref") {
					body = `{"charges":[` + body + `]}`
				}
				_, _ = w.Write([]byte(body))
			})
			_, postErr := out.Send(t.Context())
			_, listErr := h.client.Inquire(t.Context(), req.PaymentID, "")
			_, verifyErr := h.client.VerifyCharge(t.Context(), req.PaymentID, "chg-1")
			for op, err := range map[string]error{"post": postErr, "inquire": listErr, "verify": verifyErr} {
				pe, ok := errors.AsType[*provider.Error](err)
				if !ok || pe.Kind != tc.kind || !errors.Is(err, tc.code) {
					t.Errorf("%s %q: got %v, want %v", op, tc.currency, err, tc.code)
				}
			}
		}
	})

	t.Run("post_conflict_distinguishes_concurrent_and_mismatch", func(t *testing.T) {
		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"concurrent_idempotent_request"}`))
		})
		_, err := out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeConcurrent, payenqueue.ErrConcurrent)

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"code":"idempotency_payload_mismatch"}`))
		})
		_, err = out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict)
	})

	t.Run("post_drop_after_write_is_unconfirmed", func(t *testing.T) {
		h.setHandler(func(http.ResponseWriter, *http.Request) {
			panic(http.ErrAbortHandler)
		})
		_, err := out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed)
	})

	t.Run("response_size_limit_and_502_redaction", func(t *testing.T) {
		const (
			maxReplyBytes = 32 << 10
			bodyCanary    = "private-body-marker"
		)
		paddedJSON := func(prefix, suffix string, total int) []byte {
			return []byte(prefix + strings.Repeat("z", total-len(prefix)-len(suffix)) + suffix)
		}
		postPrefix := `{"id":"chg-big","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"USD","status":"succeeded","pad":"`
		postSuffix := `"}`
		getPrefix := `{"charges":[` + postPrefix
		getSuffix := `"}]}`

		h.setHandler(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write(paddedJSON(getPrefix, getSuffix, maxReplyBytes))
				return
			}
			_, _ = w.Write(paddedJSON(postPrefix, postSuffix, maxReplyBytes))
		})
		res, err := out.Send(t.Context())
		if err != nil || res.ProviderChargeID != "chg-big" {
			t.Fatalf("exact 32 KiB POST reply = %+v, %v", res, err)
		}
		inq, err := h.client.Inquire(t.Context(), req.PaymentID, "")
		if err != nil || !inq.Found || inq.Charge.ProviderChargeID != "chg-big" {
			t.Fatalf("exact 32 KiB GET reply = %+v, %v", inq, err)
		}

		h.setHandler(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write(paddedJSON(getPrefix, getSuffix, maxReplyBytes+1))
				return
			}
			_, _ = w.Write(paddedJSON(postPrefix, postSuffix, maxReplyBytes+1))
		})
		_, err = out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, h.apiKey, req.PaymentToken)
		_, err = h.client.Inquire(t.Context(), req.PaymentID, "")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey)

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":"` + bodyCanary + `"}`))
		})
		_, err = out.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnconfirmed, payenqueue.ErrUnconfirmed, h.apiKey, req.PaymentToken, bodyCanary)
	})

	t.Run("dial_failure_is_pre_send_unavailable", func(t *testing.T) {
		closedSrv := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedSrv.StartTLS()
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
		t.Cleanup(deadClient.CloseIdleConnections)
		deadOut, err := deadClient.PrepareCharge(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = deadOut.Send(t.Context())
		assertProviderError(t, err, provider.OutcomeUnavailablePreSend, payenqueue.ErrProviderUnavailable)
	})

	t.Run("redirects_not_followed_and_rejects_control_wire_fields", func(t *testing.T) {
		var redirectTargets atomic.Int32
		h.setHandler(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/redirected" {
				redirectTargets.Add(1)
			}
			w.Header().Set("Location", "/redirected")
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = w.Write([]byte(`{"code":"redirect"}`))
		})
		if _, err := out.Send(t.Context()); !errors.Is(err, payenqueue.ErrUnconfirmed) {
			t.Fatalf("3xx POST got %v, want ErrUnconfirmed", err)
		}
		if _, err := h.client.Inquire(t.Context(), req.PaymentID, ""); !errors.Is(err, payenqueue.ErrProviderUnavailable) {
			t.Fatalf("3xx GET got %v, want ErrProviderUnavailable", err)
		}
		if redirectTargets.Load() != 0 {
			t.Fatalf("redirect target called %d times, want 0", redirectTargets.Load())
		}

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg\nbad","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"USD","status":"succeeded"}`))
		})
		if _, err := out.Send(t.Context()); !errors.Is(err, payenqueue.ErrInvalidReply) {
			t.Fatalf("control char charge id got %v, want ErrInvalidReply", err)
		}

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-1","merchant_ref":"` + req.PaymentID + `","amount_minor":2500,"currency":"USD","status":"declined","decline_code":"bad\tcode"}`))
		})
		if _, err := out.Send(t.Context()); !errors.Is(err, payenqueue.ErrInvalidReply) {
			t.Fatalf("control char decline_code got %v, want ErrInvalidReply", err)
		}
	})

	t.Run("ambiguous_refusal", func(t *testing.T) {
		for _, status := range []int{400, 401, 403, 409, 422, 429} {
			t.Run(strconv.Itoa(status), func(t *testing.T) {
				h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(status)
					_, _ = w.Write([]byte(`{"code":"invalid_card","code":"concurrent_idempotent_request"}`))
				})
				_, err := out.Send(t.Context())
				assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply)
			})
		}
	})

	t.Run("refusal_evidence", func(t *testing.T) {
		for _, tc := range []struct {
			status int
			body   string
			kind   provider.OutcomeKind
			code   error
		}{
			{400, "", provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply},
			{422, `{"code":""}`, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply},
			{422, `{"code":"validation_error","detail":"extra"}`, provider.OutcomeRejectedPermanent, payenqueue.ErrRejected},
			{401, "", provider.OutcomeRetryableConfig, payenqueue.ErrAuthOrConfig},
			{403, "forbidden", provider.OutcomeRetryableConfig, payenqueue.ErrAuthOrConfig},
			{409, "", provider.OutcomeConflict, payenqueue.ErrConflict},
			{429, "", provider.OutcomeRateLimited, payenqueue.ErrRateLimited},
			{429, "slow down", provider.OutcomeRateLimited, payenqueue.ErrRateLimited},
		} {
			t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
				h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.body)
				})
				_, err := out.Send(t.Context())
				assertProviderError(t, err, tc.kind, tc.code)
			})
		}
	})
}

func TestClientInquiryClassifications(t *testing.T) {
	const bodyCanary = "raw-inq-body-marker"
	h := newProviderHarness(t, "test-inq-marker")
	req := sampleChargeRequest()

	t.Run("inquiry_not_found_and_duplicate_conflict", func(t *testing.T) {
		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[]}`))
		})
		res, err := h.client.Inquire(t.Context(), req.PaymentID, "")
		if err != nil || res.Found {
			t.Fatalf("empty lookup got res=%+v err=%v", res, err)
		}

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[
				{"id":"chg-1","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"},
				{"id":"chg-2","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}
			]}`))
		})
		_, err = h.client.Inquire(t.Context(), req.PaymentID, "")
		assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict)
	})

	t.Run("inquiry_mismatched_merchant_ref_is_conflict", func(t *testing.T) {
		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[
				{"id":"chg-1","merchant_ref":"99999999-0000-7000-8000-000000000099","amount_minor":4200,"currency":"USD","status":"succeeded"}
			]}`))
		})
		_, err := h.client.Inquire(t.Context(), req.PaymentID, "")
		assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict)
	})

	t.Run("not_found_noncanonical_body_is_invalid_reply", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			body string
		}{
			{name: "wrong_code", body: `{"code":"route_missing","detail":"` + bodyCanary + `"}`},
			{name: "empty_code", body: `{"code":"","detail":"` + bodyCanary + `"}`},
			{name: "missing_code", body: `{"error":"` + bodyCanary + `"}`},
			{name: "non_json_html", body: `<html><body>404 Not Found ` + bodyCanary + `</body></html>`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, tc.body)
				})
				for _, chargeID := range []string{"", "chg-404"} {
					res, err := h.client.Inquire(t.Context(), req.PaymentID, chargeID)
					if res.Found {
						t.Fatalf("404 %s (chargeID=%q) returned Found=true", tc.name, chargeID)
					}
					assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey, bodyCanary)
				}
				_, verifyErr := h.client.VerifyCharge(t.Context(), req.PaymentID, "chg-404")
				assertProviderError(t, verifyErr, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey, bodyCanary)
			})
		}
	})

	t.Run("lost_get_reply_after_reaching_server_is_unavailable_not_absent", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			chargeID string
			wantPath string
		}{
			{name: "by_merchant_ref", chargeID: "", wantPath: "/v1/charges"},
			{name: "by_charge_id", chargeID: "chg-lost-1", wantPath: "/v1/charges/chg-lost-1"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var hits atomic.Int32
				h.client.CloseIdleConnections()
				h.setHandler(func(_ http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodGet || r.URL.Path != tc.wantPath {
						t.Errorf("unexpected GET %s %s", r.Method, r.URL.Path)
					}
					hits.Add(1)
					panic(http.ErrAbortHandler)
				})
				res, err := h.client.Inquire(t.Context(), req.PaymentID, tc.chargeID)
				if hits.Load() != 1 || res.Found {
					t.Fatalf("hits=%d found=%v err=%v, want 1 hit and Found=false with error", hits.Load(), res.Found, err)
				}
				assertProviderError(t, err, provider.OutcomeInquiryUnavailable, payenqueue.ErrProviderUnavailable, h.apiKey)
			})
		}
	})

	t.Run("inquire_status_and_processing_classifications", func(t *testing.T) {
		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":"not_found","secret":"` + bodyCanary + `"}`))
		})
		res, err := h.client.Inquire(t.Context(), req.PaymentID, "chg-404")
		if err != nil || res.Found {
			t.Fatalf("404 Inquire got res=%+v err=%v, want Found=false nil", res, err)
		}

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-proc","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"processing"}`))
		})
		res, err = h.client.Inquire(t.Context(), req.PaymentID, "chg-proc")
		if err != nil || !res.Found || res.Charge.Status != provider.StatusProcessing || res.Charge.ProviderChargeID != "chg-proc" {
			t.Fatalf("processing Inquire got res=%+v err=%v", res, err)
		}

		for _, tc := range []struct {
			name     string
			status   int
			wantKind provider.OutcomeKind
			wantCode error
		}{
			{name: "401", status: http.StatusUnauthorized, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrAuthOrConfig},
			{name: "403", status: http.StatusForbidden, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrAuthOrConfig},
			{name: "429", status: http.StatusTooManyRequests, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrRateLimited},
			{name: "503", status: http.StatusServiceUnavailable, wantKind: provider.OutcomeInquiryUnavailable, wantCode: payenqueue.ErrProviderUnavailable},
			{name: "409", status: http.StatusConflict, wantKind: provider.OutcomeConflict, wantCode: payenqueue.ErrConflict},
		} {
			h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(`{"error":"` + bodyCanary + `"}`))
			})
			_, err := h.client.Inquire(t.Context(), req.PaymentID, "")
			assertProviderError(t, err, tc.wantKind, tc.wantCode, h.apiKey, bodyCanary)
		}
	})
}

func TestClientInquiryValidationAndEvidence(t *testing.T) {
	h := newProviderHarness(t, "test-inq-marker")
	req := sampleChargeRequest()
	out := h.prepareCharge(t, req)

	t.Run("ambiguous_charge_evidence", func(t *testing.T) {
		for name, fields := range map[string]string{
			"false_decline":  `"id":"chg-1","status":"succeeded","status":"declined","decline_code":"declined"`,
			"false_success":  `"id":"chg-1","status":"declined","status":"succeeded"`,
			"escaped_id":     `"id":"chg-other","i\u0064":"chg-1","status":"succeeded"`,
			"conflicting_id": `"id":"chg-1","id":"chg-other","status":"succeeded"`,
			"slash":          `"id":"chg/1","status":"processing"`,
			"backslash":      `"id":"chg\\1","status":"processing"`,
			"fragment":       `"id":"chg#1","status":"succeeded"`,
			"query":          `"id":"chg?1","status":"declined","decline_code":"declined"`,
			"dot":            `"id":".","status":"processing"`,
			"parent":         `"id":"..","status":"processing"`,
		} {
			t.Run(name, func(t *testing.T) {
				h.setHandler(func(w http.ResponseWriter, r *http.Request) {
					body := `{` + fields + `,"merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD"}`
					if r.URL.Query().Has("merchant_ref") {
						body = `{"charges":[` + body + `]}`
					}
					_, _ = w.Write([]byte(body))
				})
				post, postErr := out.Send(t.Context())
				ref, refErr := h.client.Inquire(t.Context(), req.PaymentID, "")
				id, idErr := h.client.Inquire(t.Context(), req.PaymentID, "chg-1")
				verified, verifyErr := h.client.VerifyCharge(t.Context(), req.PaymentID, "chg-1")
				if post.Status != "" || ref.Found || id.Found || verified.Status != "" {
					t.Error("ambiguous charge produced an outcome")
				}
				for _, got := range []error{postErr, refErr, idErr, verifyErr} {
					assertProviderError(t, got, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply)
				}
			})
		}
	})

	t.Run("ambiguous_absence", func(t *testing.T) {
		for status, body := range map[int]string{
			http.StatusOK:       `{"charges":[{"id":"chg-1"}],"charges":[]}`,
			http.StatusNotFound: `{"code":"unknown","code":"not_found"}`,
		} {
			h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(body))
			})
			_, err := h.client.Inquire(t.Context(), req.PaymentID, "")
			assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply)
		}
	})

	t.Run("inconsistent_evidence_and_contradictory_decline_code", func(t *testing.T) {
		var badIDHits atomic.Int32
		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			badIDHits.Add(1)
			_, _ = w.Write([]byte(`{"id":"chg-unexpected","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		for _, badID := range []string{
			".", "..", "../other", "chg/1", `chg\1`, "chg?x=1", "chg#frag", "chg\nbad", "chg\x7f1", " chg-1",
			strings.Repeat("a", provider.MaxProviderChargeIDBytes+1),
		} {
			_, err := h.client.Inquire(t.Context(), req.PaymentID, badID)
			assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict, h.apiKey)
		}
		if badIDHits.Load() != 0 {
			t.Fatalf("invalid providerChargeID sent %d outbound requests, want 0", badIDHits.Load())
		}

		longID := strings.Repeat("c", 200)
		longRef := strings.Repeat("p", 200)
		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"` + longID + `","merchant_ref":"` + longRef + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		longReq := req
		longReq.PaymentID = longRef
		longOut := h.prepareCharge(t, longReq)
		if res, sendErr := longOut.Send(t.Context()); sendErr != nil || res.ProviderChargeID != longID || res.MerchantRef != longRef {
			t.Fatalf("200-byte charge reply got res=%+v err=%v", res, sendErr)
		}
		if inq, inqErr := h.client.Inquire(t.Context(), longRef, longID); inqErr != nil || !inq.Found || inq.Charge.ProviderChargeID != longID {
			t.Fatalf("200-byte Inquire got res=%+v err=%v", inq, inqErr)
		}

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"charges":[{"id":"` + strings.Repeat("x", provider.MaxProviderChargeIDBytes+1) + `","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}]}`))
		})
		_, err := h.client.Inquire(t.Context(), req.PaymentID, "")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey)

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-long-dec","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"declined","decline_code":"` + strings.Repeat("d", provider.MaxDeclineCodeBytes+1) + `"}`))
		})
		_, err = h.client.Inquire(t.Context(), req.PaymentID, "chg-long-dec")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey)

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-other","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		_, err = h.client.Inquire(t.Context(), req.PaymentID, "chg-wanted")
		assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict, h.apiKey)

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-wanted","merchant_ref":"99999999-0000-7000-8000-000000000099","amount_minor":4200,"currency":"USD","status":"succeeded"}`))
		})
		_, err = h.client.Inquire(t.Context(), req.PaymentID, "chg-wanted")
		assertProviderError(t, err, provider.OutcomeConflict, payenqueue.ErrConflict, h.apiKey)

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{}`))
		})
		_, err = h.client.Inquire(t.Context(), req.PaymentID, "")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey)

		for _, status := range []string{"succeeded", "processing"} {
			h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"id":"chg-contra","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"` + status + `","decline_code":"insufficient_funds"}`))
			})
			_, err := h.client.Inquire(t.Context(), req.PaymentID, "chg-contra")
			assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey)
		}

		h.setHandler(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"chg-no-code","merchant_ref":"` + req.PaymentID + `","amount_minor":4200,"currency":"USD","status":"declined"}`))
		})
		_, err = h.client.Inquire(t.Context(), req.PaymentID, "chg-no-code")
		assertProviderError(t, err, provider.OutcomeInvalidReply, payenqueue.ErrInvalidReply, h.apiKey)
	})
}
