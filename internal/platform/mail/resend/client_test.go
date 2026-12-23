package resend_test

import (
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/mail/resend"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime"
)

func writeServerCA(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	cert := srv.Certificate()
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeKey(t *testing.T, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "api_key")
	if err := os.WriteFile(path, []byte(value+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func sendReq(t *testing.T, client *resend.Client, req mailworker.ProviderRequest) (mailworker.SendResult, error) {
	t.Helper()
	out, err := client.Prepare(req)
	if err != nil {
		return mailworker.SendResult{}, err
	}
	return out.Send(t.Context())
}

func TestConfigRejectsUnsafeInputs(t *testing.T) {
	t.Chdir(t.TempDir())
	var srvHits atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		srvHits.Add(1)
	}))
	defer srv.Close()
	ca := writeServerCA(t, srv)
	key := writeKey(t, "test-mail-secret")
	valid := resend.Config{
		BaseURL:    srv.URL,
		AccountID:  "acct-main",
		APIKeyFile: key,
		CAFile:     ca,
		From:       "Team <no-reply@example.test>",
	}
	if _, err := resend.New(valid); err != nil {
		t.Fatalf("valid config failed: %v", err)
	}
	redactedClient, err := resend.New(valid)
	if err != nil {
		t.Fatalf("valid config for redaction failed: %v", err)
	}
	t.Cleanup(redactedClient.CloseIdleConnections)
	var nilClient *resend.Client
	var logBuf, jsonBuf strings.Builder
	slog.New(slog.NewTextHandler(&logBuf, nil)).Info("client", "ptr", redactedClient, "val", *redactedClient, "nil", nilClient)
	slog.New(slog.NewJSONHandler(&jsonBuf, nil)).Info("client", "ptr", redactedClient, "val", *redactedClient, "nil", nilClient)
	if !strings.Contains(jsonBuf.String(), `"ptr":"[redacted]"`) || !strings.Contains(jsonBuf.String(), `"nil":"[redacted]"`) {
		t.Fatalf("unexpected slog JSON redaction output: %q", jsonBuf.String())
	}
	for surface, rendered := range map[string]string{
		"string":    redactedClient.String(),
		"plusv":     fmt.Sprintf("%+v", redactedClient),
		"sharp":     fmt.Sprintf("%#v", redactedClient),
		"valv":      fmt.Sprintf("%+v", *redactedClient),
		"valsharp":  fmt.Sprintf("%#v", *redactedClient),
		"slog_text": logBuf.String(),
		"slog_json": jsonBuf.String(),
	} {
		if strings.Contains(rendered, "test-mail-secret") {
			t.Fatalf("%s leaked apiKey: %q", surface, rendered)
		}
	}
	cases := []resend.Config{
		func() resend.Config { c := valid; c.BaseURL = "http://127.0.0.1:8080"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = "https://user:pass@example.test"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = "https://:443"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = "https://api.resend.com:"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = "https://api.resend.com:0"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = "https://api.resend.com:0443"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = "https://api.resend.com:99999"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = srv.URL + "|bad"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = srv.URL + "/v1|bad"; return c }(),
		func() resend.Config {
			c := valid
			c.BaseURL = "https://api.example.test/" + strings.Repeat("a", 340)
			return c
		}(),
		func() resend.Config { c := valid; c.BaseURL = "https://api.example.test\u00a0/emails"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = srv.URL + "/?"; return c }(),
		func() resend.Config { c := valid; c.BaseURL = srv.URL + "/#frag"; return c }(),
		func() resend.Config { c := valid; c.AccountID = ""; return c }(),
		func() resend.Config { c := valid; c.AccountID = "acct|bad"; return c }(),
		func() resend.Config { c := valid; c.AccountID = "acct bad"; return c }(),
		func() resend.Config { c := valid; c.From = "bad-sender"; return c }(),
		func() resend.Config { c := valid; c.ReplyTo = "bad\r\n@example.test"; return c }(),
		func() resend.Config { c := valid; c.APIKeyFile = filepath.Join(t.TempDir(), "missing"); return c }(),
		func() resend.Config { c := valid; c.APIKeyFile = t.TempDir(); return c }(),
		func() resend.Config { c := valid; c.CAFile = "system"; return c }(),
		func() resend.Config { c := valid; c.CAFile = t.TempDir(); return c }(),
		func() resend.Config { c := valid; c.CAFile = writeKey(t, "not pem"); return c }(),
		func() resend.Config { c := valid; c.RequestTimeoutMillis = 50; return c }(),
		func() resend.Config { c := valid; c.RequestTimeoutMillis = 9000; return c }(),
		func() resend.Config { c := valid; c.MaxWorkers = 11; return c }(),
	}
	for i, c := range cases {
		if _, err := resend.New(c); !errors.Is(err, jobs.ErrConfig) {
			t.Errorf("case %d: got %v, want ErrConfig", i, err)
		}
	}

	const canary = "resendCanarySecret711"
	for name, raw := range map[string]string{
		"empty":       "",
		"blank":       " \t\r\n",
		"internal_lf": canary + "\nnext",
		"internal_cr": canary + "\rnext",
		"bare_cr":     canary + "\r",
		"nul":         canary + "\x00end",
		"del":         canary + "\x7fend",
		"tab":         canary + "\tend",
		"control":     canary + "\x1fend",
		"double_lf":   canary + "\n\n",
	} {
		t.Run("secret_"+name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "key")
			if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg := valid
			cfg.APIKeyFile = p
			if client, err := resend.New(cfg); client != nil || !errors.Is(err, jobs.ErrConfig) || strings.Contains(err.Error(), canary) {
				t.Fatal("expected configuration refusal without a client or secret disclosure")
			}
		})
	}

	systemRoots := valid
	systemRoots.CAFile = ""
	systemClient, err := resend.New(systemRoots)
	if err != nil {
		t.Fatalf("omitted CAFile should use system roots, got %v", err)
	}
	_, sendErr := sendReq(t, systemClient, mailworker.ProviderRequest{
		IdempotencyKey: "k-sys-roots", To: "guest@example.test", Subject: "s", Text: "t", HTML: "<p>h</p>", ReferenceID: "ref", TemplateTag: "v1",
	})
	se, ok := errors.AsType[*mailworker.SendError](sendErr)
	if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(sendErr, mailworker.ErrUnavailable) || srvHits.Load() != 0 {
		t.Fatalf("system roots against self-signed server = %v (hits=%d), want OutcomeUnavailable with 0 hits", sendErr, srvHits.Load())
	}

	const spacedKey = " spaced resend key+%?&=value"
	var gotAuth string
	authSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"id":"email-spaced"}`))
	}))
	defer authSrv.Close()
	if err := os.Symlink(writeServerCA(t, authSrv), "system"); err != nil {
		t.Fatal(err)
	}
	spacedPath := filepath.Join(t.TempDir(), "spaced_key")
	if err := os.WriteFile(spacedPath, []byte(spacedKey+"\r\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spacedClient, err := resend.New(resend.Config{
		BaseURL:    authSrv.URL,
		AccountID:  "acct-main",
		APIKeyFile: spacedPath,
		CAFile:     "system",
		From:       "Team <no-reply@example.test>",
	})
	if err != nil {
		t.Fatalf("spaced CRLF key rejected: %v", err)
	}
	if _, err := sendReq(t, spacedClient, mailworker.ProviderRequest{
		IdempotencyKey: "k-spaced", To: "guest@example.test", Subject: "s", Text: "t", HTML: "<p>h</p>", ReferenceID: "ref", TemplateTag: "v1",
	}); err != nil {
		t.Fatalf("send with spaced key failed: %v", err)
	}
	if gotAuth != "Bearer "+spacedKey {
		t.Fatal("Authorization did not preserve the API key")
	}
}

func TestDedupeScopeAndOutboundHash(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	ca := writeServerCA(t, srv)
	base := resend.Config{
		BaseURL:    srv.URL,
		AccountID:  "acct-main",
		APIKeyFile: writeKey(t, "secret-v1-value"),
		CAFile:     ca,
		From:       "Team <no-reply@example.test>",
		ReplyTo:    "support@example.test",
	}
	c1, err := resend.New(base)
	if err != nil {
		t.Fatal(err)
	}
	rotatedCfg := base
	rotatedCfg.APIKeyFile = writeKey(t, "secret-v2-different")
	cRotated, err := resend.New(rotatedCfg)
	if err != nil {
		t.Fatal(err)
	}
	if c1.DedupeScope() != cRotated.DedupeScope() {
		t.Fatalf("key rotation changed dedupe scope: %q vs %q", c1.DedupeScope(), cRotated.DedupeScope())
	}
	if strings.Contains(c1.DedupeScope(), "secret-v1-value") {
		t.Fatalf("dedupe scope leaked secret: %q", c1.DedupeScope())
	}
	otherAccountCfg := base
	otherAccountCfg.AccountID = "acct-secondary"
	cOtherAccount, err := resend.New(otherAccountCfg)
	if err != nil {
		t.Fatal(err)
	}
	if c1.DedupeScope() == cOtherAccount.DedupeScope() {
		t.Fatalf("different AccountID produced identical dedupe scope %q", c1.DedupeScope())
	}

	const deliveryID = "30000000-0000-4000-8000-000000000001"
	req := mailworker.ProviderRequest{
		IdempotencyKey: deliveryID,
		To:             "guest@example.test",
		Subject:        "Team invitation",
		Text:           "Plain text",
		HTML:           "<p>HTML text</p>",
		ReferenceID:    deliveryID,
		TemplateTag:    "invitation_v1",
	}
	o1, err := c1.Prepare(req)
	if err != nil {
		t.Fatal(err)
	}
	const persistedFingerprint = "a5f3fe5c72496421c2495e435a5c778d7485eec1923fbbeb400fd9a40f8fcb10"
	if got := hex.EncodeToString(o1.RequestSHA256[:]); got != persistedFingerprint {
		t.Fatalf("unchanged invitation no longer matches its stored request hash: got %s", got)
	}
	oRotated, err := cRotated.Prepare(req)
	if err != nil {
		t.Fatal(err)
	}
	if o1.RequestSHA256 != oRotated.RequestSHA256 {
		t.Fatal("key rotation changed outbound request hash")
	}

	changedFromCfg := base
	changedFromCfg.From = "Other <other@example.test>"
	cChangedFrom, err := resend.New(changedFromCfg)
	if err != nil {
		t.Fatal(err)
	}
	oFrom, err := cChangedFrom.Prepare(req)
	if err != nil {
		t.Fatal(err)
	}
	if o1.RequestSHA256 == oFrom.RequestSHA256 {
		t.Fatal("changing From did not change outbound request hash")
	}

	changedReplyCfg := base
	changedReplyCfg.ReplyTo = "other-reply@example.test"
	cChangedReply, err := resend.New(changedReplyCfg)
	if err != nil {
		t.Fatal(err)
	}
	oReply, err := cChangedReply.Prepare(req)
	if err != nil {
		t.Fatal(err)
	}
	if o1.RequestSHA256 == oReply.RequestSHA256 {
		t.Fatal("changing default ReplyTo did not change outbound request hash")
	}
}

func TestSendOutcomesAndRetrieve(t *testing.T) {
	const secretMarker = "test-secret-marker-value"
	var handler http.HandlerFunc
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler(w, r)
	}))
	defer srv.Close()

	client, err := resend.New(resend.Config{
		BaseURL:              srv.URL,
		AccountID:            "acct-main",
		APIKeyFile:           writeKey(t, secretMarker),
		CAFile:               writeServerCA(t, srv),
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if client.IdempotencyWindow() != 22*time.Hour {
		t.Fatalf("unexpected idempotency window %v", client.IdempotencyWindow())
	}

	const deliveryID = "30000000-0000-4000-8000-000000000001"
	req := mailworker.ProviderRequest{
		IdempotencyKey: deliveryID,
		To:             "guest@example.test",
		Subject:        "Team invitation",
		Text:           "Plain text",
		HTML:           "<p>HTML text</p>",
		ReferenceID:    deliveryID,
		TemplateTag:    "invitation_v1",
	}

	handler = func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/emails" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer "+secretMarker ||
			r.Header.Get("Idempotency-Key") != req.IdempotencyKey ||
			r.Header.Get("User-Agent") == "" {
			t.Errorf("missing required headers: %+v", r.Header)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body["text"] != "Plain text" || body["html"] != "<p>HTML text</p>" {
			t.Errorf("unexpected payload %+v", body)
		}
		w.Header().Set("Idempotent-Replayed", "true")
		_, _ = w.Write([]byte(`{"id":"email-123"}`))
	}
	res, err := sendReq(t, client, req)
	if err != nil || res.ProviderName != "resend" || res.ProviderMessageID != "email-123" || !res.Replayed {
		t.Fatalf("accepted send got %+v, %v", res, err)
	}

	cases := []struct {
		name     string
		fn       http.HandlerFunc
		wantKind mailworker.OutcomeKind
		wantCode error
	}{
		{
			name: "invalid_200_json",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"id":""}`))
			},
			wantKind: mailworker.OutcomeInvalidReply,
			wantCode: mailworker.ErrInvalidReply,
		},
		{
			name: "422_rejected",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = w.Write([]byte(`{"statusCode":422,"name":"validation_error","message":"guest@example.test rejected"}`))
			},
			wantKind: mailworker.OutcomeRejectedPermanent,
			wantCode: mailworker.ErrRejected,
		},
		{
			name: "401_auth",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"statusCode":401,"name":"missing_api_key"}`))
			},
			wantKind: mailworker.OutcomeRetryableConfig,
			wantCode: mailworker.ErrAuthOrDomain,
		},
		{
			name: "403_domain",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"statusCode":403,"name":"validation_error"}`))
			},
			wantKind: mailworker.OutcomeRetryableConfig,
			wantCode: mailworker.ErrAuthOrDomain,
		},
		{
			name: "409_concurrent",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"statusCode":409,"name":"concurrent_idempotent_requests"}`))
			},
			wantKind: mailworker.OutcomeConcurrent,
			wantCode: mailworker.ErrConcurrent,
		},
		{
			name: "409_payload_conflict",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"statusCode":409,"name":"invalid_idempotent_request"}`))
			},
			wantKind: mailworker.OutcomeConflict,
			wantCode: mailworker.ErrConflict,
		},
		{
			name: "429_rate_limit",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"statusCode":429,"name":"rate_limit_exceeded"}`))
			},
			wantKind: mailworker.OutcomeRateLimited,
			wantCode: mailworker.ErrRateLimited,
		},
		{
			name: "500_unconfirmed",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"statusCode":500,"name":"application_error"}`))
			},
			wantKind: mailworker.OutcomeUnconfirmed,
			wantCode: mailworker.ErrUnconfirmed,
		},
		{
			name: "dropped_connection_after_write",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				hj, ok := w.(http.Hijacker)
				if !ok {
					t.Error("hijack unsupported")
					return
				}
				conn, _, err := hj.Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close()
			},
			wantKind: mailworker.OutcomeUnconfirmed,
			wantCode: mailworker.ErrUnconfirmed,
		},
		{
			name: "redirect_refused",
			fn: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "https://evil.example.test/steal", http.StatusFound)
			},
			wantKind: mailworker.OutcomeUnconfirmed,
			wantCode: mailworker.ErrUnconfirmed,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler = tc.fn
			_, err := sendReq(t, client, req)
			se, ok := errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != tc.wantKind || !errors.Is(err, tc.wantCode) {
				t.Fatalf("got %v, want kind=%d code=%v", err, tc.wantKind, tc.wantCode)
			}
			if strings.Contains(err.Error(), secretMarker) || strings.Contains(err.Error(), "guest@example.test") {
				t.Fatalf("sensitive data leaked in error: %q", err.Error())
			}
		})
	}

	for _, tc := range []struct {
		name          string
		body          string
		contentLength string
	}{
		{"409_concurrent_name_last", `{"name":"invalid_idempotent_request","name":"concurrent_idempotent_requests"}`, ""},
		{"409_concurrent_name_first", `{"name":"concurrent_idempotent_requests","name":"invalid_idempotent_request"}`, ""},
		{"409_partial_decode", `{"name":"concurrent_idempotent_requests","statusCode":"bad"}`, ""},
		{"409_incomplete_body", `{"name":"concurrent_idempotent_requests"}`, "100"},
		{"409_oversized_body", `{"name":"concurrent_idempotent_requests"}` + strings.Repeat(" ", 32<<10), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler = func(w http.ResponseWriter, _ *http.Request) {
				if tc.contentLength != "" {
					w.Header().Set("Content-Length", tc.contentLength)
				}
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(tc.body))
			}
			_, err := sendReq(t, client, req)
			se, ok := errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != mailworker.OutcomeConflict || !errors.Is(err, mailworker.ErrConflict) {
				t.Fatalf("ambiguous HTTP 409 = %v, want OutcomeConflict", err)
			}
		})
	}

	handler = func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/emails/email-123" {
			t.Errorf("unexpected retrieve %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"id":"email-123","message_id":"<m1@example.test>","last_event":"delivered","created_at":"2026-12-22T00:00:00Z","tags":[{"name":"delivery_id","value":"019ff8c0-7248-795e-8260-53bec31e66a1"}]}`))
	}
	status, err := client.Retrieve(t.Context(), "email-123")
	if err != nil || status.ID != "email-123" || status.LastEvent != "delivered" || len(status.Tags) != 1 {
		t.Fatalf("retrieve got %+v, %v", status, err)
	}
	if client.ProviderName() != "resend" {
		t.Fatalf("unexpected provider name %q", client.ProviderName())
	}
	verified, err := client.VerifyDelivery(t.Context(), "019ff8c0-7248-795e-8260-53bec31e66a1", "email-123")
	if err != nil || verified.ID != "email-123" {
		t.Fatalf("verify delivery got %+v, %v", verified, err)
	}
	if _, err := client.VerifyDelivery(t.Context(), "019ff8c0-7248-795e-8260-53bec31e66a2", "email-123"); !errors.Is(err, mailworker.ErrConflict) {
		t.Fatalf("mismatched delivery_id tag returned %v, want ErrConflict", err)
	}
	handler = func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"id":"other-id","last_event":"delivered","tags":[{"name":"delivery_id","value":"019ff8c0-7248-795e-8260-53bec31e66a1"}]}`))
	}
	if status, err := client.Retrieve(t.Context(), "email-123"); !errors.Is(err, mailworker.ErrInvalidReply) || status.ID != "" {
		t.Fatalf("mismatched retrieve ID = (%+v, %v), want no ID and ErrInvalidReply", status, err)
	}
	if _, err := client.VerifyDelivery(t.Context(), "019ff8c0-7248-795e-8260-53bec31e66a1", "email-123"); !errors.Is(err, mailworker.ErrInvalidReply) {
		t.Fatalf("mismatched response id returned %v, want ErrInvalidReply", err)
	}
	if _, err := client.Retrieve(t.Context(), ".."); !errors.Is(err, mailworker.ErrRejected) {
		t.Fatalf("dot-dot retrieve returned %v, want ErrRejected", err)
	}
	handler = func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"statusCode":404,"name":"not_found"}`))
	}
	if _, err := client.Retrieve(t.Context(), "missing-id"); !errors.Is(err, mailworker.ErrRejected) {
		t.Fatalf("404 retrieve returned %v, want ErrRejected", err)
	}

	stalledSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer stalledSrv.Close()
	shortClient, err := resend.New(resend.Config{
		BaseURL:              stalledSrv.URL,
		AccountID:            "acct-main",
		APIKeyFile:           writeKey(t, secretMarker),
		CAFile:               writeServerCA(t, stalledSrv),
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: 150,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = sendReq(t, shortClient, req)
	se, ok := errors.AsType[*mailworker.SendError](err)
	if !ok || se.Kind != mailworker.OutcomeUnconfirmed || !errors.Is(err, mailworker.ErrUnconfirmed) || time.Since(start) > 2*time.Second {
		t.Fatalf("stalled body Send got %v in %v, want OutcomeUnconfirmed within timeout", err, time.Since(start))
	}
	start = time.Now()
	_, err = shortClient.Retrieve(t.Context(), "email-123")
	if !errors.Is(err, mailworker.ErrUnavailable) || time.Since(start) > 2*time.Second {
		t.Fatalf("stalled body Retrieve got %v in %v, want ErrUnavailable within timeout", err, time.Since(start))
	}

	yamlPath := filepath.Join(t.TempDir(), "worker.yaml")
	yamlContent := "Mail:\n  BaseURL: " + srv.URL + "\n  AccountID: acct-main\n  APIKeyFile: " + writeKey(t, secretMarker) + "\n  From: Invitations <no-reply@example.test>\n"
	if err := os.WriteFile(yamlPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}
	var loaded struct{ Mail resend.Config }
	if err := local.Load(yamlPath, &loaded); err != nil {
		t.Fatalf("local.Load with optional mail fields omitted failed: %v", err)
	}
	if loaded.Mail.WorkerLimit() != 2 || loaded.Mail.Timeout() != 5*time.Second {
		t.Fatalf("unexpected defaults: %+v", loaded.Mail)
	}

	closedSrv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedCA := writeServerCA(t, closedSrv)
	closedURL := closedSrv.URL
	closedSrv.Close()
	offlineClient, err := resend.New(resend.Config{
		BaseURL:              closedURL,
		AccountID:            "acct-main",
		APIKeyFile:           writeKey(t, secretMarker),
		CAFile:               closedCA,
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: 1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = sendReq(t, offlineClient, req)
	se, ok = errors.AsType[*mailworker.SendError](err)
	if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) {
		t.Fatalf("closed server dial error got %v, want OutcomeUnavailable", err)
	}
	var nilClient *resend.Client
	if nilClient.Timeout() != 0 {
		t.Fatalf("nil client timeout = %v, want 0", nilClient.Timeout())
	}
}
