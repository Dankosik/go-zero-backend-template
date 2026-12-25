package resend_test

import (
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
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

func sampleProviderRequest(key string) mailworker.ProviderRequest {
	return mailworker.ProviderRequest{
		IdempotencyKey: key,
		To:             "guest@example.test",
		Subject:        "Appointment confirmed",
		Text:           "Plain text confirmation",
		HTML:           "<p>HTML confirmation</p>",
		ReferenceID:    key,
		TemplateTag:    "invitation_v1",
	}
}

func newTestResendClient(t *testing.T, baseURL, caFile, secret string, timeoutMillis int64) *resend.Client {
	t.Helper()
	client, err := resend.New(resend.Config{
		BaseURL:              baseURL,
		AccountID:            "acct-main",
		APIKeyFile:           writeKey(t, secret),
		CAFile:               caFile,
		From:                 "Invitations <no-reply@example.test>",
		RequestTimeoutMillis: timeoutMillis,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}

func newDispatchTLSServer(t *testing.T) (*httptest.Server, func(http.HandlerFunc)) {
	t.Helper()
	var handler atomic.Pointer[http.HandlerFunc]
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := handler.Load(); h != nil && *h != nil {
			(*h)(w, r)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	srv.StartTLS()
	return srv, func(h http.HandlerFunc) { handler.Store(&h) }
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
	t.Parallel()
	var srvHits atomic.Int32
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		srvHits.Add(1)
	}))
	srv.StartTLS()
	ca := writeServerCA(t, srv)
	key := writeKey(t, "test-mail-secret")
	valid := resend.Config{
		BaseURL:    srv.URL,
		AccountID:  "acct-main",
		APIKeyFile: key,
		CAFile:     ca,
		From:       "Team <no-reply@example.test>",
	}
	redactedClient, err := resend.New(valid)
	if err != nil {
		t.Fatalf("valid config failed: %v", err)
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
	missingKey := filepath.Join(t.TempDir(), "missing")
	badCA := writeKey(t, "not pem")
	cases := []struct {
		name   string
		mutate func(*resend.Config)
	}{
		{name: "http_base_url", mutate: func(c *resend.Config) { c.BaseURL = "http://127.0.0.1:8080" }},
		{name: "pipe_in_base_url", mutate: func(c *resend.Config) { c.BaseURL = srv.URL + "|bad" }},
		{name: "pipe_in_base_path", mutate: func(c *resend.Config) { c.BaseURL = srv.URL + "/v1|bad" }},
		{name: "base_url_too_long", mutate: func(c *resend.Config) { c.BaseURL = "https://api.example.test/" + strings.Repeat("a", 340) }},
		{name: "empty_account_id", mutate: func(c *resend.Config) { c.AccountID = "" }},
		{name: "pipe_in_account_id", mutate: func(c *resend.Config) { c.AccountID = "acct|bad" }},
		{name: "space_in_account_id", mutate: func(c *resend.Config) { c.AccountID = "acct bad" }},
		{name: "invalid_from", mutate: func(c *resend.Config) { c.From = "bad-sender" }},
		{name: "from_invalid_utf8", mutate: func(c *resend.Config) { c.From = "Team \xff <no-reply@example.test>" }},
		{name: "from_quoted_invalid_utf8", mutate: func(c *resend.Config) { c.From = "\"Team \xff\" <no-reply@example.test>" }},
		{name: "from_control_char", mutate: func(c *resend.Config) { c.From = "Team\t<no-reply@example.test>" }},
		{name: "reply_to_crlf", mutate: func(c *resend.Config) { c.ReplyTo = "bad\r\n@example.test" }},
		{name: "reply_to_invalid_utf8", mutate: func(c *resend.Config) { c.ReplyTo = "Support \xff <support@example.test>" }},
		{name: "missing_api_key_file", mutate: func(c *resend.Config) { c.APIKeyFile = missingKey }},
		{name: "invalid_ca_pem", mutate: func(c *resend.Config) { c.CAFile = badCA }},
		{name: "timeout_below_min", mutate: func(c *resend.Config) { c.RequestTimeoutMillis = 50 }},
		{name: "timeout_above_max", mutate: func(c *resend.Config) { c.RequestTimeoutMillis = 9000 }},
		{name: "max_workers_above_limit", mutate: func(c *resend.Config) { c.MaxWorkers = 11 }},
	}
	for _, tc := range cases {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := valid
			tc.mutate(&cfg)
			if _, err := resend.New(cfg); !errors.Is(err, jobs.ErrConfig) {
				t.Fatalf("got %v, want ErrConfig", err)
			}
		})
	}

	const canary = "resendCanarySecret711"
	for name, raw := range map[string]string{
		"internal_lf": canary + "\nnext",
		"del":         canary + "\x7fend",
		"tab":         canary + "\tend",
		"control":     canary + "\x1fend",
	} {
		t.Run("secret_"+name, func(t *testing.T) {
			t.Parallel()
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
	t.Cleanup(systemClient.CloseIdleConnections)
	_, sendErr := sendReq(t, systemClient, mailworker.ProviderRequest{
		IdempotencyKey: "k-sys-roots", To: "guest@example.test", Subject: "s", Text: "t", HTML: "<p>h</p>", ReferenceID: "ref", TemplateTag: "v1",
	})
	se, ok := errors.AsType[*mailworker.SendError](sendErr)
	if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(sendErr, mailworker.ErrUnavailable) || srvHits.Load() != 0 {
		t.Fatalf("system roots against self-signed server = %v (hits=%d), want OutcomeUnavailable with 0 hits", sendErr, srvHits.Load())
	}
}

func TestDedupeScopeAndOutboundHash(t *testing.T) {
	t.Parallel()
	srv := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.StartTLS()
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
	t.Cleanup(c1.CloseIdleConnections)
	rotatedCfg := base
	rotatedCfg.APIKeyFile = writeKey(t, "secret-v2-different")
	cRotated, err := resend.New(rotatedCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cRotated.CloseIdleConnections)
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
	t.Cleanup(cOtherAccount.CloseIdleConnections)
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
	t.Cleanup(cChangedFrom.CloseIdleConnections)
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
	t.Cleanup(cChangedReply.CloseIdleConnections)
	oReply, err := cChangedReply.Prepare(req)
	if err != nil {
		t.Fatal(err)
	}
	if o1.RequestSHA256 == oReply.RequestSHA256 {
		t.Fatal("changing default ReplyTo did not change outbound request hash")
	}
}

func TestSendOutcomes(t *testing.T) {
	t.Parallel()
	const (
		secretMarker   = "test-secret-marker-value"
		locationCanary = "redirectLocCanary904"
		deliveryID     = "30000000-0000-4000-8000-000000000001"
	)

	baseReq := mailworker.ProviderRequest{
		IdempotencyKey: deliveryID,
		To:             "guest@example.test",
		Subject:        "Team invitation",
		Text:           "Plain text",
		HTML:           "<p>HTML text</p>",
		ReferenceID:    deliveryID,
		TemplateTag:    "invitation_v1",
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
			name: "corrupt_200_json",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"id":"truncated`))
			},
			wantKind: mailworker.OutcomeInvalidReply,
			wantCode: mailworker.ErrInvalidReply,
		},
		{
			name: "blank_id",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"id":"   "}`))
			},
			wantKind: mailworker.OutcomeInvalidReply,
			wantCode: mailworker.ErrInvalidReply,
		},
		{
			name: "padded_id",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"id":" email-1 "}`))
			},
			wantKind: mailworker.OutcomeInvalidReply,
			wantCode: mailworker.ErrInvalidReply,
		},
		{
			name: "control_char_id",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("{\"id\":\"email\\n1\"}"))
			},
			wantKind: mailworker.OutcomeInvalidReply,
			wantCode: mailworker.ErrInvalidReply,
		},
		{
			name: "oversized_200_body",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"id":"email-ok","last_event":"` + strings.Repeat("a", 32<<10) + `"}`))
			},
			wantKind: mailworker.OutcomeUnconfirmed,
			wantCode: mailworker.ErrUnconfirmed,
		},
		{
			name: "204_no_content",
			fn: func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			},
			wantKind: mailworker.OutcomeUnconfirmed,
			wantCode: mailworker.ErrUnconfirmed,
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
			fn: func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				conn, _, err := http.NewResponseController(w).Hijack()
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
				http.Redirect(w, r, "https://evil.example.test/steal?tok="+locationCanary, http.StatusFound)
			},
			wantKind: mailworker.OutcomeUnconfirmed,
			wantCode: mailworker.ErrUnconfirmed,
		},
	}

	ambiguous409 := []struct {
		name          string
		body          string
		contentLength string
	}{
		{"409_concurrent_name_last", `{"name":"invalid_idempotent_request","name":"concurrent_idempotent_requests"}`, ""},
		{"409_concurrent_name_first", `{"name":"concurrent_idempotent_requests","name":"invalid_idempotent_request"}`, ""},
		{"409_partial_decode", `{"name":"concurrent_idempotent_requests","statusCode":"bad"}`, ""},
		{"409_incomplete_body", `{"name":"concurrent_idempotent_requests"}`, "100"},
		{"409_oversized_body", `{"name":"concurrent_idempotent_requests"}` + strings.Repeat(" ", 32<<10), ""},
	}

	handlers := make(map[string]http.HandlerFunc, 1+len(cases)+len(ambiguous409))
	handlers[deliveryID] = func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/emails" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer "+secretMarker ||
			r.Header.Get("Idempotency-Key") != deliveryID ||
			r.Header.Get("User-Agent") == "" {
			t.Errorf("missing required headers: %+v", r.Header)
		}
		var body map[string]any
		if err := json.UnmarshalRead(r.Body, &body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body["text"] != "Plain text" || body["html"] != "<p>HTML text</p>" {
			t.Errorf("unexpected payload %+v", body)
		}
		w.Header().Set("Idempotent-Replayed", "true")
		_, _ = w.Write([]byte(`{"id":"email-123"}`))
	}
	for _, tc := range cases {
		handlers[tc.name] = tc.fn
	}
	for _, tc := range ambiguous409 {
		handlers[tc.name] = func(w http.ResponseWriter, _ *http.Request) {
			if tc.contentLength != "" {
				w.Header().Set("Content-Length", tc.contentLength)
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(tc.body))
		}
	}

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h, ok := handlers[r.Header.Get("Idempotency-Key")]; ok {
			h(w, r)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretMarker, 1000)

	t.Run("accepted", func(t *testing.T) {
		t.Parallel()
		res, err := sendReq(t, client, baseReq)
		if err != nil || res.ProviderName != "resend" || res.ProviderMessageID != "email-123" || !res.Replayed {
			t.Fatalf("accepted send got %+v, %v", res, err)
		}
	})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := baseReq
			req.IdempotencyKey = tc.name
			_, err := sendReq(t, client, req)
			se, ok := errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != tc.wantKind || !errors.Is(err, tc.wantCode) {
				t.Fatalf("got %v, want kind=%d code=%v", err, tc.wantKind, tc.wantCode)
			}
			if strings.Contains(err.Error(), secretMarker) ||
				strings.Contains(err.Error(), locationCanary) ||
				strings.Contains(err.Error(), "guest@example.test") {
				t.Fatalf("sensitive data leaked in error: %q", err.Error())
			}
		})
	}

	for _, tc := range ambiguous409 {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := baseReq
			req.IdempotencyKey = tc.name
			_, err := sendReq(t, client, req)
			se, ok := errors.AsType[*mailworker.SendError](err)
			if !ok || se.Kind != mailworker.OutcomeConflict || !errors.Is(err, mailworker.ErrConflict) {
				t.Fatalf("ambiguous HTTP 409 = %v, want OutcomeConflict", err)
			}
		})
	}
}

func TestRetrieveAndVerifyDelivery(t *testing.T) {
	t.Parallel()
	const (
		secretMarker   = "test-secret-marker-value"
		locationCanary = "redirectLocCanary904"
	)

	statusCases := []struct {
		name     string
		status   int
		body     string
		location string
		want     error
	}{
		{name: "400_bad_request", status: http.StatusBadRequest, body: `{"statusCode":400}`, want: mailworker.ErrRejected},
		{name: "404_not_found", status: http.StatusNotFound, body: `{"statusCode":404,"name":"not_found"}`, want: mailworker.ErrRejected},
		{name: "422_unprocessable", status: http.StatusUnprocessableEntity, body: `{"statusCode":422}`, want: mailworker.ErrRejected},
		{name: "401_unauthorized", status: http.StatusUnauthorized, body: `{"statusCode":401}`, want: mailworker.ErrAuthOrDomain},
		{name: "403_forbidden", status: http.StatusForbidden, body: `{"statusCode":403}`, want: mailworker.ErrAuthOrDomain},
		{name: "429_rate_limited", status: http.StatusTooManyRequests, body: `{"statusCode":429}`, want: mailworker.ErrRateLimited},
		{name: "204_no_content", status: http.StatusNoContent, want: mailworker.ErrUnavailable},
		{name: "307_redirect", status: http.StatusTemporaryRedirect, body: `{"statusCode":307}`, location: "https://evil.example.test/capture?tok=" + locationCanary, want: mailworker.ErrUnavailable},
		{name: "409_conflict", status: http.StatusConflict, body: `{"statusCode":409,"name":"invalid_idempotent_request"}`, want: mailworker.ErrUnavailable},
		{name: "409_concurrent", status: http.StatusConflict, body: `{"statusCode":409,"name":"concurrent_idempotent_requests"}`, want: mailworker.ErrUnavailable},
		{name: "500_internal_error", status: http.StatusInternalServerError, body: `{"statusCode":500}`, want: mailworker.ErrUnavailable},
		{name: "503_service_unavailable", status: http.StatusServiceUnavailable, body: `{"statusCode":503}`, want: mailworker.ErrUnavailable},
	}

	handlers := map[string]http.HandlerFunc{
		"/emails/email-123": func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("unexpected retrieve method %s", r.Method)
			}
			_, _ = w.Write([]byte(`{"id":"email-123","message_id":"<m1@example.test>","last_event":"delivered","created_at":"2026-12-22T00:00:00Z","tags":[{"name":"delivery_id","value":"019ff8c0-7248-795e-8260-53bec31e66a1"}]}`))
		},
		"/emails/email-mismatch": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"other-id","last_event":"delivered","tags":[{"name":"delivery_id","value":"019ff8c0-7248-795e-8260-53bec31e66a1"}]}`))
		},
		"/emails/email-oversized": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"email-oversized","last_event":"` + strings.Repeat("a", 32<<10) + `"}`))
		},
		"/emails/email-corrupt": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"truncated`))
		},
	}
	for _, tc := range statusCases {
		handlers["/emails/status-"+tc.name] = func(w http.ResponseWriter, _ *http.Request) {
			if tc.location != "" {
				w.Header().Set("Location", tc.location)
			}
			w.WriteHeader(tc.status)
			if tc.body != "" {
				_, _ = w.Write([]byte(tc.body))
			}
		}
	}

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h, ok := handlers[r.URL.Path]; ok {
			h(w, r)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretMarker, 1000)

	t.Run("delivered_and_verify_delivery", func(t *testing.T) {
		t.Parallel()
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
	})

	t.Run("invalid_replies", func(t *testing.T) {
		t.Parallel()
		if status, err := client.Retrieve(t.Context(), "email-mismatch"); !errors.Is(err, mailworker.ErrInvalidReply) || status.ID != "" {
			t.Fatalf("mismatched retrieve ID = (%+v, %v), want no ID and ErrInvalidReply", status, err)
		}
		if _, err := client.VerifyDelivery(t.Context(), "019ff8c0-7248-795e-8260-53bec31e66a1", "email-mismatch"); !errors.Is(err, mailworker.ErrInvalidReply) {
			t.Fatalf("mismatched response id returned %v, want ErrInvalidReply", err)
		}
		if _, err := client.Retrieve(t.Context(), "email-oversized"); !errors.Is(err, mailworker.ErrInvalidReply) {
			t.Fatalf("oversized retrieve returned %v, want ErrInvalidReply", err)
		}
		if _, err := client.Retrieve(t.Context(), "email-corrupt"); !errors.Is(err, mailworker.ErrInvalidReply) {
			t.Fatalf("corrupt retrieve returned %v, want ErrInvalidReply", err)
		}
	})

	for _, tc := range statusCases {
		t.Run("status_"+tc.name, func(t *testing.T) {
			t.Parallel()
			status, err := client.Retrieve(t.Context(), "status-"+tc.name)
			if status.ID != "" || !errors.Is(err, tc.want) {
				t.Fatalf("Retrieve HTTP %d = (%+v, %v), want %v", tc.status, status, err, tc.want)
			}
			if se, ok := errors.AsType[*mailworker.SendError](err); ok {
				t.Fatalf("Retrieve HTTP %d returned *mailworker.SendError (%v), want sentinel %v", tc.status, se, tc.want)
			}
			if errors.Is(tc.want, mailworker.ErrUnavailable) && (errors.Is(err, mailworker.ErrUnconfirmed) || errors.Is(err, mailworker.ErrConflict)) {
				t.Fatalf("Retrieve HTTP %d returned %v, must not be ErrUnconfirmed or ErrConflict", tc.status, err)
			}
			if strings.Contains(err.Error(), locationCanary) || strings.Contains(err.Error(), secretMarker) {
				t.Fatalf("Retrieve HTTP %d leaked secret or redirect target: %q", tc.status, err.Error())
			}
		})
	}
}

func TestClientTimeoutsAndConfigDefaults(t *testing.T) {
	t.Parallel()
	const secretMarker = "test-secret-marker-value"
	req := sampleProviderRequest("30000000-0000-4000-8000-000000000001")

	stalledSrv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	stalledSrv.StartTLS()
	shortClient := newTestResendClient(t, stalledSrv.URL, writeServerCA(t, stalledSrv), secretMarker, 150)
	if shortClient.IdempotencyWindow() != 22*time.Hour {
		t.Fatalf("unexpected idempotency window %v", shortClient.IdempotencyWindow())
	}

	start := time.Now()
	_, err := sendReq(t, shortClient, req)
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
	yamlContent := "Mail:\n  BaseURL: " + stalledSrv.URL + "\n  AccountID: acct-main\n  APIKeyFile: " + writeKey(t, secretMarker) + "\n  From: Invitations <no-reply@example.test>\n"
	if err := os.WriteFile(yamlPath, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}
	var loaded struct {
		Mail resend.Config `yaml:"Mail"`
	}
	if err := local.Load(yamlPath, &loaded); err != nil {
		t.Fatalf("local.Load with optional mail fields omitted failed: %v", err)
	}
	if loaded.Mail.WorkerLimit() != 2 || loaded.Mail.Timeout() != 5*time.Second {
		t.Fatalf("unexpected defaults: %+v", loaded.Mail)
	}

	closedSrv := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedSrv.StartTLS()
	closedCA := writeServerCA(t, closedSrv)
	closedURL := closedSrv.URL
	closedSrv.Close()
	offlineClient := newTestResendClient(t, closedURL, closedCA, secretMarker, 1000)
	_, err = sendReq(t, offlineClient, req)
	se, ok = errors.AsType[*mailworker.SendError](err)
	if !ok || se.Kind != mailworker.OutcomeUnavailable || !errors.Is(err, mailworker.ErrUnavailable) {
		t.Fatalf("closed server dial error got %v, want OutcomeUnavailable", err)
	}

	var nilClient *resend.Client
	nilClient.CloseIdleConnections()
	(&resend.Client{}).CloseIdleConnections()
	if nilClient.Timeout() != 0 {
		t.Fatalf("nil client timeout = %v, want 0", nilClient.Timeout())
	}
}

func TestResendReplyEvidence(t *testing.T) {
	srv, setHandler := newDispatchTLSServer(t)
	client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), "test-key", 1000)

	for name, body := range map[string]string{
		"id_first_wrong":    `{"id":"other","id":"m1"}`,
		"id_last_wrong":     `{"id":"m1","id":"other"}`,
		"tags_twice":        `{"id":"m1","tags":[],"tags":[{"name":"delivery_id","value":"key"}]}`,
		"value_first_wrong": `{"id":"m1","tags":[{"name":"delivery_id","value":"other","value":"key"}]}`,
		"value_last_wrong":  `{"id":"m1","tags":[{"name":"delivery_id","value":"key","value":"other"}]}`,
		"escaped_duplicate": `{"id":"m1","\u0069d":"m1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			setHandler(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			})
			res, err := sendReq(t, client, sampleProviderRequest("key"))
			if !errors.Is(err, mailworker.ErrInvalidReply) || res.ProviderMessageID != "" {
				t.Errorf("ambiguous POST = (%+v, %v), want no ID and ErrInvalidReply", res, err)
			}
			status, err := client.VerifyDelivery(t.Context(), "key", "m1")
			if !errors.Is(err, mailworker.ErrInvalidReply) || status.ID != "" {
				t.Errorf("ambiguous GET = (%+v, %v), want no ID and ErrInvalidReply", status, err)
			}
		})
	}

	t.Run("additional_fields_and_maximum_id", func(t *testing.T) {
		id := "m+" + strings.Repeat("x", 254)
		setHandler(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"` + id + `","extra":true}`))
				return
			}
			if r.Method != http.MethodGet || r.URL.Path != "/emails/"+id {
				t.Error("unexpected verification request")
			}
			_, _ = w.Write([]byte(`{"id":"` + id + `","object":"email","tags":[{"name":"delivery_id","value":"key","extra":true}]}`))
		})
		res, err := sendReq(t, client, sampleProviderRequest("key"))
		if err != nil || res.ProviderMessageID != id {
			t.Fatalf("extended POST = (%+v, %v)", res, err)
		}
		status, err := client.VerifyDelivery(t.Context(), "key", res.ProviderMessageID)
		if err != nil || status.ID != id {
			t.Fatalf("extended GET = (%+v, %v)", status, err)
		}
	})
}

func TestResendRejectsUnusableMessageIDs(t *testing.T) {
	srv, setHandler := newDispatchTLSServer(t)
	client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), "test-key", 1000)

	for name, id := range map[string]string{
		"dot": ".", "dotdot": "..", "slash": "a/b", "backslash": `a\b`,
		"query": "a?b", "fragment": "a#b", "space": "a b",
		"over_limit": strings.Repeat("x", 255) + "é",
	} {
		t.Run(name, func(t *testing.T) {
			var posts, gets atomic.Int32
			setHandler(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					posts.Add(1)
				} else {
					gets.Add(1)
				}
				_ = json.MarshalWrite(w, map[string]string{"id": id})
			})
			res, err := sendReq(t, client, sampleProviderRequest("key"))
			if !errors.Is(err, mailworker.ErrInvalidReply) || res.ProviderMessageID != "" || posts.Load() != 1 {
				t.Errorf("POST = (%+v, %v), requests=%d, want one attempt without confirmation", res, err, posts.Load())
			}
			if _, err := client.VerifyDelivery(t.Context(), "key", id); !errors.Is(err, mailworker.ErrRejected) || gets.Load() != 0 {
				t.Errorf("VerifyDelivery = %v, GETs=%d, want ErrRejected before GET", err, gets.Load())
			}
		})
	}
}

func TestResendRetrieveAbortIdentityAndInputValidation(t *testing.T) {
	const secretCanary = "resendRetrieveCanary905"

	t.Run("aborted_get_keeps_status_unknown_and_never_sends_post", func(t *testing.T) {
		var getHits, postHits atomic.Int32
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet:
				if r.URL.Path != "/emails/email-1" {
					t.Errorf("unexpected GET path %s", r.URL.Path)
				}
				getHits.Add(1)
				panic(http.ErrAbortHandler)
			default:
				postHits.Add(1)
			}
		}))
		srv.StartTLS()

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)

		status, err := client.Retrieve(t.Context(), "email-1")
		if getHits.Load() != 1 || postHits.Load() != 0 || status.ID != "" || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("aborted Retrieve = (%+v, %v) getHits=%d postHits=%d", status, err, getHits.Load(), postHits.Load())
		}

		verified, err := client.VerifyDelivery(t.Context(), "019ff8c0-7248-795e-8260-53bec31e66a1", "email-1")
		if getHits.Load() != 2 || postHits.Load() != 0 || verified.ID != "" || !errors.Is(err, mailworker.ErrUnavailable) {
			t.Fatalf("aborted VerifyDelivery = (%+v, %v) getHits=%d postHits=%d", verified, err, getHits.Load(), postHits.Load())
		}

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := client.Retrieve(canceledCtx, "email-1"); !errors.Is(err, mailworker.ErrUnavailable) || getHits.Load() != 2 || postHits.Load() != 0 {
			t.Fatalf("pre-canceled Retrieve = %v getHits=%d postHits=%d", err, getHits.Load(), postHits.Load())
		}
	})

	t.Run("control_char_email_id_rejected", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			_, _ = w.Write([]byte(`{"id":"email-dup","last_event":"delivered"}`))
		}))
		srv.StartTLS()

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		if _, err := client.Retrieve(t.Context(), "email\tid"); !errors.Is(err, mailworker.ErrRejected) || hits.Load() != 0 {
			t.Fatalf("control-char emailID = %v hits=%d, want ErrRejected with 0 hits", err, hits.Load())
		}
	})

	t.Run("control_char_idempotency_key_rejected", func(t *testing.T) {
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		srv.StartTLS()

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		for _, tc := range []struct {
			name string
			key  string
		}{
			{name: "crlf", key: "bad\r\nkey"},
			{name: "invalid_utf8", key: "bad\xffkey"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				badReq := sampleProviderRequest("valid-ref")
				badReq.IdempotencyKey = tc.key
				if _, err := client.Prepare(badReq); !errors.Is(err, mailworker.ErrRejected) {
					t.Fatalf("%s IdempotencyKey Prepare = %v, want ErrRejected", tc.name, err)
				}
			})
		}
	})

	t.Run("conflicting_duplicate_delivery_id_tags_rejected", func(t *testing.T) {
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"id":"email-dup","last_event":"delivered","tags":[{"name":"delivery_id","value":"del-1"},{"name":"delivery_id","value":"del-other"}]}`))
		}))
		srv.StartTLS()

		client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
		if _, err := client.VerifyDelivery(t.Context(), "del-1", "email-dup"); !errors.Is(err, mailworker.ErrConflict) {
			t.Fatalf("conflicting duplicate delivery_id tags = %v, want ErrConflict", err)
		}
	})

	for name, body := range map[string]string{
		"empty_tags":          `{"id":"email-empty","last_event":"delivered","tags":[]}`,
		"missing_tags":        `{"id":"email-empty","last_event":"delivered"}`,
		"unrelated_tags_only": `{"id":"email-empty","last_event":"delivered","tags":[{"name":"template","value":"invitation_v1"}]}`,
	} {
		t.Run(name+"_rejected", func(t *testing.T) {
			srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			srv.StartTLS()

			client := newTestResendClient(t, srv.URL, writeServerCA(t, srv), secretCanary, 1000)
			if status, err := client.VerifyDelivery(t.Context(), "del-1", "email-empty"); !errors.Is(err, mailworker.ErrConflict) || status.ID != "" {
				t.Fatalf("%s VerifyDelivery = (%+v, %v), want empty status and ErrConflict", name, status, err)
			}
		})
	}
}
