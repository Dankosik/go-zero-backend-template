package resend_test

import (
	"bytes"
	"encoding/json/v2"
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

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/resend"
)

func newTestServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, resend.Config, string) {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	keyPath := filepath.Join(dir, "api.key")
	const apiKey = "re_secret_canary_9911"
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, []byte(apiKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return srv, resend.Config{
		BaseURL:              srv.URL,
		APIKeyFile:           keyPath,
		CAFile:               caPath,
		From:                 "Team <no-reply@example.test>",
		ReplyTo:              "support@example.test",
		RequestTimeoutMillis: 2000,
	}, apiKey
}

func TestConfigValidationAndRedaction(t *testing.T) {
	_, valid, apiKey := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	client, err := resend.New(valid)
	if err != nil {
		t.Fatalf("New(valid) = %v", err)
	}
	defer client.CloseIdleConnections()

	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("cfg", "cfg", valid, "client", client)
	formatted := fmt.Sprintf("%v %+v %#v %v %+v %#v %s", valid, valid, valid, client, client, client, logBuf.String())
	if strings.Contains(formatted, apiKey) || strings.Contains(formatted, valid.APIKeyFile) {
		t.Fatalf("secret leaked in formatted output: %s", formatted)
	}
	logBuf.Reset()
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(previousLogger) })

	sysCfg := valid
	sysCfg.BaseURL = ""
	sysCfg.CAFile = ""
	if c, err := resend.New(sysCfg); err != nil {
		t.Fatalf("New(default BaseURL/CAFile) = %v", err)
	} else {
		c.CloseIdleConnections()
	}
	if logBuf.Len() != 0 {
		t.Fatalf("New emitted diagnostics for a valid config: %s", &logBuf)
	}

	cases := []struct {
		name   string
		mutate func(*resend.Config)
	}{
		{"http_base_url", func(c *resend.Config) { c.BaseURL = "http://127.0.0.1:8080" }},
		{"base_url_with_query", func(c *resend.Config) { c.BaseURL += "?x=1" }},
		{"base_url_with_userinfo", func(c *resend.Config) { c.BaseURL = "https://user:re_url_canary@api.resend.com" }},
		{"missing_api_key_file", func(c *resend.Config) { c.APIKeyFile = filepath.Join(t.TempDir(), "missing") }},
		{"invalid_from", func(c *resend.Config) { c.From = "not-an-email" }},
		{"invalid_reply_to", func(c *resend.Config) { c.ReplyTo = "bad\r\nheader" }},
		{"timeout_too_low", func(c *resend.Config) { c.RequestTimeoutMillis = 50 }},
		{"timeout_too_high", func(c *resend.Config) { c.RequestTimeoutMillis = 10000 }},
		{"timeout_overflow", func(c *resend.Config) { c.RequestTimeoutMillis = 18_446_744_074_710 }},
		{"missing_ca_file", func(c *resend.Config) { c.CAFile = filepath.Join(t.TempDir(), "missing.crt") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logBuf.Reset()
			cfg := valid
			tc.mutate(&cfg)
			if client, err := resend.New(cfg); client != nil || !errors.Is(err, resend.ErrConfig) {
				t.Fatalf("New(%s) = %v, want resend.ErrConfig", tc.name, err)
			}
			for _, canary := range []string{apiKey, cfg.APIKeyFile, cfg.CAFile, cfg.From, cfg.ReplyTo, "re_url_canary"} {
				if strings.Contains(logBuf.String(), canary) {
					t.Fatal("constructor failure diagnostic leaked a config value")
				}
			}
			var entry map[string]string
			if err := json.Unmarshal(logBuf.Bytes(), &entry); err != nil {
				t.Fatalf("wanted one JSON diagnostic: %v", err)
			}
			if len(entry) != 5 || entry["level"] != "ERROR" || entry["msg"] != "mail sender configuration failed" ||
				entry["provider"] != "resend" || entry["reason"] != "resend_config" || entry["time"] == "" {
				t.Fatalf("unexpected constructor failure diagnostic: %v", entry)
			}
		})
	}
}

func TestSendSuccessHeadersTagsAndErrors(t *testing.T) {
	sample := mail.Message{
		DeliveryID:      "019ff8c0-7248-795e-8260-53bec31e66a1",
		To:              "alice@example.test",
		Subject:         "Welcome",
		Text:            "Hello Alice",
		HTML:            "<p>Hello Alice</p>",
		TemplateName:    "invitation",
		TemplateVersion: 1,
	}

	t.Run("invalid_message", func(t *testing.T) {
		_, cfg, _ := newTestServer(t, func(http.ResponseWriter, *http.Request) {
			t.Error("invalid message reached provider")
		})
		client, err := resend.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()
		for name, invalidate := range map[string]func(*mail.Message){
			"subject":   func(m *mail.Message) { m.Subject = "Hello\r\nBcc: other@example.test" },
			"recipient": func(m *mail.Message) { m.To = "invalid" },
			"delivery":  func(m *mail.Message) { m.DeliveryID = "" },
		} {
			msg := sample
			invalidate(&msg)
			if _, err := client.Send(t.Context(), msg); !errors.Is(err, mail.ErrPermanent) {
				t.Errorf("invalid %s returned %v", name, err)
			}
		}
	})

	t.Run("success_with_idempotency_key_and_tags", func(t *testing.T) {
		var gotAuth, gotIdem, gotPath string
		var gotBody struct {
			From    string   `json:"from"`
			To      []string `json:"to"`
			ReplyTo string   `json:"reply_to"`
			Tags    []struct {
				Name  string `json:"name"`
				Value string `json:"value"`
			} `json:"tags"`
		}
		_, cfg, apiKey := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			gotPath = r.URL.Path
			gotAuth = r.Header.Get("Authorization")
			gotIdem = r.Header.Get("Idempotency-Key")
			if err := json.UnmarshalRead(r.Body, &gotBody); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"re_msg_42"}`))
		})
		client, err := resend.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()

		receipt, err := client.Send(t.Context(), sample)
		if err != nil {
			t.Fatalf("Send() = %v", err)
		}
		if receipt.Provider != "resend" || receipt.MessageID != "re_msg_42" {
			t.Fatalf("receipt = %+v, want resend/re_msg_42", receipt)
		}
		if gotPath != "/emails" || gotAuth != "Bearer "+apiKey || gotIdem != sample.DeliveryID {
			t.Fatalf("path=%q auth=%q idem=%q", gotPath, gotAuth, gotIdem)
		}
		if gotBody.From != cfg.From || gotBody.ReplyTo != cfg.ReplyTo || len(gotBody.To) != 1 || gotBody.To[0] != sample.To {
			t.Fatalf("unexpected payload: %+v", gotBody)
		}
		if len(gotBody.Tags) != 2 || gotBody.Tags[0].Name != "delivery_id" || gotBody.Tags[0].Value != sample.DeliveryID ||
			gotBody.Tags[1].Name != "template" || gotBody.Tags[1].Value != "invitation_v1" {
			t.Fatalf("unexpected tags: %+v", gotBody.Tags)
		}
	})

	for _, tc := range []struct {
		header string
		want   time.Duration
	}{{"4", 4 * time.Second}, {"9223372037", time.Hour}} {
		t.Run("rate_limit_429_"+tc.header, func(t *testing.T) {
			_, cfg, _ := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", tc.header)
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"name":"rate_limit_exceeded","message":"slow down"}`))
			})
			client, err := resend.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer client.CloseIdleConnections()

			_, err = client.Send(t.Context(), sample)
			rl, ok := errors.AsType[*mail.RateLimitError](err)
			if !ok || !errors.Is(err, mail.ErrRateLimited) || rl.RetryAfter != tc.want {
				t.Fatalf("Send(429) = %+v, want delay %v", rl, tc.want)
			}
		})
	}

	t.Run("status_and_hardening_mappings", func(t *testing.T) {
		cases := []struct {
			name    string
			handler http.HandlerFunc
			wantErr error
		}{
			{
				name: "422_permanent",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnprocessableEntity)
					_, _ = w.Write([]byte(`{"name":"validation_error","message":"bad domain"}`))
				},
				wantErr: mail.ErrPermanent,
			},
			{
				name: "409_concurrent_idempotent_retryable",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`{"name":"concurrent_idempotent_requests","message":"in flight"}`))
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "502_retryable",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusBadGateway)
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "redirect_refused_retryable",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Location", "https://evil.example/steal")
					w.WriteHeader(http.StatusTemporaryRedirect)
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "oversized_response_rejected",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"padding":"` + strings.Repeat("a", 70<<10) + `","id":"re_msg_42"}`))
				},
				wantErr: mail.ErrRetryable,
			},
			{
				name: "empty_message_id_rejected",
				handler: func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"id":""}`))
				},
				wantErr: mail.ErrRetryable,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, cfg, _ := newTestServer(t, tc.handler)
				client, err := resend.New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer client.CloseIdleConnections()
				if _, err := client.Send(t.Context(), sample); !errors.Is(err, tc.wantErr) {
					t.Fatalf("Send(%s) = %v, want %v", tc.name, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("dropped_connection_does_not_secretly_retry_post", func(t *testing.T) {
		var hits atomic.Int32
		_, cfg, _ := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusInternalServerError)
		})
		client, err := resend.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.CloseIdleConnections()

		if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("Send(dropped) = %v, want ErrRetryable", err)
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("server received %d POST attempts on dropped connection, want 1", got)
		}
	})
}
