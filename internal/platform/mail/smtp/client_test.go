package smtp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	netmail "net/mail"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/smtp"
	"example.com/backend/internal/platform/mail/smtp/smtptest"
)

func TestConfigValidationAndRedaction(t *testing.T) {
	srv := smtptest.Start(t, smtptest.STARTTLS, "")
	passPath := filepath.Join(t.TempDir(), "smtp.pass")
	const passSecret = "smtp_pass_canary_4422"
	if err := os.WriteFile(passPath, []byte(passSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	valid := smtp.Config{
		Host:                 "127.0.0.1",
		Port:                 srv.Port,
		Username:             "mailer",
		PasswordFile:         passPath,
		CAFile:               srv.CAFile,
		From:                 "Team <no-reply@example.test>",
		ReplyTo:              "support@example.test",
		RequestTimeoutMillis: 2000,
	}
	client, err := smtp.New(valid)
	if err != nil {
		t.Fatalf("New(valid) = %v", err)
	}
	relay := valid
	relay.Host = "unix-relay.internal"
	if _, err := smtp.New(relay); err != nil {
		t.Fatal(err)
	}
	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, nil)).Info("cfg", "cfg", valid, "client", client)
	formatted := fmt.Sprintf("%v %+v %#v %v %+v %#v %s", valid, valid, valid, client, client, client, logBuf.String())
	if strings.Contains(formatted, passSecret) || strings.Contains(formatted, passPath) {
		t.Fatalf("secret leaked in formatted output: %s", formatted)
	}

	cases := []struct {
		name   string
		mutate func(*smtp.Config)
	}{
		{"empty_host", func(c *smtp.Config) { c.Host = "" }},
		{"control_in_host", func(c *smtp.Config) { c.Host = "smtp\x00.test" }},
		{"unix_socket_rejected", func(c *smtp.Config) { c.Host = "unix:///tmp/mail.sock" }},
		{"port_out_of_range", func(c *smtp.Config) { c.Port = 70000 }},
		{"username_without_password", func(c *smtp.Config) { c.PasswordFile = "" }},
		{"password_without_username", func(c *smtp.Config) { c.Username = "" }},
		{"invalid_from", func(c *smtp.Config) { c.From = "not-valid" }},
		{"crlf_reply_to", func(c *smtp.Config) { c.ReplyTo = "a@b.test\r\nBcc: evil@x.test" }},
		{"timeout_too_small", func(c *smtp.Config) { c.RequestTimeoutMillis = 50 }},
		{"timeout_too_large", func(c *smtp.Config) { c.RequestTimeoutMillis = 9000 }},
		{"missing_ca", func(c *smtp.Config) { c.CAFile = filepath.Join(t.TempDir(), "missing.crt") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if _, err := smtp.New(cfg); !errors.Is(err, smtp.ErrConfig) {
				t.Fatalf("New(%s) = %v, want smtp.ErrConfig", tc.name, err)
			}
		})
	}
}

func TestSendSTARTTLSImplicitTLSNoDowngradeAndErrors(t *testing.T) {
	sample := mail.Message{
		DeliveryID:      "019ff8c0-7248-795e-8260-53bec31e66a1",
		To:              "alice@example.test",
		Subject:         "Welcome aboard",
		Text:            "Plain hello",
		HTML:            "<p>HTML hello</p>",
		TemplateName:    "invitation",
		TemplateVersion: 1,
	}

	t.Run("starttls_sends_mime_plain_and_html", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.STARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.Port,
			CAFile:               srv.CAFile,
			From:                 "Team <no-reply@example.test>",
			ReplyTo:              "support@example.test",
			RequestTimeoutMillis: 3000,
		})
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := client.Send(t.Context(), sample)
		if err != nil {
			t.Fatalf("Send(STARTTLS) = %v", err)
		}
		if receipt.Provider != "smtp" || receipt.MessageID != sample.DeliveryID+"@example.test" {
			t.Fatalf("unexpected receipt: %+v", receipt)
		}
		received := srv.Messages()
		if len(received) != 1 {
			t.Fatalf("received %d messages, want 1", len(received))
		}
		raw := received[0]
		for _, want := range []string{"Subject: Welcome aboard", "Plain hello", "<p>HTML hello</p>", "X-Entity-Ref-ID: " + sample.DeliveryID} {
			if !strings.Contains(raw, want) {
				t.Fatalf("MIME body missing %q:\n%s", want, raw)
			}
		}
		assertMIMEAddresses(t, raw, map[string]netmail.Address{
			"From":     {Name: "Team", Address: "no-reply@example.test"},
			"Reply-To": {Address: "support@example.test"},
			"To":       {Address: "alice@example.test"},
		})
	})

	t.Run("cancel_while_waiting_for_acceptance", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.STARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host: "127.0.0.1", Port: srv.Port, CAFile: srv.CAFile, From: "sender@example.test",
		})
		if err != nil {
			t.Fatal(err)
		}
		received := srv.HoldNextReply()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := client.Send(ctx, sample)
			done <- err
		}()
		select {
		case <-received:
		case err := <-done:
			t.Fatalf("send ended before DATA: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("server did not receive DATA")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled send returned %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("canceled send still waiting for DATA reply")
		}
	})

	t.Run("acceptance_survives_disconnect", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.CloseAfterAcceptance, "")
		client, err := smtp.New(smtp.Config{
			Host: "127.0.0.1", Port: srv.Port, CAFile: srv.CAFile, From: "sender@example.test", ImplicitTLS: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		srv.DropNextReply()
		if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("unconfirmed DATA returned %v", err)
		}
		receipt, err := client.Send(t.Context(), sample)
		if err != nil || !receipt.Valid() || len(srv.Messages()) != 2 {
			t.Fatalf("accepted DATA returned %+v, %v", receipt, err)
		}
		longID := sample
		longID.DeliveryID = strings.Repeat("x", 256)
		if _, err := client.Send(t.Context(), longID); !errors.Is(err, mail.ErrPermanent) || len(srv.Messages()) != 2 {
			t.Fatalf("oversize message ID reached transport or returned %v", err)
		}
	})

	t.Run("implicit_tls_sends_over_tls", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.ImplicitTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.Port,
			CAFile:               srv.CAFile,
			From:                 "Team <no-reply@example.test>",
			ImplicitTLS:          true,
			RequestTimeoutMillis: 3000,
		})
		if err != nil {
			t.Fatal(err)
		}
		msg := sample
		msg.From = "Sender Name <sender@other.example.test>"
		msg.ReplyTo = "Reply Name <reply@other.example.test>"
		receipt, err := client.Send(t.Context(), msg)
		if err != nil {
			t.Fatalf("Send(ImplicitTLS) = %v", err)
		}
		if receipt.MessageID != msg.DeliveryID+"@other.example.test" {
			t.Fatalf("MessageID = %q, want the override sender domain", receipt.MessageID)
		}
		received := srv.Messages()
		if len(received) != 1 {
			t.Fatalf("received %d messages, want 1", len(received))
		}
		assertMIMEAddresses(t, received[0], map[string]netmail.Address{
			"From":     {Name: "Sender Name", Address: "sender@other.example.test"},
			"Reply-To": {Name: "Reply Name", Address: "reply@other.example.test"},
		})
	})

	t.Run("plaintext_server_refused_without_downgrade", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.PlaintextOnly, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.Port,
			CAFile:               srv.CAFile,
			From:                 "Team <no-reply@example.test>",
			RequestTimeoutMillis: 2000,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("Send(plaintext) = %v, want ErrRetryable", err)
		}
		received := srv.Messages()
		if len(received) != 0 {
			t.Fatalf("plaintext server received %d messages, want 0", len(received))
		}
	})

	t.Run("crlf_subject_rejected_permanently", func(t *testing.T) {
		srv := smtptest.Start(t, smtptest.STARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:   "127.0.0.1",
			Port:   srv.Port,
			CAFile: srv.CAFile,
			From:   "Team <no-reply@example.test>",
		})
		if err != nil {
			t.Fatal(err)
		}
		bad := sample
		bad.Subject = "Hello\r\nBcc: evil@example.test"
		if _, err := client.Send(t.Context(), bad); !errors.Is(err, mail.ErrPermanent) {
			t.Fatalf("Send(CRLF subject) = %v, want ErrPermanent", err)
		}
	})

	t.Run("smtp_5xx_permanent_and_4xx_retryable", func(t *testing.T) {
		for _, tc := range []struct {
			code string
			want error
		}{
			{"550 5.1.1 user unknown", mail.ErrPermanent},
			{"451 4.7.1 try again later", mail.ErrRetryable},
		} {
			srv := smtptest.Start(t, smtptest.STARTTLS, tc.code)
			client, err := smtp.New(smtp.Config{
				Host:                 "127.0.0.1",
				Port:                 srv.Port,
				CAFile:               srv.CAFile,
				From:                 "Team <no-reply@example.test>",
				RequestTimeoutMillis: 2000,
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Send(t.Context(), sample); !errors.Is(err, tc.want) {
				t.Fatalf("Send(%q) = %v, want %v", tc.code, err, tc.want)
			}
		}
	})
}

func assertMIMEAddresses(t *testing.T, raw string, want map[string]netmail.Address) {
	t.Helper()
	message, err := netmail.ReadMessage(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	for name, address := range want {
		got, err := netmail.ParseAddress(message.Header.Get(name))
		if err != nil || *got != address {
			t.Errorf("%s header = %v, %v, want %v", name, got, err, address)
		}
	}
}
