package smtp_test

import (
	"bufio"
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	netmail "net/mail"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/mail/smtp"
)

type smtpServerMode int

const (
	modeSTARTTLS smtpServerMode = iota
	modeImplicitTLS
	modePlaintextOnly
)

type testSMTPServer struct {
	addr     string
	port     int
	caPath   string
	rcptCode string
	mu       sync.Mutex
	received []string
}

func startTestSMTPServer(t *testing.T, mode smtpServerMode, rcptCode string) *testSMTPServer {
	t.Helper()
	cert, caPEM := generateLocalCert(t)
	caPath := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}

	var (
		ln  net.Listener
		err error
	)
	if mode == modeImplicitTLS {
		ln, err = tls.Listen("tcp", "127.0.0.1:0", tlsCfg)
	} else {
		ln, err = net.Listen("tcp", "127.0.0.1:0")
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("unexpected addr %T", ln.Addr())
	}
	s := &testSMTPServer{addr: ln.Addr().String(), port: tcpAddr.Port, caPath: caPath, rcptCode: rcptCode}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(conn, mode, tlsCfg)
		}
	}()
	return s
}

func (s *testSMTPServer) serve(conn net.Conn, mode smtpServerMode, tlsCfg *tls.Config) {
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	writeLine := func(line string) bool {
		if _, err := rw.WriteString(line + "\r\n"); err != nil {
			return false
		}
		return rw.Flush() == nil
	}
	if !writeLine("220 localhost ESMTP ready") {
		return
	}
	for {
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		cmd := strings.TrimSpace(line)
		upper := strings.ToUpper(cmd)
		switch {
		case strings.HasPrefix(upper, "EHLO"):
			if mode == modeSTARTTLS {
				if !writeLine("250-localhost") || !writeLine("250 STARTTLS") {
					return
				}
			} else {
				if !writeLine("250-localhost") || !writeLine("250 SIZE 1048576") {
					return
				}
			}
		case upper == "STARTTLS":
			if mode != modeSTARTTLS {
				_ = writeLine("502 not supported")
				return
			}
			if !writeLine("220 Ready to start TLS") {
				return
			}
			tlsConn := tls.Server(conn, tlsCfg)
			if err := tlsConn.Handshake(); err != nil {
				return
			}
			conn = tlsConn
			rw = bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
		case strings.HasPrefix(upper, "MAIL FROM:"):
			if !writeLine("250 OK") {
				return
			}
		case strings.HasPrefix(upper, "RCPT TO:"):
			if s.rcptCode != "" {
				_ = writeLine(s.rcptCode)
				continue
			}
			if !writeLine("250 OK") {
				return
			}
		case upper == "DATA":
			if !writeLine("354 End data with <CR><LF>.<CR><LF>") {
				return
			}
			var body strings.Builder
			for {
				dl, err := rw.ReadString('\n')
				if err != nil {
					return
				}
				if strings.TrimRight(dl, "\r\n") == "." {
					break
				}
				body.WriteString(dl)
			}
			s.mu.Lock()
			s.received = append(s.received, body.String())
			s.mu.Unlock()
			if !writeLine("250 Queued") {
				return
			}
		case upper == "RSET" || upper == "NOOP":
			if !writeLine("250 OK") {
				return
			}
		case upper == "QUIT":
			_ = writeLine("221 Bye")
			return
		default:
			if !writeLine("250 OK") {
				return
			}
		}
	}
}

func generateLocalCert(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert, certPEM
}

func TestConfigValidationAndRedaction(t *testing.T) {
	srv := startTestSMTPServer(t, modeSTARTTLS, "")
	passPath := filepath.Join(t.TempDir(), "smtp.pass")
	const passSecret = "smtp_pass_canary_4422"
	if err := os.WriteFile(passPath, []byte(passSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	valid := smtp.Config{
		Host:                 "127.0.0.1",
		Port:                 srv.port,
		Username:             "mailer",
		PasswordFile:         passPath,
		CAFile:               srv.caPath,
		From:                 "Team <no-reply@example.test>",
		ReplyTo:              "support@example.test",
		RequestTimeoutMillis: 2000,
	}
	client, err := smtp.New(valid)
	if err != nil {
		t.Fatalf("New(valid) = %v", err)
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
		srv := startTestSMTPServer(t, modeSTARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.port,
			CAFile:               srv.caPath,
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
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if len(srv.received) != 1 {
			t.Fatalf("received %d messages, want 1", len(srv.received))
		}
		raw := srv.received[0]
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

	t.Run("implicit_tls_sends_over_tls", func(t *testing.T) {
		srv := startTestSMTPServer(t, modeImplicitTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.port,
			CAFile:               srv.caPath,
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
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if len(srv.received) != 1 {
			t.Fatalf("received %d messages, want 1", len(srv.received))
		}
		assertMIMEAddresses(t, srv.received[0], map[string]netmail.Address{
			"From":     {Name: "Sender Name", Address: "sender@other.example.test"},
			"Reply-To": {Name: "Reply Name", Address: "reply@other.example.test"},
		})
	})

	t.Run("plaintext_server_refused_without_downgrade", func(t *testing.T) {
		srv := startTestSMTPServer(t, modePlaintextOnly, "")
		client, err := smtp.New(smtp.Config{
			Host:                 "127.0.0.1",
			Port:                 srv.port,
			CAFile:               srv.caPath,
			From:                 "Team <no-reply@example.test>",
			RequestTimeoutMillis: 2000,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Send(t.Context(), sample); !errors.Is(err, mail.ErrRetryable) {
			t.Fatalf("Send(plaintext) = %v, want ErrRetryable", err)
		}
		srv.mu.Lock()
		defer srv.mu.Unlock()
		if len(srv.received) != 0 {
			t.Fatalf("plaintext server received %d messages, want 0", len(srv.received))
		}
	})

	t.Run("crlf_subject_rejected_permanently", func(t *testing.T) {
		srv := startTestSMTPServer(t, modeSTARTTLS, "")
		client, err := smtp.New(smtp.Config{
			Host:   "127.0.0.1",
			Port:   srv.port,
			CAFile: srv.caPath,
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
			srv := startTestSMTPServer(t, modeSTARTTLS, tc.code)
			client, err := smtp.New(smtp.Config{
				Host:                 "127.0.0.1",
				Port:                 srv.port,
				CAFile:               srv.caPath,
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
