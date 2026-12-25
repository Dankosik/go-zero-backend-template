// Package resend implements mailworker.Sender over the official Resend Go SDK.
package resend

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/mail"
	"net/url"
	"strconv"
	"strings"
	"time"

	resendapi "github.com/resend/resend-go/v4"

	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	providerName     = "resend"
	defaultBaseURL   = "https://api.resend.com"
	maxResponseBytes = 64 << 10
	maxRetryAfter    = time.Hour
)

var (
	// ErrConfig reports invalid Resend endpoint, sender, timeout, credential, or TLS configuration.
	ErrConfig = errors.New("resend_config")

	errResponseTooLarge = errors.New("resend response exceeded size cap")
)

// Config configures the Resend mail sender adapter.
type Config struct {
	BaseURL              string `json:"BaseURL" yaml:"BaseURL"`
	APIKeyFile           string `json:"APIKeyFile" yaml:"APIKeyFile"`
	CAFile               string `json:"CAFile" yaml:"CAFile"`
	From                 string `json:"From" yaml:"From"`
	ReplyTo              string `json:"ReplyTo" yaml:"ReplyTo"`
	RequestTimeoutMillis int64  `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

// String redacts secret paths when formatted.
func (Config) String() string { return "[redacted]" }

// GoString redacts secret paths when formatted with %#v.
func (Config) GoString() string { return "resend.Config{[redacted]}" }

// LogValue redacts secret paths in structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Timeout returns the effective HTTP request timeout.
func (c Config) Timeout() time.Duration {
	return cmp.Or(time.Duration(c.RequestTimeoutMillis)*time.Millisecond, mailworker.DefaultSendTimeout)
}

// Client sends transactional emails through Resend using Idempotency-Key deduplication.
type Client struct {
	sdk       *resendapi.Client
	transport *http.Transport
	from      string
	replyTo   string
	timeout   time.Duration
}

// String redacts credentials when formatted.
func (Client) String() string { return "[redacted]" }

// GoString redacts credentials when formatted with %#v.
func (Client) GoString() string { return "resend.Client{[redacted]}" }

// LogValue redacts credentials in structured logs.
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New validates cfg and constructs a hardened Resend Sender client.
func New(cfg Config) (*Client, error) {
	baseURL, err := parseBaseURL(cmp.Or(cfg.BaseURL, defaultBaseURL))
	if err != nil {
		return nil, ErrConfig
	}
	if !validSender(cfg.From) || (cfg.ReplyTo != "" && !validSender(cfg.ReplyTo)) {
		return nil, ErrConfig
	}
	timeout, ok := mailworker.ResolveSendTimeoutMillis(cfg.RequestTimeoutMillis)
	if !ok {
		return nil, ErrConfig
	}
	apiKey, err := secretfile.Read(cfg.APIKeyFile)
	if err != nil || !strict.CleanText(apiKey) {
		return nil, ErrConfig
	}
	roots, err := tlsroots.Load(cmp.Or(cfg.CAFile, "system"))
	if err != nil {
		return nil, ErrConfig
	}
	baseTransport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   min(timeout, 5*time.Second),
		ResponseHeaderTimeout: timeout,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
	}
	httpClient := &http.Client{
		Transport:     &hardenedTransport{base: baseTransport, maxBytes: maxResponseBytes},
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	sdk := resendapi.NewCustomClient(httpClient, apiKey)
	sdk.BaseURL = baseURL
	return &Client{
		sdk:       sdk,
		transport: baseTransport,
		from:      cfg.From,
		replyTo:   cfg.ReplyTo,
		timeout:   timeout,
	}, nil
}

// Timeout returns the configured per-request timeout.
func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

// CloseIdleConnections releases idle HTTP connections held by the underlying transport.
func (c *Client) CloseIdleConnections() {
	if c != nil && c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

// Send submits msg to Resend with DeliveryID as the Idempotency-Key.
func (c *Client) Send(ctx context.Context, msg mailworker.Message) (mailworker.Receipt, error) {
	if c == nil || c.sdk == nil || !strict.CleanBounded(msg.DeliveryID, 256) || !strict.ValidBareEmail(msg.To) {
		return mailworker.Receipt{}, mailworker.ErrPermanent
	}
	from := cmp.Or(msg.From, c.from)
	replyTo := cmp.Or(msg.ReplyTo, c.replyTo)
	if !validSender(from) || (replyTo != "" && !validSender(replyTo)) {
		return mailworker.Receipt{}, mailworker.ErrPermanent
	}
	tags := []resendapi.Tag{{Name: "delivery_id", Value: msg.DeliveryID}}
	if msg.TemplateName != "" {
		tpl := msg.TemplateName
		if msg.TemplateVersion > 0 {
			tpl = fmt.Sprintf("%s_v%d", msg.TemplateName, msg.TemplateVersion)
		}
		tags = append(tags, resendapi.Tag{Name: "template", Value: tpl})
	}
	params := &resendapi.SendEmailRequest{
		From:    from,
		To:      []string{msg.To},
		ReplyTo: replyTo,
		Subject: msg.Subject,
		Text:    msg.Text,
		Html:    msg.HTML,
		Headers: map[string]string{"X-Entity-Ref-ID": msg.DeliveryID},
		Tags:    tags,
	}
	sent, err := c.sdk.Emails.SendWithOptions(ctx, params, &resendapi.SendEmailOptions{IdempotencyKey: msg.DeliveryID})
	if err != nil {
		return mailworker.Receipt{}, classifyError(ctx, err)
	}
	if sent == nil || !strict.CleanBounded(sent.Id, 256) {
		return mailworker.Receipt{}, mailworker.ErrRetryable
	}
	return mailworker.Receipt{Provider: providerName, MessageID: sent.Id}, nil
}

type hardenedTransport struct {
	base     *http.Transport
	maxBytes int64
}

func (t *hardenedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	// Clear GetBody so net/http.Transport never implicitly replays POST requests
	// carrying Idempotency-Key on stale keep-alive resets; River owns all retries.
	clone.GetBody = nil
	resp, err := t.base.RoundTrip(clone)
	if err != nil {
		return nil, err
	}
	resp.Body = &limitedBody{ReadCloser: resp.Body, rem: t.maxBytes}
	return resp, nil
}

type limitedBody struct {
	io.ReadCloser
	rem int64
}

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.rem < 0 {
		return 0, errResponseTooLarge
	}
	if int64(len(p)) > b.rem+1 {
		p = p[:b.rem+1]
	}
	n, err := b.ReadCloser.Read(p)
	b.rem -= int64(n)
	if b.rem < 0 {
		return max(0, n+int(b.rem)), errResponseTooLarge
	}
	return n, err
}

func classifyError(ctx context.Context, err error) error {
	if rl, ok := errors.AsType[*resendapi.RateLimitError](err); ok {
		return &mailworker.RateLimitError{RetryAfter: parseRetryAfter(rl.RetryAfter)}
	}
	if apiErr, ok := errors.AsType[*resendapi.ResendError](err); ok {
		if apiErr.StatusCode == http.StatusTooManyRequests {
			return &mailworker.RateLimitError{}
		}
		if apiErr.StatusCode == http.StatusRequestTimeout ||
			(apiErr.StatusCode == http.StatusConflict && apiErr.Name == "concurrent_idempotent_requests") {
			return mailworker.ErrRetryable
		}
		if apiErr.StatusCode >= http.StatusBadRequest && apiErr.StatusCode < http.StatusInternalServerError {
			return mailworker.ErrPermanent
		}
		return mailworker.ErrRetryable
	}
	if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return mailworker.ErrRetryable
}

func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.Atoi(raw); err == nil {
		if secs <= 0 {
			return 0
		}
		return min(time.Duration(secs)*time.Second, maxRetryAfter)
	}
	if when, err := http.ParseTime(raw); err == nil {
		if d := time.Until(when); d > 0 {
			return min(d, maxRetryAfter)
		}
	}
	return 0
}

func parseBaseURL(raw string) (*url.URL, error) {
	if raw == "" || !strict.CleanText(raw) {
		return nil, ErrConfig
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, ErrConfig
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/"
	return u, nil
}

func validSender(raw string) bool {
	if raw == "" || !strict.CleanText(raw) {
		return false
	}
	addr, err := mail.ParseAddress(raw)
	return err == nil && addr.Address != ""
}
