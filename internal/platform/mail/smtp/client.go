// Package smtp implements mailworker.Sender over mandatory-TLS SMTP via go-mail.
package smtp

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/mail"
	"strings"
	"time"

	gomail "github.com/wneessen/go-mail"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	providerName        = "smtp"
	defaultSTARTTLSPort = 587
	defaultImplicitPort = 465
	defaultTimeout      = 5 * time.Second
	minTimeoutMillis    = 100
	maxTimeoutMillis    = 7000
)

// Config configures the mandatory-TLS SMTP mail sender adapter.
type Config struct {
	Host                 string `json:"Host" yaml:"Host"`
	Port                 int    `json:"Port" yaml:"Port"`
	Username             string `json:"Username" yaml:"Username"`
	PasswordFile         string `json:"PasswordFile" yaml:"PasswordFile"`
	CAFile               string `json:"CAFile" yaml:"CAFile"`
	From                 string `json:"From" yaml:"From"`
	ReplyTo              string `json:"ReplyTo" yaml:"ReplyTo"`
	ImplicitTLS          bool   `json:"ImplicitTLS" yaml:"ImplicitTLS"`
	RequestTimeoutMillis int64  `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
}

// String redacts credentials and paths when formatted.
func (Config) String() string { return "[redacted]" }

// GoString redacts credentials and paths when formatted with %#v.
func (Config) GoString() string { return "smtp.Config{[redacted]}" }

// LogValue redacts credentials and paths in structured logs.
func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// Timeout returns the effective per-send timeout.
func (c Config) Timeout() time.Duration {
	return cmp.Or(time.Duration(c.RequestTimeoutMillis)*time.Millisecond, defaultTimeout)
}

// Client sends MIME transactional emails over TLS 1.2+ SMTP without plaintext downgrade.
type Client struct {
	client  *gomail.Client
	from    string
	replyTo string
	domain  string
	timeout time.Duration
}

// String redacts SMTP credentials when formatted.
func (Client) String() string { return "[redacted]" }

// GoString redacts SMTP credentials when formatted with %#v.
func (Client) GoString() string { return "smtp.Client{[redacted]}" }

// LogValue redacts SMTP credentials in structured logs.
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

// New validates cfg and constructs a mandatory-TLS SMTP Sender client.
func New(cfg Config) (*Client, error) {
	if !validHost(cfg.Host) {
		return nil, jobs.ErrConfig
	}
	defaultPort := defaultSTARTTLSPort
	if cfg.ImplicitTLS {
		defaultPort = defaultImplicitPort
	}
	port := cmp.Or(cfg.Port, defaultPort)
	if port < 1 || port > 65535 {
		return nil, jobs.ErrConfig
	}
	if (cfg.Username == "") != (cfg.PasswordFile == "") {
		return nil, jobs.ErrConfig
	}
	if cfg.Username != "" && !strict.CleanText(cfg.Username) {
		return nil, jobs.ErrConfig
	}
	domain, ok := senderDomain(cfg.From)
	if !ok || (cfg.ReplyTo != "" && !validSender(cfg.ReplyTo)) {
		return nil, jobs.ErrConfig
	}
	if cfg.RequestTimeoutMillis != 0 && (cfg.RequestTimeoutMillis < minTimeoutMillis || cfg.RequestTimeoutMillis > maxTimeoutMillis) {
		return nil, jobs.ErrConfig
	}
	roots, err := tlsroots.Load(cmp.Or(cfg.CAFile, "system"))
	if err != nil {
		return nil, jobs.ErrConfig
	}
	timeout := cfg.Timeout()
	opts := []gomail.Option{
		gomail.WithPort(port),
		gomail.WithTimeout(timeout),
		gomail.WithTLSConfig(&tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: cfg.Host,
			RootCAs:    roots,
		}),
	}
	if cfg.ImplicitTLS {
		opts = append(opts, gomail.WithSSL())
	} else {
		opts = append(opts, gomail.WithTLSPolicy(gomail.TLSMandatory))
	}
	if cfg.Username != "" {
		pass, err := secretfile.Read(cfg.PasswordFile)
		if err != nil || !strict.CleanText(pass) {
			return nil, jobs.ErrConfig
		}
		opts = append(opts,
			gomail.WithSMTPAuth(gomail.SMTPAuthAutoDiscover),
			gomail.WithUsername(cfg.Username),
			gomail.WithPassword(pass),
		)
	}
	mc, err := gomail.NewClient(cfg.Host, opts...)
	if err != nil {
		return nil, jobs.ErrConfig
	}
	return &Client{
		client:  mc,
		from:    cfg.From,
		replyTo: cfg.ReplyTo,
		domain:  domain,
		timeout: timeout,
	}, nil
}

// Timeout returns the configured per-send timeout.
func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

// Send formats msg as a plain+HTML MIME email and transmits it over mandatory TLS.
func (c *Client) Send(ctx context.Context, msg mailworker.Message) (mailworker.Receipt, error) {
	if c == nil || c.client == nil {
		return mailworker.Receipt{}, mailworker.ErrPermanent
	}
	m, msgID, err := c.buildMIME(msg)
	if err != nil {
		return mailworker.Receipt{}, mailworker.ErrPermanent
	}
	if err := c.client.DialAndSendWithContext(ctx, m); err != nil {
		return mailworker.Receipt{}, classifyError(ctx, err)
	}
	return mailworker.Receipt{Provider: providerName, MessageID: msgID}, nil
}

func (c *Client) buildMIME(msg mailworker.Message) (*gomail.Msg, string, error) {
	if !strict.CleanBounded(msg.DeliveryID, 256) || strings.ContainsAny(msg.DeliveryID, " <>@") ||
		!strict.ValidBareEmail(msg.To) || !strict.CleanText(msg.Subject) || msg.Subject == "" {
		return nil, "", mailworker.ErrPermanent
	}
	from := cmp.Or(msg.From, c.from)
	replyTo := cmp.Or(msg.ReplyTo, c.replyTo)
	domain, ok := senderDomain(from)
	if !ok || (replyTo != "" && !validSender(replyTo)) {
		return nil, "", mailworker.ErrPermanent
	}
	m := gomail.NewMsg()
	if err := m.From(from); err != nil {
		return nil, "", err
	}
	if err := m.To(msg.To); err != nil {
		return nil, "", err
	}
	if replyTo != "" {
		if err := m.ReplyTo(replyTo); err != nil {
			return nil, "", err
		}
	}
	msgID := msg.DeliveryID + "@" + cmp.Or(domain, c.domain)
	m.Subject(msg.Subject)
	m.SetDate()
	m.SetMessageIDWithValue(msgID)
	m.SetGenHeader("X-Entity-Ref-ID", msg.DeliveryID)
	m.SetBodyString(gomail.TypeTextPlain, msg.Text)
	if msg.HTML != "" {
		m.AddAlternativeString(gomail.TypeTextHTML, msg.HTML)
	}
	return m, msgID, nil
}

func classifyError(ctx context.Context, err error) error {
	if sendErr, ok := errors.AsType[*gomail.SendError](err); ok {
		if !sendErr.IsTemp() && sendErr.ErrorCode() >= 500 && sendErr.ErrorCode() < 600 {
			return mailworker.ErrPermanent
		}
		return mailworker.ErrRetryable
	}
	if ctx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return mailworker.ErrRetryable
}

func validHost(host string) bool {
	return host != "" && strict.CleanText(host) && !strings.ContainsAny(host, " /:\\") && !strings.HasPrefix(host, "unix")
}

func validSender(raw string) bool {
	_, ok := senderDomain(raw)
	return ok
}

func senderDomain(raw string) (string, bool) {
	if raw == "" || !strict.CleanText(raw) {
		return "", false
	}
	addr, err := mail.ParseAddress(raw)
	if err != nil || addr.Address == "" {
		return "", false
	}
	_, domain, ok := strings.Cut(addr.Address, "@")
	return domain, ok && domain != ""
}
