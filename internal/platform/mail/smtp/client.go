package smtp

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	netmail "net/mail"
	"strings"
	"time"

	gomail "github.com/wneessen/go-mail"

	"example.com/backend/internal/platform/mail"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	providerName        = "smtp"
	defaultSTARTTLSPort = 587
	defaultImplicitPort = 465
)

var ErrConfig = errors.New("smtp_config")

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

func (Config) String() string { return "[redacted]" }

func (Config) GoString() string { return "smtp.Config{[redacted]}" }

func (Config) LogValue() slog.Value { return slog.StringValue("[redacted]") }

type Client struct {
	client        *gomail.Client
	from, replyTo *netmail.Address
	domain        string
	timeout       time.Duration
}

func (Client) String() string { return "[redacted]" }

func (Client) GoString() string { return "smtp.Client{[redacted]}" }

func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(cfg Config) (*Client, error) {
	if !validHost(cfg.Host) {
		return nil, ErrConfig
	}
	defaultPort := defaultSTARTTLSPort
	if cfg.ImplicitTLS {
		defaultPort = defaultImplicitPort
	}
	port := cmp.Or(cfg.Port, defaultPort)
	if port < 1 || port > 65535 {
		return nil, ErrConfig
	}
	if (cfg.Username == "") != (cfg.PasswordFile == "") {
		return nil, ErrConfig
	}
	if cfg.Username != "" && !strict.CleanText(cfg.Username) {
		return nil, ErrConfig
	}
	from, domain := parseSender(cfg.From)
	replyTo, _ := parseSender(cfg.ReplyTo)
	if from == nil || (cfg.ReplyTo != "" && replyTo == nil) {
		return nil, ErrConfig
	}
	timeout, ok := mail.ResolveSendTimeoutMillis(cfg.RequestTimeoutMillis)
	if !ok {
		return nil, ErrConfig
	}
	roots, err := tlsroots.Load(cmp.Or(cfg.CAFile, tlsroots.System))
	if err != nil {
		return nil, ErrConfig
	}
	opts := []gomail.Option{
		gomail.WithPort(port),
		gomail.WithTimeout(timeout),
		gomail.WithoutNoop(),
		gomail.WithoutRset(),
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
			return nil, ErrConfig
		}
		opts = append(opts,
			gomail.WithSMTPAuth(gomail.SMTPAuthAutoDiscover),
			gomail.WithUsername(cfg.Username),
			gomail.WithPassword(pass),
		)
	}
	mc, err := gomail.NewClient(cfg.Host, opts...)
	if err != nil {
		return nil, ErrConfig
	}
	return &Client{
		client:  mc,
		from:    from,
		domain:  domain,
		replyTo: replyTo,
		timeout: timeout,
	}, nil
}

func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

func (c *Client) Send(ctx context.Context, msg mail.Message) (mail.Receipt, error) {
	if c == nil || c.client == nil {
		return mail.Receipt{}, mail.ErrPermanent
	}
	m, msgID, err := c.buildMIME(msg)
	receipt := mail.Receipt{Provider: providerName, MessageID: msgID}
	if err != nil || !receipt.Valid() {
		return mail.Receipt{}, mail.ErrPermanent
	}
	sendCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	session, err := c.client.DialToSMTPClientWithContext(sendCtx)
	if err != nil {
		return mail.Receipt{}, classifyError(ctx, err)
	}
	stop := context.AfterFunc(sendCtx, func() { _ = session.Text.Close() })
	defer stop()
	defer func() { _ = c.client.CloseWithSMTPClient(session) }()
	if err := sendCtx.Err(); err != nil {
		return mail.Receipt{}, classifyError(ctx, err)
	}
	if err := c.client.SendWithSMTPClient(session, m); err != nil {
		return mail.Receipt{}, classifyError(ctx, err)
	}
	return receipt, nil
}

func (c *Client) buildMIME(msg mail.Message) (*gomail.Msg, string, error) {
	if !strict.CleanBounded(msg.DeliveryID, 256) || strings.ContainsAny(msg.DeliveryID, " <>@") ||
		!strict.ValidBareEmail(msg.To) || !strict.CleanText(msg.Subject) || msg.Subject == "" {
		return nil, "", mail.ErrPermanent
	}
	from, domain := c.from, c.domain
	if msg.From != "" {
		from, domain = parseSender(msg.From)
	}
	if from == nil {
		return nil, "", mail.ErrPermanent
	}
	replyTo := c.replyTo
	if msg.ReplyTo != "" {
		replyTo, _ = parseSender(msg.ReplyTo)
		if replyTo == nil {
			return nil, "", mail.ErrPermanent
		}
	}
	m := gomail.NewMsg()
	m.FromMailAddress(from)
	m.ToMailAddress(&netmail.Address{Address: msg.To})
	if replyTo != nil {
		m.ReplyToMailAddress(replyTo)
	}
	msgID := msg.DeliveryID + "@" + domain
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
			return mail.ErrPermanent
		}
	}
	if ctx.Err() == context.Canceled {
		return context.Canceled
	}
	return mail.ErrRetryable
}

func validHost(host string) bool {
	return host != "" && strict.CleanText(host) && !strings.ContainsAny(host, " /:\\")
}

func parseSender(raw string) (*netmail.Address, string) {
	if raw == "" || !strict.CleanText(raw) {
		return nil, ""
	}
	addr, err := netmail.ParseAddress(raw)
	if err != nil {
		return nil, ""
	}
	_, domain, ok := strings.Cut(addr.Address, "@")
	if !ok || domain == "" {
		return nil, ""
	}
	return addr, domain
}
