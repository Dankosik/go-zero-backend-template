package resend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/mail"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
)

const (
	providerName      = "resend"
	userAgent         = "go-zero-backend-mail/1.0"
	idempotencyWindow = 22 * time.Hour
	defaultTimeout    = 5 * time.Second
	maxResponseBytes  = 16 << 10
	defaultMaxWorkers = 2
	maxWorkersLimit   = 10
	minTimeoutMillis  = 100
	maxTimeoutMillis  = 7000
	maxBaseURLLen     = 360
)

var accountPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type Config struct {
	BaseURL              string `json:"BaseURL" yaml:"BaseURL"`
	AccountID            string `json:"AccountID" yaml:"AccountID"`
	APIKeyFile           string `json:"APIKeyFile" yaml:"APIKeyFile"`
	CAFile               string `json:",optional" yaml:"CAFile"`
	From                 string `json:"From" yaml:"From"`
	ReplyTo              string `json:",optional" yaml:"ReplyTo"`
	RequestTimeoutMillis int64  `json:",optional" yaml:"RequestTimeoutMillis"`
	MaxWorkers           int    `json:",optional" yaml:"MaxWorkers"`
}

func (c Config) WorkerLimit() int {
	if c.MaxWorkers == 0 {
		return defaultMaxWorkers
	}
	return c.MaxWorkers
}

func (c Config) Timeout() time.Duration {
	if c.RequestTimeoutMillis == 0 {
		return defaultTimeout
	}
	return time.Duration(c.RequestTimeoutMillis) * time.Millisecond
}

type Client struct {
	baseURL     string
	dedupeScope string
	apiKey      string
	from        string
	replyTo     string
	timeout     time.Duration
	http        *http.Client
}

func New(cfg Config) (*Client, error) {
	parsedURL, err := validateBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, jobs.ErrConfig
	}
	if !accountPattern.MatchString(cfg.AccountID) {
		return nil, jobs.ErrConfig
	}
	if !validSender(cfg.From) || (cfg.ReplyTo != "" && !validSender(cfg.ReplyTo)) {
		return nil, jobs.ErrConfig
	}
	if cfg.RequestTimeoutMillis != 0 && (cfg.RequestTimeoutMillis < minTimeoutMillis || cfg.RequestTimeoutMillis > maxTimeoutMillis) {
		return nil, jobs.ErrConfig
	}
	if cfg.MaxWorkers != 0 && (cfg.MaxWorkers < 1 || cfg.MaxWorkers > maxWorkersLimit) {
		return nil, jobs.ErrConfig
	}
	apiKey, err := secretfile.Read(cfg.APIKeyFile)
	if err != nil || !strict.CleanText(apiKey) {
		return nil, jobs.ErrConfig
	}
	var roots *x509.CertPool
	if cfg.CAFile == "" {
		roots, err = x509.SystemCertPool()
	} else {
		roots, err = tlsroots.LoadFile(cfg.CAFile)
	}
	if err != nil {
		return nil, jobs.ErrConfig
	}
	timeout := cfg.Timeout()
	transport := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
		},
		TLSHandshakeTimeout:   time.Second,
		ResponseHeaderTimeout: timeout,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       30 * time.Second,
	}
	return &Client{
		baseURL:     parsedURL,
		dedupeScope: providerName + "|" + parsedURL + "|" + cfg.AccountID,
		apiKey:      apiKey,
		from:        cfg.From,
		replyTo:     cfg.ReplyTo,
		timeout:     timeout,
		http: &http.Client{
			Transport: transport,
			Timeout:   timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (*Client) ProviderName() string {
	return providerName
}

func (c *Client) DedupeScope() string {
	if c == nil {
		return ""
	}
	return c.dedupeScope
}

func (*Client) IdempotencyWindow() time.Duration {
	return idempotencyWindow
}

func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

func (c *Client) CloseIdleConnections() {
	if c == nil || c.http == nil {
		return
	}
	c.http.CloseIdleConnections()
}

type Tag struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

type sendPayload struct {
	From    string            `json:"from"`
	To      []string          `json:"to"`
	Subject string            `json:"subject"`
	Text    string            `json:"text"`
	HTML    string            `json:"html"`
	ReplyTo string            `json:"reply_to,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	Tags    []Tag             `json:"tags,omitempty"`
}

type sendResponse struct {
	ID string `json:"id"`
}

type apiError struct {
	StatusCode int    `json:"statusCode"`
	Name       string `json:"name"`
}

func (c *Client) Prepare(req mailworker.ProviderRequest) (mailworker.Outbound, error) {
	if c == nil || c.http == nil || req.IdempotencyKey == "" || len(req.IdempotencyKey) > 256 ||
		strings.ContainsFunc(req.IdempotencyKey, unicode.IsControl) {
		return mailworker.Outbound{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	}
	replyTo := req.ReplyTo
	if replyTo == "" {
		replyTo = c.replyTo
	}
	payload := sendPayload{
		From:    c.from,
		To:      []string{req.To},
		Subject: req.Subject,
		Text:    req.Text,
		HTML:    req.HTML,
		ReplyTo: replyTo,
		Headers: map[string]string{"X-Entity-Ref-ID": req.ReferenceID},
		Tags: []Tag{
			{Name: "delivery_id", Value: req.ReferenceID},
			{Name: "template", Value: req.TemplateTag},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return mailworker.Outbound{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	}
	h := sha256.New()
	_, _ = h.Write([]byte(req.IdempotencyKey))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(body)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	idemKey := req.IdempotencyKey
	return mailworker.Outbound{
		RequestSHA256: sum,
		Send: func(ctx context.Context) (mailworker.SendResult, error) {
			return c.sendBody(ctx, idemKey, body)
		},
	}, nil
}

type readSignal struct {
	r    *bytes.Reader
	read *atomic.Bool
}

func (s *readSignal) Read(p []byte) (int, error) {
	s.read.Store(true)
	return s.r.Read(p)
}

func (c *Client) sendBody(ctx context.Context, idemKey string, body []byte) (mailworker.SendResult, error) {
	if len(body) == 0 {
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	}
	if ctx.Err() != nil {
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeUnavailable}
	}
	var (
		dispatched   atomic.Bool
		tlsFailedErr atomic.Pointer[error]
	)
	traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) {
			dispatched.Store(true)
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err != nil {
				tlsFailedErr.CompareAndSwap(nil, &err)
			}
		},
		WroteHeaderField: func(string, []string) {
			dispatched.Store(true)
		},
		WroteHeaders: func() {
			dispatched.Store(true)
		},
		WroteRequest: func(httptrace.WroteRequestInfo) {
			dispatched.Store(true)
		},
	})
	httpReq, err := http.NewRequestWithContext(traceCtx, http.MethodPost, c.baseURL+"/emails", &readSignal{
		r:    bytes.NewReader(body),
		read: &dispatched,
	})
	if err != nil {
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	}
	httpReq.ContentLength = int64(len(body))
	httpReq.GetBody = nil
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)
	httpReq.Header.Set("Idempotency-Key", idemKey)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		var tlsErr error
		if p := tlsFailedErr.Load(); p != nil {
			tlsErr = *p
		}
		if !dispatched.Load() && isPreSendTransportError(err, tlsErr) {
			return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeUnavailable}
		}
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeUnconfirmed}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil || len(raw) > maxResponseBytes {
		if resp.StatusCode == http.StatusConflict {
			return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeConflict}
		}
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeUnconfirmed}
	}

	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
		var ok sendResponse
		if err := jsonv2.Unmarshal(raw, &ok); err != nil || !validMessageID(ok.ID) {
			return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeInvalidReply}
		}
		return mailworker.SendResult{
			ProviderName:      providerName,
			ProviderMessageID: ok.ID,
			Replayed:          strings.EqualFold(resp.Header.Get("Idempotent-Replayed"), "true"),
		}, nil
	}

	return mailworker.SendResult{}, classifyHTTPFailure(resp.StatusCode, raw)
}

func classifyHTTPFailure(status int, raw []byte) error {
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	case http.StatusUnauthorized, http.StatusForbidden:
		return &mailworker.SendError{Kind: mailworker.OutcomeRetryableConfig}
	case http.StatusConflict:
		var parsed apiError
		if err := jsonv2.Unmarshal(raw, &parsed); err == nil && parsed.Name == "concurrent_idempotent_requests" {
			return &mailworker.SendError{Kind: mailworker.OutcomeConcurrent}
		}
		return &mailworker.SendError{Kind: mailworker.OutcomeConflict}
	case http.StatusTooManyRequests:
		return &mailworker.SendError{Kind: mailworker.OutcomeRateLimited}
	default:
		return &mailworker.SendError{Kind: mailworker.OutcomeUnconfirmed}
	}
}

type EmailStatus struct {
	ID        string `json:"id"`
	MessageID string `json:"message_id"`
	LastEvent string `json:"last_event"`
	CreatedAt string `json:"created_at"`
	Tags      []Tag  `json:"tags"`
}

func (s EmailStatus) AcceptedTime() time.Time {
	if s.CreatedAt == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, s.CreatedAt)
	if err != nil {
		return time.Time{}
	}
	return parsed.UTC()
}

func (c *Client) Retrieve(ctx context.Context, emailID string) (EmailStatus, error) {
	if c == nil || c.http == nil || !validMessageID(emailID) {
		return EmailStatus{}, mailworker.ErrRejected
	}
	if ctx.Err() != nil {
		return EmailStatus{}, mailworker.ErrUnavailable
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/emails/"+url.PathEscape(emailID), http.NoBody)
	if err != nil {
		return EmailStatus{}, mailworker.ErrRejected
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return EmailStatus{}, mailworker.ErrUnavailable
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return EmailStatus{}, mailworker.ErrUnavailable
	}
	if len(raw) > maxResponseBytes {
		return EmailStatus{}, mailworker.ErrInvalidReply
	}
	if resp.StatusCode == http.StatusNotFound {
		return EmailStatus{}, mailworker.ErrRejected
	}
	if resp.StatusCode >= http.StatusMultipleChoices && resp.StatusCode < http.StatusBadRequest {
		return EmailStatus{}, mailworker.ErrUnavailable
	}
	if resp.StatusCode != http.StatusOK {
		return EmailStatus{}, classifyHTTPFailure(resp.StatusCode, raw)
	}
	var status EmailStatus
	if err := jsonv2.Unmarshal(raw, &status); err != nil || status.ID != emailID {
		return EmailStatus{}, mailworker.ErrInvalidReply
	}
	return status, nil
}

func (c *Client) VerifyDelivery(ctx context.Context, deliveryID, emailID string) (EmailStatus, error) {
	if c == nil || deliveryID == "" {
		return EmailStatus{}, mailworker.ErrRejected
	}
	status, err := c.Retrieve(ctx, emailID)
	if err != nil {
		return EmailStatus{}, err
	}
	matched := false
	for _, tag := range status.Tags {
		if tag.Name != "delivery_id" {
			continue
		}
		if tag.Value != deliveryID {
			return EmailStatus{}, mailworker.ErrConflict
		}
		matched = true
	}
	if matched {
		return status, nil
	}
	return EmailStatus{}, mailworker.ErrConflict
}

func isPreSendTransportError(err, tlsErr error) bool {
	if isDialError(err) || isTLSError(err) {
		return true
	}
	return tlsErr != nil &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) &&
		errors.Is(err, tlsErr)
}

func isDialError(err error) bool {
	if opErr, ok := errors.AsType[*net.OpError](err); ok && opErr.Op == "dial" {
		return true
	}
	_, dnsErr := errors.AsType[*net.DNSError](err)
	return dnsErr
}

func isTLSError(err error) bool {
	if errors.Is(err, http.ErrSchemeMismatch) {
		return true
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.HostnameError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.CertificateInvalidError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.SystemRootsError](err); ok {
		return true
	}
	if _, ok := errors.AsType[tls.RecordHeaderError](err); ok {
		return true
	}
	_, alertErr := errors.AsType[tls.AlertError](err)
	return alertErr
}

func validMessageID(id string) bool {
	return strict.CleanBounded(id, 256) && id != "." && id != ".." && !strings.ContainsAny(id, "/\\?# ")
}

func validateBaseURL(raw string) (string, error) {
	if strings.ContainsAny(raw, "|?# \t\r\n") || strings.ContainsFunc(raw, unicode.IsControl) {
		return "", errors.New("invalid base url")
	}
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Hostname() == "" || u.User != nil ||
		u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || strings.HasSuffix(u.Host, ":") {
		return "", errors.New("invalid base url")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 || port[0] == '0' {
			return "", errors.New("invalid base url")
		}
	}
	u.Scheme = "https"
	u.Host = strings.ToLower(u.Host)
	normalized := strings.TrimRight(u.String(), "/")
	if len(normalized) > maxBaseURLLen {
		return "", errors.New("invalid base url")
	}
	return normalized, nil
}

func validSender(raw string) bool {
	if raw == "" || strings.ContainsAny(raw, "\r\n\x00") {
		return false
	}
	addr, err := mail.ParseAddress(raw)
	return err == nil && addr.Address != ""
}
