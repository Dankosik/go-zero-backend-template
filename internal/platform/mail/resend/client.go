package resend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/mail"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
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
	apiKey, err := readSecret(cfg.APIKeyFile)
	if err != nil {
		return nil, jobs.ErrConfig
	}
	roots, err := loadRoots(cfg.CAFile)
	if err != nil {
		return nil, jobs.ErrConfig
	}
	timeout := cfg.Timeout()
	transport := &http.Transport{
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
				return errors.New("redirects disabled")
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
	return c.timeout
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
	if c == nil || c.http == nil || req.IdempotencyKey == "" || len(req.IdempotencyKey) > 256 {
		return mailworker.Outbound{}, &mailworker.SendError{
			Kind: mailworker.OutcomeRejectedPermanent,
			Code: jobs.ErrMailRejected,
		}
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
		return mailworker.Outbound{}, &mailworker.SendError{
			Kind: mailworker.OutcomeRejectedPermanent,
			Code: jobs.ErrMailRejected,
		}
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

func (c *Client) sendBody(ctx context.Context, idemKey string, body []byte) (mailworker.SendResult, error) {
	var wrote atomic.Bool
	traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn:      func(string) { wrote.Store(false) },
		WroteHeaders: func() { wrote.Store(true) },
		WroteRequest: func(httptrace.WroteRequestInfo) { wrote.Store(true) },
	})
	httpReq, err := http.NewRequestWithContext(traceCtx, http.MethodPost, c.baseURL+"/emails", bytes.NewReader(body))
	if err != nil {
		return mailworker.SendResult{}, &mailworker.SendError{
			Kind: mailworker.OutcomeRejectedPermanent,
			Code: jobs.ErrMailRejected,
		}
	}
	httpReq.GetBody = nil
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)
	httpReq.Header.Set("Idempotency-Key", idemKey)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		if !wrote.Load() || isDialError(err) {
			return mailworker.SendResult{}, &mailworker.SendError{
				Kind: mailworker.OutcomeUnavailable,
				Code: jobs.ErrMailUnavailable,
			}
		}
		return mailworker.SendResult{}, &mailworker.SendError{
			Kind: mailworker.OutcomeUnconfirmed,
			Code: jobs.ErrMailUnconfirmed,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil || len(raw) > maxResponseBytes {
		return mailworker.SendResult{}, &mailworker.SendError{
			Kind: mailworker.OutcomeUnconfirmed,
			Code: jobs.ErrMailUnconfirmed,
		}
	}

	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
		var ok sendResponse
		if err := json.Unmarshal(raw, &ok); err != nil || strings.TrimSpace(ok.ID) == "" {
			return mailworker.SendResult{}, &mailworker.SendError{
				Kind: mailworker.OutcomeInvalidReply,
				Code: jobs.ErrMailInvalidReply,
			}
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
	var parsed apiError
	_ = json.Unmarshal(raw, &parsed)
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent, Code: jobs.ErrMailRejected}
	case http.StatusUnauthorized, http.StatusForbidden:
		return &mailworker.SendError{Kind: mailworker.OutcomeRetryableConfig, Code: jobs.ErrMailAuthOrDomain}
	case http.StatusConflict:
		if parsed.Name == "concurrent_idempotent_requests" {
			return &mailworker.SendError{Kind: mailworker.OutcomeConcurrent, Code: jobs.ErrMailConcurrent}
		}
		return &mailworker.SendError{Kind: mailworker.OutcomeConflict, Code: jobs.ErrMailConflict}
	case http.StatusTooManyRequests:
		return &mailworker.SendError{Kind: mailworker.OutcomeRateLimited, Code: jobs.ErrMailRateLimited}
	default:
		return &mailworker.SendError{Kind: mailworker.OutcomeUnconfirmed, Code: jobs.ErrMailUnconfirmed}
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
	if c == nil || c.http == nil || emailID == "" || emailID == "." || emailID == ".." ||
		strings.ContainsAny(emailID, "/?#\r\n\x00") {
		return EmailStatus{}, jobs.ErrMailRejected
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/emails/"+url.PathEscape(emailID), http.NoBody)
	if err != nil {
		return EmailStatus{}, jobs.ErrMailRejected
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)
	resp, err := c.http.Do(httpReq)
	if err != nil {
		return EmailStatus{}, jobs.ErrMailUnavailable
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return EmailStatus{}, jobs.ErrMailUnavailable
	}
	if len(raw) > maxResponseBytes {
		return EmailStatus{}, jobs.ErrMailInvalidReply
	}
	if resp.StatusCode == http.StatusNotFound {
		return EmailStatus{}, jobs.ErrMailRejected
	}
	if resp.StatusCode != http.StatusOK {
		return EmailStatus{}, classifyHTTPFailure(resp.StatusCode, raw)
	}
	var status EmailStatus
	if err := json.Unmarshal(raw, &status); err != nil || status.ID == "" {
		return EmailStatus{}, jobs.ErrMailInvalidReply
	}
	return status, nil
}

func (c *Client) VerifyDelivery(ctx context.Context, deliveryID, emailID string) (EmailStatus, error) {
	if c == nil || deliveryID == "" {
		return EmailStatus{}, jobs.ErrMailRejected
	}
	status, err := c.Retrieve(ctx, emailID)
	if err != nil {
		return EmailStatus{}, err
	}
	if status.ID != emailID {
		return EmailStatus{}, jobs.ErrMailInvalidReply
	}
	for _, tag := range status.Tags {
		if tag.Name == "delivery_id" && tag.Value == deliveryID {
			return status, nil
		}
	}
	return EmailStatus{}, jobs.ErrMailConflict
}

func isDialError(err error) bool {
	if opErr, ok := errors.AsType[*net.OpError](err); ok && opErr.Op == "dial" {
		return true
	}
	_, dnsErr := errors.AsType[*net.DNSError](err)
	return dnsErr
}

func validateBaseURL(raw string) (string, error) {
	if strings.ContainsAny(raw, "|?# \t\r\n") || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return "", errors.New("invalid base url")
	}
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("invalid base url")
	}
	u.Scheme = "https"
	u.Host = strings.ToLower(u.Host)
	normalized := strings.TrimRight(u.String(), "/")
	if len(normalized) > 360 {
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

func readSecret(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("invalid secret file")
	}
	data, err := os.ReadFile(path) //nolint:gosec // G304: operator-configured secret file path
	if err != nil {
		return "", err
	}
	secret := string(data)
	if line, ok := strings.CutSuffix(secret, "\n"); ok {
		secret = strings.TrimSuffix(line, "\r")
	}
	if strings.TrimSpace(secret) == "" || strings.ContainsAny(secret, "\x00\r\n") {
		return "", errors.New("empty secret")
	}
	return secret, nil
}

func loadRoots(caFile string) (*x509.CertPool, error) {
	if caFile == "" {
		return x509.SystemCertPool()
	}
	info, err := os.Stat(caFile)
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("invalid ca file")
	}
	pemBytes, err := os.ReadFile(caFile) //nolint:gosec // G304: operator-configured CA bundle path
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, errors.New("invalid ca pem")
	}
	return pool, nil
}
