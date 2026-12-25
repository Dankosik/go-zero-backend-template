package resend

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/mail"
	"net/url"
	"regexp"
	"strings"
	"time"

	jobs "example.com/backend/internal/platform/jobs/enqueue"
	mailworker "example.com/backend/internal/platform/mail/worker"
	"example.com/backend/internal/platform/providerhttp"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/secretfile"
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
	CAFile               string `json:"CAFile" yaml:"CAFile"`
	From                 string `json:"From" yaml:"From"`
	ReplyTo              string `json:"ReplyTo" yaml:"ReplyTo"`
	RequestTimeoutMillis int64  `json:"RequestTimeoutMillis" yaml:"RequestTimeoutMillis"`
	MaxWorkers           int    `json:"MaxWorkers" yaml:"MaxWorkers"`
}

func (c Config) WorkerLimit() int {
	return cmp.Or(c.MaxWorkers, defaultMaxWorkers)
}

func (c Config) Timeout() time.Duration {
	return cmp.Or(time.Duration(c.RequestTimeoutMillis)*time.Millisecond, defaultTimeout)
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

func (Client) String() string        { return "[redacted]" }
func (Client) GoString() string      { return "resend.Client{[redacted]}" }
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(cfg Config) (*Client, error) {
	if strings.Contains(cfg.BaseURL, "|") {
		return nil, jobs.ErrConfig
	}
	parsedURL, err := providerhttp.ParseHTTPSBaseURL(cfg.BaseURL)
	if err != nil || len(parsedURL) > maxBaseURLLen {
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
	timeout := cfg.Timeout()
	httpClient, err := providerhttp.NewClient(providerhttp.ClientConfig{
		CAFile:  cfg.CAFile,
		Timeout: timeout,
	})
	if err != nil {
		return nil, jobs.ErrConfig
	}
	return &Client{
		baseURL:     parsedURL,
		dedupeScope: providerName + "|" + parsedURL + "|" + cfg.AccountID,
		apiKey:      apiKey,
		from:        cfg.From,
		replyTo:     cfg.ReplyTo,
		timeout:     timeout,
		http:        httpClient,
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
		!strict.CleanText(req.IdempotencyKey) {
		return mailworker.Outbound{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	}
	replyTo := cmp.Or(req.ReplyTo, c.replyTo)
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
	body, err := json.Marshal(payload, json.Deterministic(true), jsontext.EscapeForHTML(true), jsontext.EscapeForJS(true))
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

func (c *Client) sendBody(ctx context.Context, idemKey string, body []byte) (mailworker.SendResult, error) {
	if len(body) == 0 {
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	}
	if ctx.Err() != nil {
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeUnavailable}
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/emails", http.NoBody)
	if err != nil {
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)
	httpReq.Header.Set("Idempotency-Key", idemKey)

	resp, err := providerhttp.DoNonEmpty(c.http, httpReq, body, maxResponseBytes)
	if err != nil {
		if errors.Is(err, providerhttp.ErrPreSend) {
			return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeUnavailable}
		}
		if errors.Is(err, providerhttp.ErrInvalidRequest) {
			return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
		}
		if resp.StatusCode == http.StatusConflict {
			return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeConflict}
		}
		return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeUnconfirmed}
	}

	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
		var ok sendResponse
		if err := json.Unmarshal(resp.Body, &ok); err != nil || !validMessageID(ok.ID) {
			return mailworker.SendResult{}, &mailworker.SendError{Kind: mailworker.OutcomeInvalidReply}
		}
		return mailworker.SendResult{
			ProviderName:      providerName,
			ProviderMessageID: ok.ID,
			Replayed:          strings.EqualFold(resp.Header.Get("Idempotent-Replayed"), "true"),
		}, nil
	}

	return mailworker.SendResult{}, classifyHTTPFailure(resp.StatusCode, resp.Body)
}

func classifyHTTPFailure(status int, raw []byte) error {
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return &mailworker.SendError{Kind: mailworker.OutcomeRejectedPermanent}
	case http.StatusUnauthorized, http.StatusForbidden:
		return &mailworker.SendError{Kind: mailworker.OutcomeRetryableConfig}
	case http.StatusConflict:
		var parsed apiError
		if err := json.Unmarshal(raw, &parsed); err == nil && parsed.Name == "concurrent_idempotent_requests" {
			return &mailworker.SendError{Kind: mailworker.OutcomeConcurrent}
		}
		return &mailworker.SendError{Kind: mailworker.OutcomeConflict}
	case http.StatusTooManyRequests:
		return &mailworker.SendError{Kind: mailworker.OutcomeRateLimited}
	default:
		return &mailworker.SendError{Kind: mailworker.OutcomeUnconfirmed}
	}
}

func classifyRetrieveFailure(status int) error {
	switch status {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusUnprocessableEntity:
		return mailworker.ErrRejected
	case http.StatusUnauthorized, http.StatusForbidden:
		return mailworker.ErrAuthOrDomain
	case http.StatusTooManyRequests:
		return mailworker.ErrRateLimited
	default:
		return mailworker.ErrUnavailable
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
	raw, err := providerhttp.ReadLimit(resp.Body, maxResponseBytes)
	if errors.Is(err, providerhttp.ErrResponseTooLarge) {
		return EmailStatus{}, mailworker.ErrInvalidReply
	}
	if err != nil {
		return EmailStatus{}, mailworker.ErrUnavailable
	}
	if resp.StatusCode != http.StatusOK {
		return EmailStatus{}, classifyRetrieveFailure(resp.StatusCode)
	}
	var status EmailStatus
	if err := json.Unmarshal(raw, &status); err != nil || status.ID != emailID {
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

func validMessageID(id string) bool {
	return strict.CleanBounded(id, 256) && id != "." && id != ".." && !strings.ContainsAny(id, "/\\?# ")
}

func validSender(raw string) bool {
	if raw == "" || !strict.CleanText(raw) {
		return false
	}
	addr, err := mail.ParseAddress(raw)
	return err == nil && addr.Address != ""
}
