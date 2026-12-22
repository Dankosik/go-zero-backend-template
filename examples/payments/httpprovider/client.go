package httpprovider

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
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
)

const (
	defaultProviderName      = "simpay"
	userAgent                = "go-zero-backend-payments/1.0"
	defaultIdempotencyWindow = 22 * time.Hour
	defaultLookupLagGrace    = 15 * time.Second
	defaultTimeout           = 5 * time.Second
	maxResponseBytes         = 32 << 10
	defaultMaxWorkers        = 2
	maxWorkersLimit          = 10
	minTimeoutMillis         = 100
	maxTimeoutMillis         = 7000
)

var accountPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type Config struct {
	ProviderName            string `json:",optional" yaml:"ProviderName"` //nolint:staticcheck
	BaseURL                 string `json:"BaseURL" yaml:"BaseURL"`
	AccountID               string `json:"AccountID" yaml:"AccountID"`
	APIKeyFile              string `json:"APIKeyFile" yaml:"APIKeyFile"`
	CAFile                  string `json:",optional" yaml:"CAFile"`                  //nolint:staticcheck
	RequestTimeoutMillis    int64  `json:",optional" yaml:"RequestTimeoutMillis"`    //nolint:staticcheck
	MaxWorkers              int    `json:",optional" yaml:"MaxWorkers"`              //nolint:staticcheck
	IdempotencyWindowMillis int64  `json:",optional" yaml:"IdempotencyWindowMillis"` //nolint:staticcheck
	DisableIdempotency      bool   `json:",optional" yaml:"DisableIdempotency"`      //nolint:staticcheck
	DisableLookupByRef      bool   `json:",optional" yaml:"DisableLookupByRef"`      //nolint:staticcheck
	LookupLagGraceMillis    int64  `json:",optional" yaml:"LookupLagGraceMillis"`    //nolint:staticcheck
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
	providerName      string
	baseURL           string
	dedupeScope       string
	apiKey            string
	timeout           time.Duration
	idempotencyWindow time.Duration
	lookupByRef       bool
	lookupLagGrace    time.Duration
	http              *http.Client
}

func New(cfg Config) (*Client, error) {
	name := cfg.ProviderName
	if name == "" {
		name = defaultProviderName
	}
	if !accountPattern.MatchString(name) {
		return nil, jobs.ErrConfig
	}
	parsedURL, err := validateBaseURL(cfg.BaseURL)
	if err != nil {
		return nil, jobs.ErrConfig
	}
	if !accountPattern.MatchString(cfg.AccountID) {
		return nil, jobs.ErrConfig
	}
	if cfg.RequestTimeoutMillis != 0 && (cfg.RequestTimeoutMillis < minTimeoutMillis || cfg.RequestTimeoutMillis > maxTimeoutMillis) {
		return nil, jobs.ErrConfig
	}
	if cfg.MaxWorkers != 0 && (cfg.MaxWorkers < 1 || cfg.MaxWorkers > maxWorkersLimit) {
		return nil, jobs.ErrConfig
	}
	if cfg.IdempotencyWindowMillis < 0 || cfg.LookupLagGraceMillis < 0 {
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
	idemWindow := defaultIdempotencyWindow
	if cfg.DisableIdempotency {
		idemWindow = 0
	} else if cfg.IdempotencyWindowMillis > 0 {
		idemWindow = time.Duration(cfg.IdempotencyWindowMillis) * time.Millisecond
	}
	lagGrace := defaultLookupLagGrace
	if cfg.LookupLagGraceMillis > 0 {
		lagGrace = time.Duration(cfg.LookupLagGraceMillis) * time.Millisecond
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
		providerName:      name,
		baseURL:           parsedURL,
		dedupeScope:       name + "|" + parsedURL + "|" + cfg.AccountID,
		apiKey:            apiKey,
		timeout:           timeout,
		idempotencyWindow: idemWindow,
		lookupByRef:       !cfg.DisableLookupByRef,
		lookupLagGrace:    lagGrace,
		http: &http.Client{
			Transport: transport,
			Timeout:   timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (c *Client) Timeout() time.Duration {
	if c == nil {
		return 0
	}
	return c.timeout
}

func (c *Client) Capabilities() provider.Capabilities {
	if c == nil {
		return provider.Capabilities{}
	}
	return provider.Capabilities{
		ProviderName:      c.providerName,
		DedupeScope:       c.dedupeScope,
		IdempotencyWindow: c.idempotencyWindow,
		LookupByReference: c.lookupByRef,
		LookupLagGrace:    c.lookupLagGrace,
	}
}

type chargePayload struct {
	MerchantRef    string `json:"merchant_ref"`
	ReservationRef string `json:"reservation_ref"`
	AmountMinor    int64  `json:"amount_minor"`
	Currency       string `json:"currency"`
	PaymentToken   string `json:"payment_token"`
}

type wireCharge struct {
	ID             string `json:"id"`
	MerchantRef    string `json:"merchant_ref"`
	ReservationRef string `json:"reservation_ref"`
	AmountMinor    int64  `json:"amount_minor"`
	Currency       string `json:"currency"`
	Status         string `json:"status"`
	DeclineCode    string `json:"decline_code"`
	SettledAt      string `json:"settled_at"`
}

type listChargesResponse struct {
	Charges []wireCharge `json:"charges"`
}

type apiError struct {
	Code string `json:"code"`
}

func (c *Client) PrepareCharge(req provider.ChargeRequest) (provider.OutboundCharge, error) {
	if c == nil || c.http == nil || req.PaymentID == "" || req.ReservationID == "" ||
		req.AmountMinor <= 0 || len(req.Currency) != 3 || strings.TrimSpace(req.PaymentToken) == "" {
		return provider.OutboundCharge{}, &provider.Error{
			Kind: provider.OutcomeRejectedPermanent,
			Code: payenqueue.ErrRejected,
		}
	}
	payload := chargePayload{
		MerchantRef:    req.PaymentID,
		ReservationRef: req.ReservationID,
		AmountMinor:    req.AmountMinor,
		Currency:       req.Currency,
		PaymentToken:   req.PaymentToken,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return provider.OutboundCharge{}, &provider.Error{
			Kind: provider.OutcomeRejectedPermanent,
			Code: payenqueue.ErrRejected,
		}
	}
	h := sha256.New()
	_, _ = h.Write([]byte(req.PaymentID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(body)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	idemKey := req.PaymentID
	attemptID := req.AttemptID
	return provider.OutboundCharge{
		RequestSHA256: sum,
		Send: func(ctx context.Context) (provider.ChargeResult, error) {
			return c.sendCharge(ctx, idemKey, attemptID, body)
		},
	}, nil
}

func (c *Client) sendCharge(ctx context.Context, idemKey, attemptID string, body []byte) (provider.ChargeResult, error) {
	var wrote atomic.Bool
	traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn:      func(string) { wrote.Store(false) },
		WroteHeaders: func() { wrote.Store(true) },
		WroteRequest: func(httptrace.WroteRequestInfo) { wrote.Store(true) },
	})
	httpReq, err := http.NewRequestWithContext(traceCtx, http.MethodPost, c.baseURL+"/v1/charges", bytes.NewReader(body))
	if err != nil {
		return provider.ChargeResult{}, &provider.Error{
			Kind: provider.OutcomeRejectedPermanent,
			Code: payenqueue.ErrRejected,
		}
	}
	httpReq.GetBody = nil
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)
	httpReq.Header.Set("Idempotency-Key", idemKey)
	if attemptID != "" {
		httpReq.Header.Set("X-Attempt-ID", attemptID)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		if !wrote.Load() || isDialError(err) {
			return provider.ChargeResult{}, &provider.Error{
				Kind: provider.OutcomeUnavailablePreSend,
				Code: payenqueue.ErrProviderUnavailable,
			}
		}
		return provider.ChargeResult{}, &provider.Error{
			Kind: provider.OutcomeUnconfirmed,
			Code: payenqueue.ErrUnconfirmed,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil || len(raw) > maxResponseBytes {
		return provider.ChargeResult{}, &provider.Error{
			Kind: provider.OutcomeUnconfirmed,
			Code: payenqueue.ErrUnconfirmed,
		}
	}

	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusAccepted {
		var wc wireCharge
		if err := json.Unmarshal(raw, &wc); err != nil {
			return provider.ChargeResult{}, &provider.Error{
				Kind: provider.OutcomeInvalidReply,
				Code: payenqueue.ErrInvalidReply,
			}
		}
		res, err := c.parseCharge(wc, strings.EqualFold(resp.Header.Get("Idempotent-Replayed"), "true"))
		if err != nil {
			return provider.ChargeResult{}, &provider.Error{
				Kind: provider.OutcomeInvalidReply,
				Code: payenqueue.ErrInvalidReply,
			}
		}
		return res, nil
	}
	return provider.ChargeResult{}, classifyPostFailure(resp.StatusCode, raw)
}

func (c *Client) Inquire(ctx context.Context, paymentID, providerChargeID string) (provider.InquiryResult, error) {
	if c == nil || c.http == nil || paymentID == "" {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	var endpoint string
	if providerChargeID != "" {
		if providerChargeID == "." || providerChargeID == ".." || strings.ContainsAny(providerChargeID, "/?#\r\n\x00") {
			return provider.InquiryResult{}, &provider.Error{
				Kind: provider.OutcomeConflict,
				Code: payenqueue.ErrConflict,
			}
		}
		endpoint = c.baseURL + "/v1/charges/" + url.PathEscape(providerChargeID)
	} else {
		if !c.lookupByRef {
			return provider.InquiryResult{}, &provider.Error{
				Kind: provider.OutcomeInquiryUnavailable,
				Code: payenqueue.ErrReconciliationRequired,
			}
		}
		endpoint = c.baseURL + "/v1/charges?merchant_ref=" + url.QueryEscape(paymentID)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	if len(raw) > maxResponseBytes {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInvalidReply,
			Code: payenqueue.ErrInvalidReply,
		}
	}
	if resp.StatusCode == http.StatusNotFound {
		return provider.InquiryResult{Found: false}, nil
	}
	if resp.StatusCode == http.StatusConflict {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeConflict,
			Code: payenqueue.ErrConflict,
		}
	}
	if resp.StatusCode != http.StatusOK {
		return provider.InquiryResult{}, classifyInquiryFailure(resp.StatusCode)
	}
	if providerChargeID != "" {
		var wc wireCharge
		if err := json.Unmarshal(raw, &wc); err != nil {
			return provider.InquiryResult{}, &provider.Error{
				Kind: provider.OutcomeInvalidReply,
				Code: payenqueue.ErrInvalidReply,
			}
		}
		res, err := c.parseCharge(wc, false)
		if err != nil {
			return provider.InquiryResult{}, &provider.Error{
				Kind: provider.OutcomeInvalidReply,
				Code: payenqueue.ErrInvalidReply,
			}
		}
		if res.ProviderChargeID != providerChargeID || res.MerchantRef != paymentID {
			return provider.InquiryResult{}, &provider.Error{
				Kind: provider.OutcomeConflict,
				Code: payenqueue.ErrConflict,
			}
		}
		return provider.InquiryResult{Found: true, Charge: res}, nil
	}

	var list listChargesResponse
	if err := json.Unmarshal(raw, &list); err != nil || list.Charges == nil {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInvalidReply,
			Code: payenqueue.ErrInvalidReply,
		}
	}
	if len(list.Charges) == 0 {
		return provider.InquiryResult{Found: false}, nil
	}
	if len(list.Charges) > 1 {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeConflict,
			Code: payenqueue.ErrConflict,
		}
	}
	res, err := c.parseCharge(list.Charges[0], false)
	if err != nil {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInvalidReply,
			Code: payenqueue.ErrInvalidReply,
		}
	}
	if res.MerchantRef != paymentID {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeConflict,
			Code: payenqueue.ErrConflict,
		}
	}
	return provider.InquiryResult{Found: true, Charge: res}, nil
}

func (c *Client) VerifyCharge(ctx context.Context, paymentID, providerChargeID string) (provider.VerifiedCharge, error) {
	if c == nil || paymentID == "" || providerChargeID == "" {
		return provider.VerifiedCharge{}, payenqueue.ErrRejected
	}
	res, err := c.Inquire(ctx, paymentID, providerChargeID)
	if err != nil {
		return provider.VerifiedCharge{}, err
	}
	if !res.Found {
		return provider.VerifiedCharge{}, payenqueue.ErrRejected
	}
	return provider.VerifiedCharge{
		ProviderName:     c.providerName,
		ProviderChargeID: res.Charge.ProviderChargeID,
		DedupeScope:      c.dedupeScope,
		MerchantRef:      res.Charge.MerchantRef,
		AmountMinor:      res.Charge.AmountMinor,
		Currency:         res.Charge.Currency,
		Status:           res.Charge.Status,
		DeclineCode:      res.Charge.DeclineCode,
		SettledAt:        res.Charge.SettledAt,
	}, nil
}

func (c *Client) parseCharge(wc wireCharge, replayed bool) (provider.ChargeResult, error) {
	if !cleanWireField(wc.ID, 128) || !cleanWireField(wc.MerchantRef, 128) ||
		wc.AmountMinor <= 0 || len(wc.Currency) != 3 {
		return provider.ChargeResult{}, payenqueue.ErrInvalidReply
	}
	if wc.DeclineCode != "" && !cleanWireField(wc.DeclineCode, 128) {
		return provider.ChargeResult{}, payenqueue.ErrInvalidReply
	}
	var status provider.ChargeStatus
	switch wc.Status {
	case string(provider.StatusProcessing):
		status = provider.StatusProcessing
	case string(provider.StatusSucceeded):
		status = provider.StatusSucceeded
	case string(provider.StatusDeclined):
		status = provider.StatusDeclined
		if !cleanWireField(wc.DeclineCode, 128) {
			return provider.ChargeResult{}, payenqueue.ErrInvalidReply
		}
	default:
		return provider.ChargeResult{}, payenqueue.ErrInvalidReply
	}
	var settledAt time.Time
	if wc.SettledAt != "" {
		parsed, err := time.Parse(time.RFC3339Nano, wc.SettledAt)
		if err != nil {
			return provider.ChargeResult{}, payenqueue.ErrInvalidReply
		}
		settledAt = parsed.UTC()
	}
	return provider.ChargeResult{
		ProviderName:     c.providerName,
		ProviderChargeID: wc.ID,
		MerchantRef:      wc.MerchantRef,
		AmountMinor:      wc.AmountMinor,
		Currency:         wc.Currency,
		Status:           status,
		DeclineCode:      wc.DeclineCode,
		Replayed:         replayed,
		SettledAt:        settledAt,
	}, nil
}

func classifyPostFailure(status int, raw []byte) error {
	var parsed apiError
	_ = json.Unmarshal(raw, &parsed)
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		return &provider.Error{Kind: provider.OutcomeRejectedPermanent, Code: payenqueue.ErrRejected}
	case http.StatusUnauthorized, http.StatusForbidden:
		return &provider.Error{Kind: provider.OutcomeRetryableConfig, Code: payenqueue.ErrAuthOrConfig}
	case http.StatusConflict:
		if parsed.Code == "concurrent_idempotent_request" {
			return &provider.Error{Kind: provider.OutcomeConcurrent, Code: payenqueue.ErrConcurrent}
		}
		return &provider.Error{Kind: provider.OutcomeConflict, Code: payenqueue.ErrConflict}
	case http.StatusTooManyRequests:
		return &provider.Error{Kind: provider.OutcomeRateLimited, Code: payenqueue.ErrRateLimited}
	default:
		return &provider.Error{Kind: provider.OutcomeUnconfirmed, Code: payenqueue.ErrUnconfirmed}
	}
}

func classifyInquiryFailure(status int) error {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return &provider.Error{Kind: provider.OutcomeInquiryUnavailable, Code: payenqueue.ErrAuthOrConfig}
	case http.StatusTooManyRequests:
		return &provider.Error{Kind: provider.OutcomeInquiryUnavailable, Code: payenqueue.ErrRateLimited}
	default:
		return &provider.Error{Kind: provider.OutcomeInquiryUnavailable, Code: payenqueue.ErrProviderUnavailable}
	}
}

func cleanWireField(s string, maxLen int) bool {
	return s != "" && len(s) <= maxLen && strings.TrimSpace(s) == s && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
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

func readSecret(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return "", errors.New("invalid secret file")
	}
	data, err := os.ReadFile(path)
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
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, errors.New("invalid ca pem")
	}
	return pool, nil
}
