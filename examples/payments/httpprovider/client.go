package httpprovider

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	payenqueue "example.com/backend/examples/payments/enqueue"
	"example.com/backend/examples/payments/provider"
	jobs "example.com/backend/internal/platform/jobs/enqueue"
	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/secretfile"
	"example.com/backend/internal/platform/tlsroots"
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
	maxBaseURLLen            = 360
)

var accountPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type Config struct {
	ProviderName            string `json:",optional" yaml:"ProviderName"`
	BaseURL                 string `json:"BaseURL" yaml:"BaseURL"`
	AccountID               string `json:"AccountID" yaml:"AccountID"`
	APIKeyFile              string `json:"APIKeyFile" yaml:"APIKeyFile"`
	CAFile                  string `json:",optional" yaml:"CAFile"`
	RequestTimeoutMillis    int64  `json:",optional" yaml:"RequestTimeoutMillis"`
	MaxWorkers              int    `json:",optional" yaml:"MaxWorkers"`
	IdempotencyWindowMillis int64  `json:",optional" yaml:"IdempotencyWindowMillis"`
	DisableIdempotency      bool   `json:",optional" yaml:"DisableIdempotency"`
	DisableLookupByRef      bool   `json:",optional" yaml:"DisableLookupByRef"`
	LookupLagGraceMillis    int64  `json:",optional" yaml:"LookupLagGraceMillis"`
}

func (c Config) WorkerLimit() int {
	return cmp.Or(c.MaxWorkers, defaultMaxWorkers)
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

func (Client) String() string        { return "[redacted]" }
func (Client) GoString() string      { return "httpprovider.Client{[redacted]}" }
func (*Client) LogValue() slog.Value { return slog.StringValue("[redacted]") }

func New(cfg Config) (*Client, error) {
	name := cmp.Or(cfg.ProviderName, defaultProviderName)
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
	dedupeScope := name + "|" + parsedURL + "|" + cfg.AccountID
	if len(dedupeScope) > provider.MaxDedupeScopeBytes {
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
	connectTimeout := min(time.Second, timeout)
	transport := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   connectTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
		},
		TLSHandshakeTimeout:   connectTimeout,
		ResponseHeaderTimeout: timeout,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       30 * time.Second,
	}
	return &Client{
		providerName:      name,
		baseURL:           parsedURL,
		dedupeScope:       dedupeScope,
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

func (c *Client) CloseIdleConnections() {
	if c == nil || c.http == nil {
		return
	}
	c.http.CloseIdleConnections()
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
	if c == nil || c.http == nil || !strict.CleanBounded(req.PaymentID, provider.MaxProviderChargeIDBytes) || req.ReservationID == "" ||
		req.AmountMinor <= 0 || !payenqueue.ValidCurrency(req.Currency) || strings.TrimSpace(req.PaymentToken) == "" ||
		!strict.CleanOptionalTrimmed(req.AttemptID, provider.MaxProviderChargeIDBytes) {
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

type bodyReadTracker struct {
	r    *bytes.Reader
	read *atomic.Bool
}

func (b *bodyReadTracker) Read(p []byte) (int, error) {
	b.read.Store(true)
	return b.r.Read(p)
}

type dispatchObservation struct {
	getConnCalls atomic.Int32
	gotConn      atomic.Bool
	tlsSucceeded atomic.Bool
	tlsFailed    atomic.Bool
	wrote        atomic.Bool
	bodyRead     atomic.Bool
}

func (o *dispatchObservation) clientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GetConn: func(string) {
			o.getConnCalls.Add(1)
		},
		GotConn: func(httptrace.GotConnInfo) {
			o.gotConn.Store(true)
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err != nil {
				o.tlsFailed.Store(true)
				return
			}
			o.tlsSucceeded.Store(true)
		},
		WroteHeaders: func() {
			o.wrote.Store(true)
		},
		WroteRequest: func(httptrace.WroteRequestInfo) {
			o.wrote.Store(true)
		},
		GotFirstResponseByte: func() {
			o.wrote.Store(true)
		},
	}
}

func (o *dispatchObservation) preSendProven(err error) bool {
	if o == nil || o.gotConn.Load() || o.wrote.Load() || o.bodyRead.Load() || o.tlsSucceeded.Load() || o.getConnCalls.Load() != 1 {
		return false
	}
	return isDialError(err) || isTLSHandshakeError(err) || o.tlsFailed.Load()
}

func classifySendError(err error, obs *dispatchObservation) error {
	if obs.preSendProven(err) {
		return &provider.Error{
			Kind: provider.OutcomeUnavailablePreSend,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	return &provider.Error{
		Kind: provider.OutcomeUnconfirmed,
		Code: payenqueue.ErrUnconfirmed,
	}
}

func (c *Client) sendCharge(ctx context.Context, idemKey, attemptID string, body []byte) (provider.ChargeResult, error) {
	if c == nil || c.http == nil {
		return provider.ChargeResult{}, &provider.Error{
			Kind: provider.OutcomeUnavailablePreSend,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	if ctx == nil || len(body) == 0 {
		return provider.ChargeResult{}, &provider.Error{
			Kind: provider.OutcomeRejectedPermanent,
			Code: payenqueue.ErrRejected,
		}
	}
	if ctx.Err() != nil {
		return provider.ChargeResult{}, &provider.Error{
			Kind: provider.OutcomeUnavailablePreSend,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	obs := &dispatchObservation{}
	traceCtx := httptrace.WithClientTrace(ctx, obs.clientTrace())
	bodyReader := &bodyReadTracker{r: bytes.NewReader(body), read: &obs.bodyRead}
	httpReq, err := http.NewRequestWithContext(traceCtx, http.MethodPost, c.baseURL+"/v1/charges", bodyReader)
	if err != nil {
		return provider.ChargeResult{}, &provider.Error{
			Kind: provider.OutcomeRejectedPermanent,
			Code: payenqueue.ErrRejected,
		}
	}
	httpReq.ContentLength = int64(len(body))
	httpReq.GetBody = nil
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)
	httpReq.Header.Set("Idempotency-Key", idemKey)
	if attemptID != "" {
		httpReq.Header.Set("X-Attempt-Id", attemptID)
	}

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return provider.ChargeResult{}, classifySendError(err, obs)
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
		if err := jsonv2.Unmarshal(raw, &wc); err != nil {
			return provider.ChargeResult{}, invalidReply()
		}
		charge, err := c.parseCharge(wc, "")
		if err != nil {
			return provider.ChargeResult{}, err
		}
		charge.Replayed = strings.EqualFold(resp.Header.Get("Idempotent-Replayed"), "true")
		return charge, nil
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
	if providerChargeID != "" {
		return c.inquireByID(ctx, paymentID, providerChargeID)
	}
	return c.inquireByMerchantRef(ctx, paymentID, "")
}

func validChargeID(id string) bool {
	return strict.CleanBounded(id, provider.MaxProviderChargeIDBytes) &&
		id != "." && id != ".." && !strings.ContainsAny(id, `/\?#`)
}

func (c *Client) inquireByID(ctx context.Context, paymentID, providerChargeID string) (provider.InquiryResult, error) {
	if !validChargeID(providerChargeID) {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeConflict,
			Code: payenqueue.ErrConflict,
		}
	}
	raw, found, err := c.inquireRaw(ctx, c.baseURL+"/v1/charges/"+url.PathEscape(providerChargeID))
	if err != nil || !found {
		return provider.InquiryResult{Found: false}, err
	}
	var wc wireCharge
	if err := jsonv2.Unmarshal(raw, &wc); err != nil {
		return provider.InquiryResult{}, invalidReply()
	}
	res, err := c.parseCharge(wc, "")
	if err != nil {
		return provider.InquiryResult{}, err
	}
	if res.ProviderChargeID != providerChargeID || res.MerchantRef != paymentID {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeConflict,
			Code: payenqueue.ErrConflict,
		}
	}
	return provider.InquiryResult{Found: true, Charge: res}, nil
}

func (c *Client) inquireByMerchantRef(ctx context.Context, paymentID, legacyID string) (provider.InquiryResult, error) {
	if !c.lookupByRef {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrReconciliationRequired,
		}
	}
	raw, found, err := c.inquireRaw(ctx, c.baseURL+"/v1/charges?merchant_ref="+url.QueryEscape(paymentID))
	if err != nil || !found {
		return provider.InquiryResult{Found: false}, err
	}
	var list listChargesResponse
	if err := jsonv2.Unmarshal(raw, &list); err != nil || list.Charges == nil {
		return provider.InquiryResult{}, invalidReply()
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
	res, err := c.parseCharge(list.Charges[0], legacyID)
	if err != nil {
		return provider.InquiryResult{}, err
	}
	if res.MerchantRef != paymentID {
		return provider.InquiryResult{}, &provider.Error{
			Kind: provider.OutcomeConflict,
			Code: payenqueue.ErrConflict,
		}
	}
	return provider.InquiryResult{Found: true, Charge: res}, nil
}

func (c *Client) inquireRaw(ctx context.Context, endpoint string) ([]byte, bool, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, http.NoBody)
	if err != nil {
		return nil, false, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("User-Agent", userAgent)

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, false, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil {
		return nil, false, &provider.Error{
			Kind: provider.OutcomeInquiryUnavailable,
			Code: payenqueue.ErrProviderUnavailable,
		}
	}
	if len(raw) > maxResponseBytes {
		return nil, false, invalidReply()
	}
	switch resp.StatusCode {
	case http.StatusNotFound:
		var failure apiError
		if len(raw) != 0 && (jsonv2.Unmarshal(raw, &failure) != nil || failure.Code != "not_found") {
			return nil, false, invalidReply()
		}
		return nil, false, nil
	case http.StatusConflict:
		return nil, false, &provider.Error{
			Kind: provider.OutcomeConflict,
			Code: payenqueue.ErrConflict,
		}
	case http.StatusOK:
		return raw, true, nil
	default:
		return nil, false, classifyInquiryFailure(resp.StatusCode)
	}
}

func (c *Client) VerifyCharge(ctx context.Context, paymentID, providerChargeID string) (provider.VerifiedCharge, error) {
	if c == nil || c.http == nil || paymentID == "" || !strict.CleanBounded(providerChargeID, provider.MaxProviderChargeIDBytes) {
		return provider.VerifiedCharge{}, payenqueue.ErrRejected
	}
	var res provider.InquiryResult
	var err error
	byReference := !validChargeID(providerChargeID)
	if byReference {
		res, err = c.inquireByMerchantRef(ctx, paymentID, providerChargeID)
	} else {
		res, err = c.inquireByID(ctx, paymentID, providerChargeID)
	}
	if err != nil {
		return provider.VerifiedCharge{}, err
	}
	if !res.Found {
		return provider.VerifiedCharge{}, payenqueue.ErrRejected
	}
	return provider.VerifiedCharge{
		ByReference:      byReference,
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

func invalidReply() *provider.Error {
	return &provider.Error{Kind: provider.OutcomeInvalidReply, Code: payenqueue.ErrInvalidReply}
}

func (c *Client) parseCharge(wc wireCharge, legacyID string) (provider.ChargeResult, error) {
	if legacyID != "" && wc.ID != legacyID {
		return provider.ChargeResult{}, &provider.Error{Kind: provider.OutcomeConflict, Code: payenqueue.ErrConflict}
	}
	if (legacyID == "" && !validChargeID(wc.ID)) ||
		!strict.CleanBounded(wc.MerchantRef, provider.MaxProviderChargeIDBytes) ||
		wc.AmountMinor <= 0 || len(wc.Currency) != 3 {
		return provider.ChargeResult{}, invalidReply()
	}
	var status provider.ChargeStatus
	switch wc.Status {
	case string(provider.StatusProcessing):
		if wc.DeclineCode != "" {
			return provider.ChargeResult{}, invalidReply()
		}
		status = provider.StatusProcessing
	case string(provider.StatusSucceeded):
		if wc.DeclineCode != "" {
			return provider.ChargeResult{}, invalidReply()
		}
		status = provider.StatusSucceeded
	case string(provider.StatusDeclined):
		status = provider.StatusDeclined
		if !strict.CleanBounded(wc.DeclineCode, provider.MaxDeclineCodeBytes) {
			return provider.ChargeResult{}, invalidReply()
		}
	default:
		return provider.ChargeResult{}, invalidReply()
	}
	var settledAt time.Time
	if wc.SettledAt != "" {
		parsed, err := time.Parse(time.RFC3339Nano, wc.SettledAt)
		if err != nil {
			return provider.ChargeResult{}, invalidReply()
		}
		settledAt = parsed.UTC()
	}
	if !payenqueue.ValidCurrency(wc.Currency) {
		return provider.ChargeResult{}, &provider.Error{Kind: provider.OutcomeConflict, Code: payenqueue.ErrConflict}
	}
	return provider.ChargeResult{
		ProviderName:     c.providerName,
		ProviderChargeID: wc.ID,
		MerchantRef:      wc.MerchantRef,
		AmountMinor:      wc.AmountMinor,
		Currency:         wc.Currency,
		Status:           status,
		DeclineCode:      wc.DeclineCode,
		SettledAt:        settledAt,
	}, nil
}

func classifyPostFailure(status int, raw []byte) error {
	var parsed apiError
	if status >= 400 && status < 500 && jsontext.Value(raw).Kind() == jsontext.KindBeginObject {
		if err := jsonv2.Unmarshal(raw, &parsed); err != nil {
			return invalidReply()
		}
	}
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		if strings.TrimSpace(parsed.Code) == "" || !strict.CleanText(parsed.Code) {
			return invalidReply()
		}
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

func isDialError(err error) bool {
	if opErr, ok := errors.AsType[*net.OpError](err); ok && opErr.Op == "dial" {
		return true
	}
	_, dnsErr := errors.AsType[*net.DNSError](err)
	return dnsErr
}

func isTLSHandshakeError(err error) bool {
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
	_, recordErr := errors.AsType[tls.RecordHeaderError](err)
	return recordErr
}

func validateBaseURL(raw string) (string, error) {
	if strings.ContainsAny(raw, "|?#") || strings.ContainsFunc(raw, unicode.IsSpace) || strings.ContainsFunc(raw, unicode.IsControl) {
		return "", errors.New("invalid base url")
	}
	u, err := url.Parse(raw)
	if err != nil || !strings.EqualFold(u.Scheme, "https") || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || strings.HasSuffix(u.Host, ":") {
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
