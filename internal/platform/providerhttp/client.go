package providerhttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"example.com/backend/internal/platform/tlsroots"
)

var (
	ErrConfig           = errors.New("provider HTTP configuration invalid")
	ErrInvalidRequest   = errors.New("provider HTTP request invalid")
	ErrPreSend          = errors.New("provider HTTP request failed before dispatch")
	ErrUnconfirmed      = errors.New("provider HTTP request outcome unconfirmed")
	ErrReadFailed       = errors.New("provider HTTP response read failed")
	ErrResponseTooLarge = errors.New("provider HTTP response exceeds size limit")
)

type ClientConfig struct {
	CAFile  string
	Timeout time.Duration
}

type Response struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

func NewClient(cfg ClientConfig) (*http.Client, error) {
	if cfg.Timeout <= 0 {
		return nil, ErrConfig
	}
	var roots *x509.CertPool
	var err error
	if cfg.CAFile == "" {
		roots, err = x509.SystemCertPool()
	} else {
		roots, err = tlsroots.LoadFile(cfg.CAFile)
	}
	if err != nil {
		return nil, ErrConfig
	}
	const maxIdleConns = 16
	connectTimeout := min(time.Second, cfg.Timeout)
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
		ResponseHeaderTimeout: cfg.Timeout,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          maxIdleConns,
		MaxIdleConnsPerHost:   maxIdleConns,
		IdleConnTimeout:       30 * time.Second,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

func ParseHTTPSBaseURL(raw string) (string, error) {
	if raw == "" || !utf8.ValidString(raw) || strings.ContainsAny(raw, "?#") ||
		strings.ContainsFunc(raw, unicode.IsSpace) || strings.ContainsFunc(raw, unicode.IsControl) {
		return "", ErrConfig
	}
	u, err := url.Parse(raw)
	if err != nil || strings.ToLower(u.Scheme) != "https" || u.Hostname() == "" || u.User != nil ||
		u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || strings.HasSuffix(u.Host, ":") {
		return "", ErrConfig
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 || port[0] == '0' {
			return "", ErrConfig
		}
	}
	u.Scheme = "https"
	u.Host = strings.ToLower(u.Host)
	return strings.TrimRight(u.String(), "/"), nil
}

type bodyReadTracker struct {
	r    *bytes.Reader
	read *atomic.Bool
}

func (b *bodyReadTracker) Read(p []byte) (int, error) {
	b.read.Store(true)
	return b.r.Read(p)
}

func (*bodyReadTracker) Close() error {
	return nil
}

type dispatchObservation struct {
	getConnCalls atomic.Int32
	postConnect  atomic.Bool
	tlsFailedErr atomic.Pointer[error]
}

func (o *dispatchObservation) clientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GetConn: func(string) {
			o.getConnCalls.Add(1)
		},
		GotConn: func(httptrace.GotConnInfo) {
			o.postConnect.Store(true)
		},
		TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
			if err != nil {
				o.tlsFailedErr.CompareAndSwap(nil, &err)
				return
			}
			o.postConnect.Store(true)
		},
		WroteHeaderField: func(string, []string) {
			o.postConnect.Store(true)
		},
		WroteHeaders: func() {
			o.postConnect.Store(true)
		},
		WroteRequest: func(httptrace.WroteRequestInfo) {
			o.postConnect.Store(true)
		},
		GotFirstResponseByte: func() {
			o.postConnect.Store(true)
		},
	}
}

func (o *dispatchObservation) preSendProven(err error) bool {
	if o == nil || err == nil || o.postConnect.Load() || o.getConnCalls.Load() != 1 {
		return false
	}
	if isDialError(err) || isTLSHandshakeError(err) {
		return true
	}
	p := o.tlsFailedErr.Load()
	if p == nil || *p == nil {
		return false
	}
	return !errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) &&
		errors.Is(err, *p)
}

func DoNonEmpty(client *http.Client, req *http.Request, body []byte, maxResponseBytes int64) (Response, error) {
	if client == nil || req == nil || len(body) == 0 ||
		maxResponseBytes <= 0 || maxResponseBytes == math.MaxInt64 ||
		(req.Body != nil && req.Body != http.NoBody) ||
		req.Method == "" || req.Method == http.MethodGet || req.Method == http.MethodHead ||
		req.URL == nil || req.URL.Scheme != "https" || req.URL.Hostname() == "" || req.URL.User != nil {
		return Response{}, ErrInvalidRequest
	}
	ctx := req.Context()
	if ctx.Err() != nil {
		return Response{}, ErrPreSend
	}
	obs := &dispatchObservation{}
	traceCtx := httptrace.WithClientTrace(ctx, obs.clientTrace())
	cloned := req.Clone(traceCtx)
	cloned.Body = &bodyReadTracker{
		r:    bytes.NewReader(bytes.Clone(body)),
		read: &obs.postConnect,
	}
	cloned.ContentLength = int64(len(body))
	cloned.GetBody = nil

	resp, err := client.Do(cloned) //nolint:gosec // G704: caller supplies fixed HTTPS provider endpoint validated via ParseHTTPSBaseURL
	if err != nil {
		if obs.preSendProven(err) {
			return Response{}, ErrPreSend
		}
		return Response{}, ErrUnconfirmed
	}
	defer func() { _ = resp.Body.Close() }()

	out := Response{
		StatusCode: resp.StatusCode,
		Header:     resp.Header,
	}
	raw, readErr := ReadLimit(resp.Body, maxResponseBytes)
	if readErr != nil {
		return out, readErr
	}
	out.Body = raw
	return out, nil
}

func ReadLimit(r io.Reader, maxBytes int64) ([]byte, error) {
	if r == nil {
		return nil, ErrReadFailed
	}
	if maxBytes <= 0 || maxBytes == math.MaxInt64 {
		return nil, ErrInvalidRequest
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, ErrReadFailed
	}
	if int64(len(raw)) > maxBytes {
		return nil, ErrResponseTooLarge
	}
	return raw, nil
}

func isDialError(err error) bool {
	if opErr, ok := errors.AsType[*net.OpError](err); ok && opErr.Op == "dial" {
		return true
	}
	_, dnsErr := errors.AsType[*net.DNSError](err)
	return dnsErr
}

func isTLSHandshakeError(err error) bool {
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
	_, recordErr := errors.AsType[tls.RecordHeaderError](err)
	return recordErr
}
