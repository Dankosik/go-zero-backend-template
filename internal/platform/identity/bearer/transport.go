package identity

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"time"
)

func newTrustClient(cfg Config) (*http.Transport, http.Client) {
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: cfg.Roots.Clone(), MinVersion: tls.VersionTLS13},
		Proxy:           nil,
		IdleConnTimeout: 90 * time.Second,
	}
	client := http.Client{
		Transport:     transport,
		Timeout:       cfg.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return transport, client
}

type closedTransport struct{}

func (closedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, ErrUnavailable
}

type cancelBody struct {
	io.ReadCloser
	stop   func() bool
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	b.stop()
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

type trustTransport struct {
	ctx      context.Context //nolint:containedctx // Trust lifecycle context checked during RoundTrip
	base     *http.Transport
	maxBytes int64
}

func (t trustTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	ctx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(t.ctx, cancel) //nolint:contextcheck // cancel in-flight request when Trust.Close cancels lifecycle context
	resp, err := t.base.RoundTrip(r.WithContext(ctx))
	if err != nil {
		stop()
		cancel()
		if t.ctx.Err() != nil {
			t.base.CloseIdleConnections()
			return nil, ErrUnavailable
		}
		return nil, err
	}
	body := io.ReadCloser(&cancelBody{ReadCloser: resp.Body, stop: stop, cancel: cancel})
	if t.ctx.Err() != nil {
		_ = body.Close()
		t.base.CloseIdleConnections()
		return nil, ErrUnavailable
	}
	if t.maxBytes > 0 {
		if resp.ContentLength > t.maxBytes {
			_, _ = io.Copy(io.Discard, io.LimitReader(body, 4<<10))
			_ = body.Close()
			return nil, ErrUnavailable
		}
		body = http.MaxBytesReader(nil, body, t.maxBytes)
	}
	resp.Body = body
	return resp, nil
}

func (t *Trust) boundedClient() *http.Client {
	client := t.client
	client.Transport = trustTransport{ctx: t.ctx, base: t.transport, maxBytes: t.cfg.MaxBytes}
	return &client
}

// Client returns a caller-owned HTTP client with redirects disabled and a wrapper
// around Trust's private transport. The wrapper uses frozen TLS roots and cancels
// requests when Trust closes. Pass timeout <= 0 to use per-request deadlines.
// MaxBytes applies to discovery and JWKS only. Callers set their own response limits.
func (t *Trust) Client(timeout time.Duration) *http.Client {
	if t == nil || t.ctx == nil || t.ctx.Err() != nil {
		return &http.Client{
			Transport:     closedTransport{},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	client := t.client
	client.Timeout = max(0, timeout)
	client.Transport = trustTransport{ctx: t.ctx, base: t.transport}
	return &client
}
