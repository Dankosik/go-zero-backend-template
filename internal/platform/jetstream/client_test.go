package jetstream

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"
)

func TestConfigRequiresOneTLSAuthorityAndRoleInbox(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/material"
	if err := os.WriteFile(path, []byte("synthetic-secret-marker"), 0o600); err != nil {
		t.Fatal(err)
	}
	good := Config{URL: "tls://localhost:4222", CAFile: path, CertFile: path, KeyFile: path, InboxPrefix: "_INBOX.example"}
	for _, validURL := range []string{
		"tls://localhost:4222",
		"tls://broker.test:4222",
		"tls://BROKER.test:4222",
		"tls://localhost:04222",
		"tls://127.0.0.1:4222",
		"tls://[2001:db8::1]:4222",
	} {
		cfg := good
		cfg.URL = validURL
		if !cfg.valid() {
			t.Fatalf("valid URL %q rejected", validURL)
		}
	}
	for _, bad := range []string{
		"nats://localhost:4222", "TLS://localhost:4222", "tls://u:synthetic-secret-marker@localhost:4222",
		"tls://localhost:0", "tls://localhost:000", "tls://localhost:65536", "tls://localhost:065536",
		"tls://localhost:4222?x=y", "tls://localhost:4222/path", "tls://localhost:4222#frag",
		"tls://localhost:4222,tls://other:4222",
		"tls://0.0.0.0:4222", "tls://[::]:4222", "tls://[::ffff:127.0.0.1]:4222",
		"tls://127.1:4222", "tls://300.0.0.1:4222",
		"tls://*.broker.test:4222", "tls://broker..test:4222", "tls://broker.:4222",
		"tls://bro\u212aer.test:4222",
	} {
		cfg := good
		cfg.URL = bad
		if err := failedOpen(t, t.Context(), cfg); !errors.Is(err, ErrConfig) {
			t.Fatalf("invalid address %q was accepted: %v", bad, err)
		}
	}
	for _, prefix := range []string{"", "_INBOX", "_INBOX.*", "_INBOX.other.>", "_INBOX.example\r\n"} {
		cfg := good
		cfg.InboxPrefix = prefix
		if err := failedOpen(t, t.Context(), cfg); !errors.Is(err, ErrConfig) {
			t.Fatal("invalid reply prefix was accepted")
		}
	}
	if err := failedOpen(t, t.Context(), good); !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() {
		t.Fatal("invalid PEM must return a bounded error")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := failedOpen(t, cancelled, good); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := failedOpen(t, cancelled, Config{}); !errors.Is(err, context.Canceled) || errors.Is(err, ErrConfig) {
		t.Fatal("pre-canceled context with invalid config must return context.Canceled")
	}
}

func TestEffectivePullBudget(t *testing.T) {
	cfg := js.ConsumerConfig{
		MaxDeliver: 3, AckWait: time.Second, BackOff: []time.Duration{time.Second, 2 * time.Second},
		MaxRequestBatch: 1, MaxRequestMaxBytes: DefaultMaxRequestBytes, MaxRequestExpires: 5 * time.Second, MaxAckPending: DefaultMaxAckPending,
	}
	spec := func(budget time.Duration) ConsumerSpec {
		return ConsumerSpec{HandlerBudget: budget}
	}
	if !validLimits(cfg, spec(time.Second)) || validLimits(cfg, spec(time.Second+1)) || validLimits(cfg, spec(0)) {
		t.Fatal("attempt does not fit the acknowledgement window")
	}
	for _, batch := range []int{-1, 0, 1, 2} {
		cfg.MaxRequestBatch = batch
		if validLimits(cfg, spec(time.Second)) != (batch > 0) {
			t.Fatalf("unexpected admission for max_batch=%d", batch)
		}
	}
	cfg.MaxRequestBatch = 1
	cfg.MaxDeliver = 1
	if validLimits(cfg, spec(time.Second)) {
		t.Fatal("backoff exceeds delivery attempts")
	}
	cfg.MaxDeliver = 3
	cfg.BackOff[1] = time.Millisecond
	if validLimits(cfg, spec(time.Second)) {
		t.Fatal("later attempt could expire during processing")
	}
	cfg.BackOff[0] = time.Second / 2
	if validLimits(cfg, spec(time.Millisecond)) {
		t.Fatal("acknowledgement window and backoff disagree")
	}
}

func TestPublishRequiresStableIdentity(t *testing.T) {
	var c Client
	validMsg := nats.NewMsg("sample.created.v1")
	validMsg.Header.Set("ce-id", "a")
	validMsg.Header.Set(js.MsgIDHeader, "a")
	if _, err := c.Publish(t.Context(), "", validMsg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted an empty stream")
	}
	if _, err := c.Publish(t.Context(), "SAMPLE", nil); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted a nil message")
	}
	msg := nats.NewMsg("sample.created.v1")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted missing IDs")
	}
	msg.Header.Set("ce-id", "a")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted missing Nats-Msg-Id")
	}
	msg.Header.Del("ce-id")
	msg.Header.Set(js.MsgIDHeader, "a")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted missing ce-id")
	}
	msg.Header.Set("ce-id", "a")
	msg.Header.Set(js.MsgIDHeader, "b")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted conflicting IDs")
	}
	msg.Header.Set(js.MsgIDHeader, "a")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("zero client Publish got %v, want ErrUnavailable", err)
	}
	for _, key := range []string{"ce-id", js.MsgIDHeader} {
		for _, ids := range [][]string{{"a", "b"}, {}} {
			msg.Header[key] = ids
			if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
				t.Errorf("Publish with %s=%q got %v, want ErrConfig", key, ids, err)
			}
		}
		msg.Header.Set(key, "a")
	}
	var nilClient *Client
	if _, err := nilClient.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("nil client Publish got %v, want ErrUnavailable", err)
	}
	spec := ConsumerSpec{
		Stream:        "SAMPLE",
		Durable:       "DURABLE",
		Subject:       "sample.created.v1",
		HandlerBudget: time.Second,
	}
	if _, err := c.Bind(t.Context(), spec); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("zero client Bind got %v, want ErrUnavailable", err)
	}
	if _, err := nilClient.Bind(t.Context(), spec); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("nil client Bind got %v, want ErrUnavailable", err)
	}
	if err := c.Drain(t.Context()); !errors.Is(err, ErrDrain) {
		t.Fatalf("zero client Drain got %v, want ErrDrain", err)
	}
	if err := nilClient.Drain(t.Context()); !errors.Is(err, ErrDrain) {
		t.Fatalf("nil client Drain got %v, want ErrDrain", err)
	}
}

type stubJS struct {
	js.JetStream
	publishFn  func(context.Context, *nats.Msg, ...js.PublishOpt) (*js.PubAck, error)
	consumerFn func(context.Context, string, string) (js.Consumer, error)
}

func (s *stubJS) PublishMsg(ctx context.Context, msg *nats.Msg, opts ...js.PublishOpt) (*js.PubAck, error) {
	return s.publishFn(ctx, msg, opts...)
}

func (s *stubJS) Consumer(ctx context.Context, stream, consumer string) (js.Consumer, error) {
	return s.consumerFn(ctx, stream, consumer)
}

type stubConsumer struct {
	js.Consumer
	cfg     js.ConsumerConfig
	nilInfo bool
}

func (s *stubConsumer) CachedInfo() *js.ConsumerInfo {
	if s.nilInfo {
		return nil
	}
	return &js.ConsumerInfo{Config: s.cfg}
}

func TestPublishOutcomes(t *testing.T) {
	validMsg := func() *nats.Msg {
		msg := nats.NewMsg("sample.created.v1")
		msg.Header.Set("ce-id", "evt-1")
		msg.Header.Set(js.MsgIDHeader, "evt-1")
		return msg
	}

	t.Run("unconfirmed_after_publish_timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			c := &Client{JS: &stubJS{publishFn: func(ctx context.Context, _ *nats.Msg, _ ...js.PublishOpt) (*js.PubAck, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}}}
			if _, err := c.Publish(t.Context(), "SAMPLE", validMsg()); !errors.Is(err, ErrUnconfirmed) {
				t.Fatalf("Publish returned %v, want ErrUnconfirmed", err)
			}
			if elapsed := time.Since(start); elapsed != 3*time.Second {
				t.Fatalf("publish budget = %v, want 3s", elapsed)
			}
		})
	})
	t.Run("valid_ack", func(t *testing.T) {
		want := &js.PubAck{Stream: "SAMPLE", Sequence: 7}
		c := &Client{JS: &stubJS{publishFn: func(context.Context, *nats.Msg, ...js.PublishOpt) (*js.PubAck, error) {
			return want, nil
		}}}
		got, err := c.Publish(t.Context(), "SAMPLE", validMsg())
		if err != nil || got != want {
			t.Fatalf("Publish = (%v, %v), want (%v, nil)", got, err, want)
		}
	})

	for _, tc := range []struct {
		name      string
		cancelCtx bool
		ack       *js.PubAck
		pubErr    error
		wantErr   error
	}{
		{"no_stream_response", false, nil, js.ErrNoStreamResponse, ErrUnavailable},
		{"reconnect_buf_exceeded", false, nil, nats.ErrReconnectBufExceeded, ErrUnavailable},
		{"api_4xx_with_error_code", false, nil, &js.APIError{Code: 400, ErrorCode: 10060}, ErrRejected},
		{"api_4xx_zero_error_code", false, nil, &js.APIError{Code: 400, ErrorCode: 0}, ErrUnconfirmed},
		{"api_5xx_error", false, nil, &js.APIError{Code: 500, ErrorCode: 10077}, ErrUnconfirmed},
		{"api_3xx_error", false, nil, &js.APIError{Code: 399, ErrorCode: 10060}, ErrUnconfirmed},
		{"canceled_context", true, nil, errors.New("aborted"), context.Canceled},
		{"unknown_publish_error", false, nil, errors.New("transport reset"), ErrUnconfirmed},
		{"nil_ack", false, nil, nil, ErrUnconfirmed},
		{"wrong_ack_stream", false, &js.PubAck{Stream: "OTHER", Sequence: 1}, nil, ErrUnconfirmed},
		{"zero_ack_sequence", false, &js.PubAck{Stream: "SAMPLE", Sequence: 0}, nil, ErrUnconfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelCtx {
				cancel()
			}
			c := &Client{JS: &stubJS{publishFn: func(context.Context, *nats.Msg, ...js.PublishOpt) (*js.PubAck, error) {
				return tc.ack, tc.pubErr
			}}}
			if _, err := c.Publish(ctx, "SAMPLE", validMsg()); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Publish(%s) = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestBindValidation(t *testing.T) {
	baseSpec := func() ConsumerSpec {
		return ConsumerSpec{
			Stream:        "ORDERS",
			Durable:       "AUDIT_ORDER_DRAFTED",
			Subject:       "orders.drafted.v1",
			HandlerBudget: time.Second,
		}
	}
	baseCfg := func() js.ConsumerConfig {
		return js.ConsumerConfig{
			Durable:            "AUDIT_ORDER_DRAFTED",
			FilterSubject:      "orders.drafted.v1",
			AckPolicy:          js.AckExplicitPolicy,
			DeliverPolicy:      js.DeliverAllPolicy,
			AckWait:            time.Second,
			BackOff:            []time.Duration{time.Second, 2 * time.Second},
			MaxDeliver:         3,
			MaxRequestBatch:    1,
			MaxRequestMaxBytes: DefaultMaxRequestBytes,
			MaxRequestExpires:  5 * time.Second,
			MaxAckPending:      DefaultMaxAckPending,
		}
	}

	t.Run("consumer_lookup_error", func(t *testing.T) {
		c := &Client{JS: &stubJS{consumerFn: func(context.Context, string, string) (js.Consumer, error) {
			return nil, js.ErrConsumerNotFound
		}}}
		if _, err := c.Bind(t.Context(), baseSpec()); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Bind lookup error = %v, want ErrUnavailable", err)
		}
	})

	t.Run("nil_cached_info", func(t *testing.T) {
		c := &Client{JS: &stubJS{consumerFn: func(context.Context, string, string) (js.Consumer, error) {
			return &stubConsumer{nilInfo: true}, nil
		}}}
		if _, err := c.Bind(t.Context(), baseSpec()); !errors.Is(err, ErrConsumer) {
			t.Fatalf("Bind nil cached info = %v, want ErrConsumer", err)
		}
	})

	for _, tc := range []struct {
		name   string
		modify func(*ConsumerSpec, *js.ConsumerConfig)
	}{
		{"valid_with_backoff", func(*ConsumerSpec, *js.ConsumerConfig) {}},
		{"valid_without_backoff", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.BackOff = nil }},
		{"valid_backoff_len_equals_max_deliver", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 2 }},
		{"valid_smaller_max_request_bytes", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestMaxBytes = 64 << 10 }},
		{"valid_custom_limits", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) {
			spec.MaxAckPending = 16
			spec.MaxRequestBytes = 1 << 20
			cfg.MaxAckPending = 16
			cfg.MaxRequestMaxBytes = 1 << 20
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := baseSpec()
			cfg := baseCfg()
			tc.modify(&spec, &cfg)
			want := &stubConsumer{cfg: cfg}
			c := &Client{JS: &stubJS{consumerFn: func(context.Context, string, string) (js.Consumer, error) {
				return want, nil
			}}}
			got, err := c.Bind(t.Context(), spec)
			if err != nil || got != want {
				t.Fatalf("Bind(%s) = (%v, %v), want (%v, nil)", tc.name, got, err, want)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		modify func(*ConsumerSpec, *js.ConsumerConfig)
	}{
		{"durable_mismatch", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.Durable = "OTHER" }},
		{"memory_storage", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MemoryStorage = true }},
		{"empty_spec_subject", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) { spec.Subject = ""; cfg.FilterSubject = "" }},
		{"filter_subject_mismatch", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.FilterSubject = "orders.other.v1" }},
		{"filter_subjects_non_empty", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.FilterSubjects = []string{spec.Subject} }},
		{"ack_policy_none", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.AckPolicy = js.AckNonePolicy }},
		{"ack_policy_all", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.AckPolicy = js.AckAllPolicy }},
		{"deliver_policy_new", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.DeliverPolicy = js.DeliverNewPolicy }},
		{"headers_only", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.HeadersOnly = true }},
		{"inactive_threshold_set", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.InactiveThreshold = time.Minute }},
		{"zero_handler_budget", func(spec *ConsumerSpec, _ *js.ConsumerConfig) { spec.HandlerBudget = 0 }},
		{"negative_handler_budget", func(spec *ConsumerSpec, _ *js.ConsumerConfig) { spec.HandlerBudget = -time.Second }},
		{"negative_max_ack_pending_spec", func(spec *ConsumerSpec, _ *js.ConsumerConfig) { spec.MaxAckPending = -1 }},
		{"negative_max_request_bytes_spec", func(spec *ConsumerSpec, _ *js.ConsumerConfig) { spec.MaxRequestBytes = -1 }},
		{"max_deliver_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 0; cfg.BackOff = nil }},
		{"backoff_exceeds_max_deliver", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 1 }},
		{"max_request_batch_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestBatch = 0 }},
		{"max_request_bytes_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestMaxBytes = 0 }},
		{"max_request_bytes_over_default", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestMaxBytes = DefaultMaxRequestBytes + 1 }},
		{"max_request_bytes_over_custom", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) {
			spec.MaxRequestBytes = 64 << 10
			cfg.MaxRequestMaxBytes = (64 << 10) + 1
		}},
		{"max_request_expires_below_1s", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestExpires = 500 * time.Millisecond }},
		{"max_ack_pending_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxAckPending = 0 }},
		{"max_ack_pending_over_default", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxAckPending = DefaultMaxAckPending + 1 }},
		{"max_ack_pending_over_custom", func(spec *ConsumerSpec, cfg *js.ConsumerConfig) {
			spec.MaxAckPending = 8
			cfg.MaxAckPending = 9
		}},
		{"ack_wait_differs_from_first_backoff", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.AckWait = 2 * time.Second }},
		{"backoff_entry_below_budget", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) {
			cfg.BackOff = []time.Duration{time.Second, time.Second - time.Millisecond}
		}},
		{"ack_wait_below_budget_without_backoff", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) {
			cfg.BackOff = nil
			cfg.AckWait = time.Second - time.Millisecond
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := baseSpec()
			cfg := baseCfg()
			tc.modify(&spec, &cfg)
			c := &Client{JS: &stubJS{consumerFn: func(context.Context, string, string) (js.Consumer, error) {
				return &stubConsumer{cfg: cfg}, nil
			}}}
			if _, err := c.Bind(t.Context(), spec); !errors.Is(err, ErrConsumer) {
				t.Fatalf("Bind(%s) = %v, want ErrConsumer", tc.name, err)
			}
		})
	}
}

func writeTestCertFiles(t *testing.T) (caFile, certFile, keyFile string) {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-client"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	caFile = filepath.Join(dir, "ca.pem")
	certFile = filepath.Join(dir, "client.pem")
	keyFile = filepath.Join(dir, "client.key")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})
	if err := os.WriteFile(caFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile, certFile, keyFile
}

func startTLSStallStub(t *testing.T) (cfg Config, accepts *atomic.Int32, helloSeen <-chan struct{}) {
	t.Helper()
	caFile, certFile, keyFile := writeTestCertFiles(t)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var count atomic.Int32
	seen := make(chan struct{}, 1)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			count.Add(1)
			wg.Go(func() {
				defer conn.Close()
				const info = `INFO {"server_id":"stub","version":"2.15.4","proto":1,"max_payload":131072,"headers":true,"tls_required":true}` + "\r\n"
				if _, err := io.WriteString(conn, info); err != nil {
					return
				}
				var hdr [5]byte
				if _, err := io.ReadFull(conn, hdr[:]); err != nil || hdr[0] != 0x16 {
					return
				}
				select {
				case seen <- struct{}{}:
				default:
				}
				<-stop
			})
		}
	})
	t.Cleanup(func() {
		close(stop)
		_ = ln.Close()
		wg.Wait()
	})
	return Config{
		URL:         "tls://" + ln.Addr().String(),
		CAFile:      caFile,
		CertFile:    certFile,
		KeyFile:     keyFile,
		InboxPrefix: "_INBOX.example",
	}, &count, seen
}

func failedOpen(t *testing.T, ctx context.Context, cfg Config) error {
	t.Helper()
	c, err := Open(ctx, cfg)
	requireNoClient(t, c)
	return err
}

func requireNoClient(t *testing.T, c *Client) {
	t.Helper()
	if c != nil {
		if c.Conn != nil {
			t.Cleanup(c.Conn.Close)
		}
		t.Fatal("failed Open returned a non-nil client")
	}
}

type pendingDeadline struct {
	context.Context
	deadline time.Time
}

func (c pendingDeadline) Deadline() (time.Time, bool) { return c.deadline, true }

func TestOpenTCPDialAndTLSCancellation(t *testing.T) {
	cfg, accepts, helloSeen := startTLSStallStub(t)

	t.Run("cancel_before_connect", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		tcp := &net.Dialer{ControlContext: func(dial context.Context, _, _ string, _ syscall.RawConn) error {
			cancel()
			return dial.Err()
		}}
		c, err := openWithDialer(ctx, cfg, tcp, openTimeout)
		requireNoClient(t, c)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TCP cancellation = %v, want context.Canceled", err)
		}
	})

	for _, tc := range []struct {
		name  string
		cause error
		want  error
	}{
		{"socket_deadline_before_parent_timer", os.ErrDeadlineExceeded, context.DeadlineExceeded},
		{"refused_before_parent_timer", syscall.ECONNREFUSED, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := pendingDeadline{t.Context(), time.Now().Add(100 * time.Millisecond)}
			tcp := &net.Dialer{ControlContext: func(dial context.Context, _, _ string, _ syscall.RawConn) error {
				deadline, ok := dial.Deadline()
				if !ok || !deadline.Equal(ctx.deadline) {
					t.Errorf("dial deadline = %v, want %v", deadline, ctx.deadline)
				}
				time.Sleep(time.Until(ctx.deadline))
				return tc.cause
			}}
			c, err := openWithDialer(ctx, cfg, tcp, openTimeout)
			requireNoClient(t, c)
			if ctx.Err() != nil || !errors.Is(err, tc.want) {
				t.Fatalf("TCP dial = %v with parent %v, want %v", err, ctx.Err(), tc.want)
			}
		})
	}
	if got := accepts.Load(); got != 0 {
		t.Fatalf("accepted %d connections during failed TCP dials", got)
	}

	t.Run("tls_handshake_canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		var client *Client
		go func() {
			c, err := Open(ctx, cfg)
			client = c
			done <- err
		}()
		select {
		case <-helloSeen:
		case <-time.After(2 * time.Second):
			t.Fatal("Open did not reach TLS ClientHello")
		}
		start := time.Now()
		cancel()
		err := <-done
		requireNoClient(t, client)
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("TLS cancel = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("TLS cancel took %v", elapsed)
		}
	})

	t.Run("tls_handshake_internal_timeout_with_live_parent", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		c, err := openWithDialer(ctx, cfg, &net.Dialer{}, 150*time.Millisecond)
		requireNoClient(t, c)
		if ctx.Err() != nil {
			t.Fatalf("parent ended unexpectedly: %v", ctx.Err())
		}
		if !errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("internal timeout = %v, want ErrUnavailable", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("internal timeout elapsed = %v", elapsed)
		}
	})
}
