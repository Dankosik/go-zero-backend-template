package jetstream

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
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
		MaxRequestBatch: 1, MaxRequestMaxBytes: 131072, MaxRequestExpires: 5 * time.Second, MaxAckPending: 2,
	}
	if !validLimits(cfg, time.Second) || validLimits(cfg, time.Second+1) || validLimits(cfg, 0) {
		t.Fatal("attempt does not fit the acknowledgement window")
	}
	for _, batch := range []int{-1, 0, 1, 2} {
		cfg.MaxRequestBatch = batch
		if validLimits(cfg, time.Second) != (batch > 0) {
			t.Fatalf("unexpected admission for max_batch=%d", batch)
		}
	}
	cfg.MaxDeliver = 1
	if validLimits(cfg, time.Second) {
		t.Fatal("backoff exceeds delivery attempts")
	}
	cfg.MaxDeliver = 3
	cfg.BackOff[1] = time.Millisecond
	if validLimits(cfg, time.Second) {
		t.Fatal("later attempt could expire during processing")
	}
	cfg.BackOff[0] = time.Second / 2
	if validLimits(cfg, time.Millisecond) {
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
			MaxRequestMaxBytes: maxRequestBytes,
			MaxRequestExpires:  5 * time.Second,
			MaxAckPending:      maxAckPending,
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
		{"max_deliver_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 0; cfg.BackOff = nil }},
		{"backoff_exceeds_max_deliver", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxDeliver = 1 }},
		{"max_request_batch_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestBatch = 0 }},
		{"max_request_bytes_too_small", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestMaxBytes = maxRequestBytes - 1 }},
		{"max_request_bytes_too_large", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestMaxBytes = maxRequestBytes + 1 }},
		{"max_request_expires_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxRequestExpires = 0 }},
		{"max_ack_pending_zero", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxAckPending = 0 }},
		{"max_ack_pending_over_limit", func(_ *ConsumerSpec, cfg *js.ConsumerConfig) { cfg.MaxAckPending = maxAckPending + 1 }},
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

type fakeMode uint8

const (
	fakeHealthy fakeMode = iota
	fakeHoldTLS
	fakeDropAfterConnectPong
	fakeHoldFlush
	fakePermErrOnFlush
	fakeDropDuringFlush
	fakeSlowReconnect
	fakeErrOnDrainUnsub
)

type fakeNATSServer struct {
	ln               net.Listener
	tlsCfg           *tls.Config
	cfg              Config
	mode             fakeMode
	reached          chan struct{}
	release          chan struct{}
	releaseOnce      sync.Once
	clientClosed     chan struct{}
	dropActiveConnCh chan struct{}
	dropActiveOnce   sync.Once
	wg               sync.WaitGroup

	accepts        atomic.Int32
	sawClientHello atomic.Bool
	sawConnect     atomic.Bool
	sawSub         atomic.Bool
	sawFlushPing   atomic.Bool
	sawUnsub       atomic.Bool
}

const fakeInfoLine = `INFO {"server_id":"test","version":"2.15.4","proto":1,"max_payload":131072,"headers":true,"tls_required":true}` + "\r\n"

type testPKI struct {
	serverTLS *tls.Config
	caFile    string
	certFile  string
	keyFile   string
}

func newTestPKI(t *testing.T) testPKI {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caPub, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	writeLeaf := func(name string, serial int64, server bool) (string, string) {
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    caTmpl.NotBefore,
			NotAfter:     caTmpl.NotAfter,
			KeyUsage:     x509.KeyUsageDigitalSignature,
		}
		if server {
			tmpl.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
			tmpl.DNSNames = []string{"localhost"}
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caTmpl, pub, caKey)
		if err != nil {
			t.Fatal(err)
		}
		pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
		if err != nil {
			t.Fatal(err)
		}
		certPath := filepath.Join(dir, name+".pem")
		keyPath := filepath.Join(dir, name+".key")
		if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600); err != nil {
			t.Fatal(err)
		}
		return certPath, keyPath
	}
	srvCertPath, srvKeyPath := writeLeaf("server", 2, true)
	cliCertPath, cliKeyPath := writeLeaf("client", 3, false)
	srvCert, err := tls.LoadX509KeyPair(srvCertPath, srvKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("failed to parse CA")
	}
	return testPKI{
		serverTLS: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{srvCert},
			ClientCAs:    pool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		},
		caFile:   caFile,
		certFile: cliCertPath,
		keyFile:  cliKeyPath,
	}
}

func startFakeNATS(t *testing.T, pki testPKI, mode fakeMode) *fakeNATSServer {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeNATSServer{
		ln:     ln,
		tlsCfg: pki.serverTLS,
		cfg: Config{
			URL:         "tls://" + ln.Addr().String(),
			CAFile:      pki.caFile,
			CertFile:    pki.certFile,
			KeyFile:     pki.keyFile,
			InboxPrefix: "_INBOX.example",
		},
		mode:             mode,
		reached:          make(chan struct{}, 1),
		release:          make(chan struct{}),
		clientClosed:     make(chan struct{}, 1),
		dropActiveConnCh: make(chan struct{}),
	}
	s.wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			attempt := s.accepts.Add(1)
			s.wg.Go(func() {
				s.handle(conn, attempt)
			})
		}
	})
	t.Cleanup(s.close)
	return s
}

func (s *fakeNATSServer) close() {
	s.unblock()
	s.dropFirstConn()
	_ = s.ln.Close()
	s.wg.Wait()
}

func (s *fakeNATSServer) unblock() {
	s.releaseOnce.Do(func() { close(s.release) })
}

func (s *fakeNATSServer) dropFirstConn() {
	s.dropActiveOnce.Do(func() { close(s.dropActiveConnCh) })
}

func (s *fakeNATSServer) signalReached() {
	select {
	case s.reached <- struct{}{}:
	default:
	}
}

func (s *fakeNATSServer) waitReached(t *testing.T) {
	t.Helper()
	select {
	case <-s.reached:
	case <-time.After(2 * time.Second):
		t.Fatal("Open did not reach expected protocol stage")
	}
}

func (s *fakeNATSServer) waitClientClosed(t *testing.T) {
	t.Helper()
	select {
	case <-s.clientClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("client connection remained open after failed Open")
	}
}

func (s *fakeNATSServer) handle(raw net.Conn, attempt int32) {
	defer func() {
		_ = raw.Close()
		select {
		case s.clientClosed <- struct{}{}:
		default:
		}
	}()
	if s.mode == fakeSlowReconnect && attempt > 1 {
		select {
		case <-time.After(350 * time.Millisecond):
		case <-s.release:
			return
		}
	}
	if _, err := io.WriteString(raw, fakeInfoLine); err != nil {
		return
	}
	if s.mode == fakeHoldTLS {
		var hdr [5]byte
		if _, err := io.ReadFull(raw, hdr[:]); err != nil || hdr[0] != 0x16 {
			return
		}
		s.sawClientHello.Store(true)
		s.signalReached()
		s.waitEOFOrRelease(raw)
		return
	}
	tc := tls.Server(raw, s.tlsCfg)
	if err := tc.Handshake(); err != nil {
		return
	}
	defer func() { _ = tc.Close() }()
	r := bufio.NewReader(tc)
	line, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "CONNECT ") {
		return
	}
	s.sawConnect.Store(true)
	line, err = r.ReadString('\n')
	if err != nil || line != "PING\r\n" {
		return
	}
	if _, err := io.WriteString(tc, "PONG\r\n"); err != nil {
		return
	}
	if s.mode == fakeDropAfterConnectPong {
		s.signalReached()
		return
	}
	if s.mode == fakeSlowReconnect && attempt > 1 {
		s.servePingPong(r, tc, false)
		return
	}
	line, err = r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "SUB "+s.cfg.InboxPrefix+".") {
		return
	}
	fields := strings.Fields(line)
	subSubject := "_INBOX.example.test"
	if len(fields) >= 2 {
		subSubject = fields[1]
	}
	s.sawSub.Store(true)
	line, err = r.ReadString('\n')
	if err != nil || line != "PING\r\n" {
		return
	}
	s.sawFlushPing.Store(true)
	switch s.mode {
	case fakeDropDuringFlush:
		s.signalReached()
		return
	case fakePermErrOnFlush:
		_, _ = io.WriteString(tc, "-ERR 'Permissions Violation for Subscription to \""+subSubject+"\"'\r\nPONG\r\n")
		s.waitEOFOrRelease(tc)
		return
	case fakeHoldFlush:
		s.signalReached()
		s.waitEOFOrRelease(tc)
		_, _ = io.WriteString(tc, "PONG\r\n")
		return
	case fakeHealthy, fakeSlowReconnect, fakeErrOnDrainUnsub:
		if _, err := io.WriteString(tc, "PONG\r\n"); err != nil {
			return
		}
		s.servePingPong(r, tc, s.mode == fakeSlowReconnect && attempt == 1)
	default:
		return
	}
}

func (s *fakeNATSServer) servePingPong(r *bufio.Reader, tc net.Conn, dropOnSignal bool) {
	if dropOnSignal {
		done := make(chan struct{})
		var watchWG sync.WaitGroup
		watchWG.Go(func() {
			select {
			case <-s.dropActiveConnCh:
				_ = tc.Close()
			case <-done:
			}
		})
		defer func() {
			close(done)
			watchWG.Wait()
		}()
	}
	unsubs := 0
	for {
		next, err := r.ReadString('\n')
		if err != nil {
			return
		}
		switch {
		case strings.HasPrefix(next, "UNSUB "):
			unsubs++
			s.sawUnsub.Store(true)
			if s.mode == fakeErrOnDrainUnsub && unsubs > 1 {
				if _, err := io.WriteString(tc, "-ERR 'Maximum Subscriptions Exceeded'\r\n"); err != nil {
					return
				}
			}
		case strings.HasPrefix(next, "PUB forbidden.perm "):
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
			if _, err := io.WriteString(tc, "-ERR 'Permissions Violation for Publish to \"forbidden.perm\"'\r\n"); err != nil {
				return
			}
		case strings.HasPrefix(next, "PUB transient.maxsubs "):
			if _, err := r.ReadString('\n'); err != nil {
				return
			}
			if _, err := io.WriteString(tc, "-ERR 'Maximum Subscriptions Exceeded'\r\n"); err != nil {
				return
			}
		case next == "PING\r\n":
			if _, err := io.WriteString(tc, "PONG\r\n"); err != nil {
				return
			}
		}
	}
}

func (s *fakeNATSServer) waitEOFOrRelease(conn net.Conn) {
	eof := make(chan struct{})
	go func() {
		defer close(eof)
		var buf [1]byte
		for {
			if _, err := conn.Read(buf[:]); err != nil {
				return
			}
		}
	}()
	select {
	case <-eof:
	case <-s.release:
		_ = conn.SetReadDeadline(time.Now())
		<-eof
	}
}

type openResult struct {
	client *Client
	err    error
}

func startOpen(t *testing.T, ctx context.Context, cfg Config) <-chan openResult {
	t.Helper()
	done := make(chan openResult, 1)
	var opened atomic.Pointer[Client]
	var wg sync.WaitGroup
	wg.Go(func() {
		c, err := Open(ctx, cfg)
		if c != nil {
			opened.Store(c)
		}
		done <- openResult{c, err}
	})
	t.Cleanup(func() {
		wg.Wait()
		if c := opened.Load(); c != nil && c.Conn != nil {
			c.Conn.Close()
		}
	})
	return done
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

func TestOpenTCPDial(t *testing.T) {
	srv := startFakeNATS(t, newTestPKI(t), fakeHealthy)
	t.Run("cancel_before_connect", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		tcp := &net.Dialer{ControlContext: func(dial context.Context, _, _ string, _ syscall.RawConn) error {
			cancel()
			return dial.Err()
		}}
		c, err := openWithDialer(ctx, srv.cfg, tcp, openTimeout)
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
			c, err := openWithDialer(ctx, srv.cfg, tcp, openTimeout)
			requireNoClient(t, c)
			if ctx.Err() != nil || !errors.Is(err, tc.want) {
				t.Fatalf("TCP dial = %v with parent %v, want %v", err, ctx.Err(), tc.want)
			}
		})
	}
	if got := srv.accepts.Load(); got != 0 {
		t.Fatalf("accepted %d connections during failed TCP dials", got)
	}
}

func TestOpenHealthyControlAndDrain(t *testing.T) {
	srv := startFakeNATS(t, newTestPKI(t), fakeHealthy)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	c, err := Open(ctx, srv.cfg)
	if err != nil {
		t.Fatalf("healthy Open failed: %v", err)
	}
	defer c.Conn.Close()
	if c.Conn.Opts.Timeout != openTimeout || c.Conn.Opts.MaxReconnect != -1 || c.Conn.Opts.ReconnectBufSize != -1 || !c.Conn.Opts.SkipHostLookup {
		t.Fatalf("unexpected client options: timeout=%v maxReconnect=%d bufSize=%d skipHostLookup=%v",
			c.Conn.Opts.Timeout, c.Conn.Opts.MaxReconnect, c.Conn.Opts.ReconnectBufSize, c.Conn.Opts.SkipHostLookup)
	}
	if c.Conn.NumSubscriptions() != 0 {
		t.Fatalf("probe subscription leaked: count=%d", c.Conn.NumSubscriptions())
	}
	drainCtx, drainCancel := context.WithTimeout(t.Context(), time.Second)
	defer drainCancel()
	if err := c.Drain(drainCtx); err != nil {
		t.Fatalf("Drain failed: %v", err)
	}
	srv.waitClientClosed(t)
	if !srv.sawConnect.Load() || !srv.sawSub.Load() || !srv.sawFlushPing.Load() || !srv.sawUnsub.Load() {
		t.Fatalf("incomplete healthy exchange: connect=%v sub=%v ping=%v unsub=%v",
			srv.sawConnect.Load(), srv.sawSub.Load(), srv.sawFlushPing.Load(), srv.sawUnsub.Load())
	}
}

func TestOpenHostnameResolvesWithSkipHostLookup(t *testing.T) {
	srv := startFakeNATS(t, newTestPKI(t), fakeHealthy)
	cfg := srv.cfg
	cfg.URL = strings.Replace(cfg.URL, "127.0.0.1:", "LocalHost:0", 1)
	c, err := Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("hostname Open failed: %v", err)
	}
	defer c.Conn.Close()
	drainCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := c.Drain(drainCtx); err != nil {
		t.Fatalf("hostname Drain failed: %v", err)
	}
}

func TestOpenReconnectOutlivesStartupDeadline(t *testing.T) {
	srv := startFakeNATS(t, newTestPKI(t), fakeSlowReconnect)
	startup, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	c, err := Open(startup, srv.cfg)
	cancel()
	if err != nil {
		t.Fatalf("initial Open failed: %v", err)
	}
	defer c.Conn.Close()
	changes := c.Conn.StatusChanged(nats.RECONNECTING, nats.CONNECTED)
	defer c.Conn.RemoveStatusListener(changes)
	srv.dropFirstConn()
	for _, want := range []nats.Status{nats.RECONNECTING, nats.CONNECTED} {
		select {
		case got := <-changes:
			if got != want {
				t.Fatalf("status = %s, want %s", got, want)
			}
		case <-time.After(6 * time.Second):
			t.Fatalf("timed out waiting for %s", want)
		}
	}
	if err := c.Conn.FlushTimeout(time.Second); err != nil {
		t.Fatalf("post-reconnect Flush failed: %v", err)
	}
}

func TestOpenCancellationAndDeadline(t *testing.T) {
	pki := newTestPKI(t)
	for _, stage := range []struct {
		name  string
		mode  fakeMode
		check func(*testing.T, *fakeNATSServer)
	}{
		{
			name: "tls_handshake",
			mode: fakeHoldTLS,
			check: func(t *testing.T, s *fakeNATSServer) {
				t.Helper()
				if !s.sawClientHello.Load() || s.sawConnect.Load() {
					t.Fatal("did not stall inside TLS handshake")
				}
			},
		},
		{
			name: "flush",
			mode: fakeHoldFlush,
			check: func(t *testing.T, s *fakeNATSServer) {
				t.Helper()
				if !s.sawConnect.Load() || !s.sawSub.Load() || !s.sawFlushPing.Load() {
					t.Fatal("did not reach Flush stage")
				}
			},
		},
	} {
		for _, tc := range []struct {
			suffix  string
			timeout time.Duration
			wantErr error
		}{
			{"canceled", 0, context.Canceled},
			{"deadline", 200 * time.Millisecond, context.DeadlineExceeded},
		} {
			t.Run(stage.name+"_"+tc.suffix, func(t *testing.T) {
				srv := startFakeNATS(t, pki, stage.mode)
				var ctx context.Context
				var cancel context.CancelFunc
				if tc.timeout > 0 {
					ctx, cancel = context.WithTimeout(t.Context(), tc.timeout)
				} else {
					ctx, cancel = context.WithCancel(t.Context())
				}
				defer cancel()
				start := time.Now()
				done := startOpen(t, ctx, srv.cfg)
				srv.waitReached(t)
				stage.check(t, srv)
				if tc.timeout == 0 {
					start = time.Now()
					cancel()
				}
				result := <-done
				requireNoClient(t, result.client)
				if !errors.Is(result.err, tc.wantErr) || errors.Is(result.err, ErrUnavailable) {
					t.Fatalf("%s_%s = %v, want %v", stage.name, tc.suffix, result.err, tc.wantErr)
				}
				if elapsed := time.Since(start); elapsed >= time.Second {
					t.Fatalf("%s_%s took %v", stage.name, tc.suffix, elapsed)
				}
				srv.waitClientClosed(t)
				srv.unblock()
				if got := srv.accepts.Load(); got != 1 {
					t.Fatalf("%s_%s accepted %d connections, want 1", stage.name, tc.suffix, got)
				}
			})
		}
	}
}

func TestOpenDropAfterConnectPongReturnsUnavailable(t *testing.T) {
	pki := newTestPKI(t)
	for i := range 8 {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			srv := startFakeNATS(t, pki, fakeDropAfterConnectPong)
			ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
			defer cancel()
			start := time.Now()
			err := failedOpen(t, ctx, srv.cfg)
			elapsed := time.Since(start)
			if !srv.sawConnect.Load() {
				t.Fatal("did not reach CONNECT PONG")
			}
			if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() ||
				errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("post-connect drop = %v (elapsed %v), want ErrUnavailable", err, elapsed)
			}
			if elapsed >= time.Second {
				t.Fatalf("post-connect drop hung %v, expected prompt ErrUnavailable", elapsed)
			}
		})
	}
}

func TestOpenBrokerFailuresReturnUnavailable(t *testing.T) {
	pki := newTestPKI(t)
	for _, tc := range []struct {
		name string
		mode fakeMode
	}{
		{"permission_violation", fakePermErrOnFlush},
		{"broker_drop_during_flush", fakeDropDuringFlush},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := startFakeNATS(t, pki, tc.mode)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			start := time.Now()
			err := failedOpen(t, ctx, srv.cfg)
			elapsed := time.Since(start)
			if !srv.sawSub.Load() || !srv.sawFlushPing.Load() {
				t.Fatal("did not reach Flush stage")
			}
			if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() ||
				errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("%s = %v (elapsed %v), want ErrUnavailable", tc.name, err, elapsed)
			}
			if elapsed >= time.Second {
				t.Fatalf("%s hung %v", tc.name, elapsed)
			}
			srv.waitClientClosed(t)
		})
	}
}

func TestOpenInternalTimeoutWithLiveParent(t *testing.T) {
	t.Parallel()
	const timeout = 150 * time.Millisecond
	srv := startFakeNATS(t, newTestPKI(t), fakeHoldFlush)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	c, err := openWithDialer(ctx, srv.cfg, &net.Dialer{}, timeout)
	requireNoClient(t, c)
	elapsed := time.Since(start)
	if ctx.Err() != nil {
		t.Fatalf("parent ended unexpectedly: %v", ctx.Err())
	}
	if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		t.Fatalf("internal timeout = %v (elapsed %v), want ErrUnavailable", err, elapsed)
	}
	if elapsed < 100*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("internal timeout elapsed = %v, want bounded near %v", elapsed, timeout)
	}
	srv.waitClientClosed(t)
}

func watchAsyncError(c *Client) <-chan struct{} {
	handled := make(chan struct{})
	var once sync.Once
	orig := c.Conn.ErrorHandler()
	c.Conn.SetErrorHandler(func(nc *nats.Conn, sub *nats.Subscription, err error) {
		if orig != nil {
			orig(nc, sub, err)
		}
		once.Do(func() { close(handled) })
	})
	return handled
}

func TestDrainErrorPaths(t *testing.T) {
	pki := newTestPKI(t)

	t.Run("permission_violation_before_drain", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeHealthy)
		c, err := Open(t.Context(), srv.cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Conn.Close()
		handled := watchAsyncError(c)
		if err := c.Conn.Publish("forbidden.perm", nil); err != nil {
			t.Fatal(err)
		}
		if err := c.Conn.FlushTimeout(time.Second); err != nil {
			t.Fatal(err)
		}
		select {
		case <-handled:
		case <-time.After(time.Second):
			t.Fatal("async ErrorHandler did not run before drain")
		}
		if !errors.Is(c.Conn.LastError(), nats.ErrPermissionViolation) {
			t.Fatalf("LastError = %v, want ErrPermissionViolation", c.Conn.LastError())
		}
		drainCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := c.Drain(drainCtx); !errors.Is(err, ErrDrain) {
			t.Fatalf("Drain after permission violation = %v, want ErrDrain", err)
		}
	})

	t.Run("non_permission_error_before_drain_keeps_drain_healthy", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeHealthy)
		c, err := Open(t.Context(), srv.cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Conn.Close()
		handled := watchAsyncError(c)
		if err := c.Conn.Publish("transient.maxsubs", nil); err != nil {
			t.Fatal(err)
		}
		if err := c.Conn.FlushTimeout(time.Second); err != nil {
			t.Fatal(err)
		}
		select {
		case <-handled:
		case <-time.After(time.Second):
			t.Fatal("async ErrorHandler did not run before drain")
		}
		if !errors.Is(c.Conn.LastError(), nats.ErrMaxSubscriptionsExceeded) {
			t.Fatalf("LastError = %v, want ErrMaxSubscriptionsExceeded", c.Conn.LastError())
		}
		drainCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := c.Drain(drainCtx); err != nil {
			t.Fatalf("Drain after non-permission pre-drain error = %v, want nil", err)
		}
	})

	t.Run("non_permission_error_during_drain", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeErrOnDrainUnsub)
		c, err := Open(t.Context(), srv.cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Conn.Close()
		if _, err := c.Conn.Subscribe(c.Conn.NewInbox(), func(*nats.Msg) {}); err != nil {
			t.Fatal(err)
		}
		if err := c.Conn.FlushTimeout(time.Second); err != nil {
			t.Fatal(err)
		}
		drainCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := c.Drain(drainCtx); !errors.Is(err, ErrDrain) {
			t.Fatalf("Drain with error during drain = %v, want ErrDrain", err)
		}
	})

	t.Run("already_closed_connection", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeHealthy)
		c, err := Open(t.Context(), srv.cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.Conn.Close()
		drainCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := c.Drain(drainCtx); !errors.Is(err, ErrDrain) {
			t.Fatalf("Drain on closed connection = %v, want ErrDrain", err)
		}
	})
}
