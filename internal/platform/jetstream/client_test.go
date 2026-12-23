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
	"runtime"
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
	if _, err := c.Publish(t.Context(), "", nil); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted an empty stream")
	}
	msg := nats.NewMsg("sample.created.v1")
	if _, err := c.Publish(t.Context(), "SAMPLE", msg); !errors.Is(err, ErrConfig) {
		t.Fatal("accepted missing IDs")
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
	if _, err := c.Bind(t.Context(), ConsumerSpec{
		Stream:        "SAMPLE",
		Durable:       "DURABLE",
		Subject:       "sample.created.v1",
		HandlerBudget: time.Second,
	}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("zero client Bind got %v, want ErrUnavailable", err)
	}
	if err := c.Drain(t.Context()); !errors.Is(err, ErrDrain) {
		t.Fatalf("zero client Drain got %v, want ErrDrain", err)
	}
	if err := nilClient.Drain(t.Context()); !errors.Is(err, ErrDrain) {
		t.Fatalf("nil client Drain got %v, want ErrDrain", err)
	}
}

type fakeMode uint8

const (
	fakeHealthy fakeMode = iota
	fakeHoldBeforeInfo
	fakeHoldTLS
	fakeHoldConnectPong
	fakeDropAfterConnectPong
	fakeHoldFlush
	fakePermErrOnFlush
	fakePermErrThenDropOnFlush
	fakeDropDuringFlush
	fakeSlowReconnect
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
	if s.mode == fakeHoldBeforeInfo {
		s.signalReached()
		s.waitEOFOrRelease(raw)
		_, _ = io.WriteString(raw, fakeInfoLine)
		return
	}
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
	if s.mode == fakeHoldConnectPong {
		s.signalReached()
		s.waitEOFOrRelease(tc)
		_, _ = io.WriteString(tc, "PONG\r\n")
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
	case fakePermErrThenDropOnFlush:
		_, _ = io.WriteString(tc, "-ERR 'Permissions Violation for Subscription to \""+subSubject+"\"'\r\nPONG\r\n")
		return
	case fakeHoldFlush:
		s.signalReached()
		s.waitEOFOrRelease(tc)
		_, _ = io.WriteString(tc, "PONG\r\n")
		return
	case fakeHealthy, fakeSlowReconnect:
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
		defer close(done)
		go func() {
			select {
			case <-s.dropActiveConnCh:
				_ = tc.Close()
			case <-done:
			}
		}()
	}
	for {
		next, err := r.ReadString('\n')
		if err != nil {
			return
		}
		switch {
		case strings.HasPrefix(next, "UNSUB "):
			s.sawUnsub.Store(true)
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

func startOpen(ctx context.Context, cfg Config) <-chan openResult {
	done := make(chan openResult, 1)
	go func() {
		c, err := Open(ctx, cfg)
		done <- openResult{c, err}
	}()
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
		c, err := openWithDialer(ctx, srv.cfg, tcp)
		requireNoClient(t, c)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TCP cancellation = %v, want context.Canceled", err)
		}
	})
	t.Run("internal_timeout_with_live_parent", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		tcp := &net.Dialer{ControlContext: func(dial context.Context, _, _ string, _ syscall.RawConn) error {
			<-dial.Done()
			return dial.Err()
		}}
		start := time.Now()
		c, err := openWithDialer(ctx, srv.cfg, tcp)
		requireNoClient(t, c)
		if ctx.Err() != nil || !errors.Is(err, ErrUnavailable) || time.Since(start) < openTimeout {
			t.Fatalf("TCP timeout = %v with parent %v after %v", err, ctx.Err(), time.Since(start))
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
			c, err := openWithDialer(ctx, srv.cfg, tcp)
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

func TestOpenCancellationAndDeadline(t *testing.T) {
	pki := newTestPKI(t)

	t.Run("healthy_control_and_drain", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeHealthy)
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		c, err := Open(ctx, srv.cfg)
		if err != nil {
			t.Fatalf("healthy Open failed: %v", err)
		}
		if c.Conn.Opts.Timeout != openTimeout || c.Conn.Opts.MaxReconnect != -1 || c.Conn.Opts.ReconnectBufSize != -1 || !c.Conn.Opts.SkipHostLookup {
			c.Conn.Close()
			t.Fatalf("unexpected client options: timeout=%v maxReconnect=%d bufSize=%d skipHostLookup=%v",
				c.Conn.Opts.Timeout, c.Conn.Opts.MaxReconnect, c.Conn.Opts.ReconnectBufSize, c.Conn.Opts.SkipHostLookup)
		}
		if c.Conn.NumSubscriptions() != 0 {
			c.Conn.Close()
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
	})

	t.Run("hostname_localhost_resolves_with_skip_host_lookup", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeHealthy)
		cfg := srv.cfg
		cfg.URL = strings.Replace(cfg.URL, "127.0.0.1:", "LocalHost:0", 1)
		c, err := Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("hostname Open failed: %v", err)
		}
		drainCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := c.Drain(drainCtx); err != nil {
			t.Fatalf("hostname Drain failed: %v", err)
		}
	})

	t.Run("runtime_reconnect_outlives_canceled_short_startup_deadline", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeSlowReconnect)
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
	})

	t.Run("pre_canceled_and_pre_expired_skip_dial", func(t *testing.T) {
		srv := startFakeNATS(t, pki, fakeHealthy)
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := failedOpen(t, canceled, srv.cfg); !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("pre-canceled Open = %v, want context.Canceled", err)
		}
		expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expireCancel()
		if err := failedOpen(t, expired, srv.cfg); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrUnavailable) {
			t.Fatalf("pre-expired Open = %v, want context.DeadlineExceeded", err)
		}
		if got := srv.accepts.Load(); got != 0 {
			t.Fatalf("pre-done context dialed %d times, want 0", got)
		}
		if conn, err := newStartupDialer(canceled, &net.Dialer{}).Dial("tcp", srv.ln.Addr().String()); !errors.Is(err, context.Canceled) || conn != nil {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatalf("canceled startupDialer.Dial = %v, want context.Canceled", err)
		}
		if got := srv.accepts.Load(); got != 0 {
			t.Fatalf("canceled startupDialer dialed %d times, want 0", got)
		}
	})

	for _, tc := range []struct {
		name  string
		mode  fakeMode
		check func(*testing.T, *fakeNATSServer)
	}{
		{
			name: "before_info",
			mode: fakeHoldBeforeInfo,
			check: func(t *testing.T, s *fakeNATSServer) {
				t.Helper()
				if s.sawConnect.Load() || s.sawSub.Load() {
					t.Fatal("advanced past before-INFO")
				}
			},
		},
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
			name: "connect_pong",
			mode: fakeHoldConnectPong,
			check: func(t *testing.T, s *fakeNATSServer) {
				t.Helper()
				if !s.sawConnect.Load() || s.sawSub.Load() {
					t.Fatal("did not stall waiting for CONNECT PONG")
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
		t.Run(tc.name+"_canceled", func(t *testing.T) {
			srv := startFakeNATS(t, pki, tc.mode)
			ctx, cancel := context.WithCancel(t.Context())
			done := startOpen(ctx, srv.cfg)
			srv.waitReached(t)
			tc.check(t, srv)
			cancelAt := time.Now()
			cancel()
			result := <-done
			requireNoClient(t, result.client)
			err := result.err
			if !errors.Is(err, context.Canceled) || errors.Is(err, ErrUnavailable) {
				t.Fatalf("%s cancel = %v, want context.Canceled", tc.name, err)
			}
			if elapsed := time.Since(cancelAt); elapsed >= time.Second {
				t.Fatalf("%s cancel took %v", tc.name, elapsed)
			}
			srv.waitClientClosed(t)
			srv.unblock()
			if got := srv.accepts.Load(); got != 1 {
				t.Fatalf("%s accepted %d connections, want 1", tc.name, got)
			}
		})

		t.Run(tc.name+"_deadline", func(t *testing.T) {
			srv := startFakeNATS(t, pki, tc.mode)
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			done := startOpen(ctx, srv.cfg)
			srv.waitReached(t)
			tc.check(t, srv)
			result := <-done
			requireNoClient(t, result.client)
			err := result.err
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrUnavailable) {
				t.Fatalf("%s deadline = %v, want context.DeadlineExceeded", tc.name, err)
			}
			if elapsed := time.Since(start); elapsed >= time.Second {
				t.Fatalf("%s deadline took %v", tc.name, elapsed)
			}
			srv.waitClientClosed(t)
			srv.unblock()
			if got := srv.accepts.Load(); got != 1 {
				t.Fatalf("%s accepted %d connections, want 1", tc.name, got)
			}
		})
	}

	t.Run("drop_after_connect_pong_before_flush_returns_unavailable_promptly", func(t *testing.T) {
		for range 8 {
			srv := startFakeNATS(t, pki, fakeDropAfterConnectPong)
			ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
			start := time.Now()
			err := failedOpen(t, ctx, srv.cfg)
			elapsed := time.Since(start)
			cancel()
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
			srv.close()
		}
	})

	t.Run("broker_and_tls_failures_with_live_parent_return_unavailable", func(t *testing.T) {
		t.Run("permission_violation", func(t *testing.T) {
			srv := startFakeNATS(t, pki, fakePermErrOnFlush)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := failedOpen(t, ctx, srv.cfg)
			if !srv.sawSub.Load() || !srv.sawFlushPing.Load() {
				t.Fatal("did not reach Flush stage")
			}
			if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() ||
				errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("permission_violation = %v, want ErrUnavailable", err)
			}
			srv.waitClientClosed(t)
		})

		t.Run("permission_violation_followed_by_disconnect", func(t *testing.T) {
			for range 20 {
				srv := startFakeNATS(t, pki, fakePermErrThenDropOnFlush)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				err := failedOpen(t, ctx, srv.cfg)
				cancel()
				if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() ||
					errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					srv.close()
					t.Fatalf("permission_violation_then_drop = %v, want ErrUnavailable", err)
				}
				srv.close()
			}
		})

		t.Run("broker_drop_during_flush", func(t *testing.T) {
			srv := startFakeNATS(t, pki, fakeDropDuringFlush)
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
				t.Fatalf("broker_drop = %v (elapsed %v), want ErrUnavailable", err, elapsed)
			}
			if elapsed >= time.Second {
				t.Fatalf("broker_drop hung %v", elapsed)
			}
		})

		t.Run("untrusted_ca_tls_failure", func(t *testing.T) {
			srv := startFakeNATS(t, pki, fakeHealthy)
			otherPKI := newTestPKI(t)
			cfg := srv.cfg
			cfg.CAFile = otherPKI.caFile
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			err := failedOpen(t, ctx, cfg)
			if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() ||
				errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("tls failure = %v, want ErrUnavailable", err)
			}
		})
	})

	t.Run("no_goroutine_accumulation_across_failed_attempts", func(t *testing.T) {
		runBatch := func(n int) {
			for range n {
				for _, mode := range []fakeMode{
					fakeHoldBeforeInfo, fakeHoldTLS, fakeHoldConnectPong,
					fakeHoldFlush, fakeDropAfterConnectPong, fakeDropDuringFlush,
				} {
					srv := startFakeNATS(t, pki, mode)
					ctx, cancel := context.WithCancel(t.Context())
					done := startOpen(ctx, srv.cfg)
					srv.waitReached(t)
					if mode == fakeDropAfterConnectPong || mode == fakeDropDuringFlush {
						result := <-done
						requireNoClient(t, result.client)
						err := result.err
						cancel()
						if !errors.Is(err, ErrUnavailable) {
							srv.close()
							t.Fatalf("mode %d drop = %v, want ErrUnavailable", mode, err)
						}
					} else {
						cancel()
						result := <-done
						requireNoClient(t, result.client)
						if err := result.err; !errors.Is(err, context.Canceled) {
							srv.close()
							t.Fatalf("mode %d cancel = %v, want context.Canceled", mode, err)
						}
						srv.waitClientClosed(t)
					}
					srv.close()
				}
			}
		}
		runBatch(2)
		time.Sleep(50 * time.Millisecond)
		baseline := runtime.NumGoroutine()
		runBatch(8)
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if runtime.NumGoroutine() <= baseline+4 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("goroutines grew from %d to %d after repeated failed Open calls", baseline, runtime.NumGoroutine())
	})
}

func TestOpenInternalTimeoutWithLiveParent(t *testing.T) {
	t.Parallel()
	pki := newTestPKI(t)
	for _, tc := range []struct {
		name string
		mode fakeMode
	}{
		{"connect_before_info", fakeHoldBeforeInfo},
		{"flush", fakeHoldFlush},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := startFakeNATS(t, pki, tc.mode)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			start := time.Now()
			err := failedOpen(t, ctx, srv.cfg)
			elapsed := time.Since(start)
			if ctx.Err() != nil {
				t.Fatalf("parent ended unexpectedly: %v", ctx.Err())
			}
			if !errors.Is(err, ErrUnavailable) || err.Error() != ErrUnavailable.Error() ||
				errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				t.Fatalf("%s internal timeout = %v (elapsed %v), want ErrUnavailable", tc.name, err, elapsed)
			}
			if elapsed < 2500*time.Millisecond || elapsed > 5*time.Second {
				t.Fatalf("%s internal timeout elapsed = %v, want ~3s", tc.name, elapsed)
			}
			srv.waitClientClosed(t)
		})
	}
}
