//go:build integration

package jetstream_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"example.com/backend/internal/platform/jetstream"
	"example.com/backend/tests/fixtures/broker"
	"example.com/backend/tests/fixtures/mtls"
)

type proxyStage int

const (
	stagePassthrough proxyStage = iota
	stageBeforeInfo
	stageTLSHandshake
	stageConnectPong
	stageDropAfterConnectPong
	stageFlush
	stageDropDuringFlush
)

type stageProxy struct {
	listener     net.Listener
	serverTLS    *tls.Config
	upstreamAddr string
	upstreamTLS  *tls.Config
	stage        proxyStage
	cfg          jetstream.Config

	reached      chan struct{}
	release      chan struct{}
	releaseOnce  sync.Once
	clientClosed chan struct{}
	wg           sync.WaitGroup

	accepts        atomic.Int32
	sawInfo        atomic.Bool
	sawClientHello atomic.Bool
	sawConnect     atomic.Bool
	sawConnectPong atomic.Bool
	sawSub         atomic.Bool
	sawFlushPing   atomic.Bool
	sawUnsub       atomic.Bool
}

func startStageProxy(t *testing.T, target jetstream.Config, stage proxyStage) *stageProxy {
	t.Helper()
	u, err := url.Parse(target.URL)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := mtls.Write(dir, broker.Publisher); err != nil {
		t.Fatal(err)
	}
	proxyCert, err := tls.LoadX509KeyPair(filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key"))
	if err != nil {
		t.Fatal(err)
	}
	proxyCAPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	proxyPool := x509.NewCertPool()
	if !proxyPool.AppendCertsFromPEM(proxyCAPEM) {
		t.Fatal("failed to parse proxy CA")
	}

	upCert, err := tls.LoadX509KeyPair(target.CertFile, target.KeyFile)
	if err != nil {
		t.Fatal(err)
	}
	upCAPEM, err := os.ReadFile(target.CAFile)
	if err != nil {
		t.Fatal(err)
	}
	upPool := x509.NewCertPool()
	if !upPool.AppendCertsFromPEM(upCAPEM) {
		t.Fatal("failed to parse upstream CA")
	}

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &stageProxy{
		listener: ln,
		serverTLS: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{proxyCert},
			ClientCAs:    proxyPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		},
		upstreamAddr: u.Host,
		upstreamTLS: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{upCert},
			RootCAs:      upPool,
			ServerName:   u.Hostname(),
		},
		stage: stage,
		cfg: jetstream.Config{
			URL:         "tls://" + ln.Addr().String(),
			CAFile:      filepath.Join(dir, "ca.pem"),
			CertFile:    filepath.Join(dir, broker.Publisher+".pem"),
			KeyFile:     filepath.Join(dir, broker.Publisher+".key"),
			InboxPrefix: target.InboxPrefix,
		},
		reached:      make(chan struct{}, 1),
		release:      make(chan struct{}),
		clientClosed: make(chan struct{}, 1),
	}
	p.wg.Go(p.serve)
	t.Cleanup(p.close)
	return p
}

func (p *stageProxy) close() {
	p.unblock()
	_ = p.listener.Close()
	p.wg.Wait()
}

func (p *stageProxy) unblock() {
	p.releaseOnce.Do(func() { close(p.release) })
}

func (p *stageProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		if p.accepts.Add(1) > 1 {
			_ = client.Close()
			continue
		}
		p.wg.Go(func() {
			p.handle(client)
		})
	}
}

func (p *stageProxy) handle(rawClient net.Conn) {
	defer func() {
		_ = rawClient.Close()
		select {
		case p.clientClosed <- struct{}{}:
		default:
		}
	}()

	if p.stage == stageBeforeInfo {
		p.signalReached()
		p.waitClientCloseOrRelease(rawClient)
		return
	}

	rawUpstream, err := net.DialTimeout("tcp4", p.upstreamAddr, 2*time.Second)
	if err != nil {
		return
	}
	defer func() { _ = rawUpstream.Close() }()

	upPlain := bufio.NewReader(rawUpstream)
	infoLine, err := upPlain.ReadBytes('\n')
	if err != nil || !strings.HasPrefix(string(infoLine), "INFO ") {
		return
	}
	p.sawInfo.Store(true)
	if _, err := rawClient.Write(infoLine); err != nil {
		return
	}

	if p.stage == stageTLSHandshake {
		var hdr [5]byte
		if _, err := io.ReadFull(rawClient, hdr[:]); err != nil || hdr[0] != 0x16 {
			return
		}
		p.sawClientHello.Store(true)
		p.signalReached()
		p.waitClientCloseOrRelease(rawClient)
		return
	}

	upTLS := tls.Client(rawUpstream, p.upstreamTLS)
	if err := upTLS.Handshake(); err != nil {
		return
	}
	defer func() { _ = upTLS.Close() }()

	clientTLS := tls.Server(rawClient, p.serverTLS)
	if err := clientTLS.Handshake(); err != nil {
		return
	}
	defer func() { _ = clientTLS.Close() }()

	clientReader := bufio.NewReader(clientTLS)
	upReader := bufio.NewReader(upTLS)

	connectLine, err := clientReader.ReadString('\n')
	if err != nil || !strings.HasPrefix(connectLine, "CONNECT ") {
		return
	}
	p.sawConnect.Store(true)
	if _, err := io.WriteString(upTLS, connectLine); err != nil {
		return
	}

	pingLine, err := clientReader.ReadString('\n')
	if err != nil || pingLine != "PING\r\n" {
		return
	}
	if _, err := io.WriteString(upTLS, pingLine); err != nil {
		return
	}

	pongLine, err := upReader.ReadString('\n')
	if err != nil || pongLine != "PONG\r\n" {
		return
	}
	p.sawConnectPong.Store(true)

	if p.stage == stageConnectPong {
		p.signalReached()
		p.waitClientCloseOrRelease(clientTLS)
		_, _ = io.WriteString(clientTLS, pongLine)
		return
	}
	if _, err := io.WriteString(clientTLS, pongLine); err != nil {
		return
	}
	if p.stage == stageDropAfterConnectPong {
		p.signalReached()
		return
	}

	subLine, err := clientReader.ReadString('\n')
	if err != nil || !strings.HasPrefix(subLine, "SUB "+p.cfg.InboxPrefix+".") {
		return
	}
	p.sawSub.Store(true)
	if _, err := io.WriteString(upTLS, subLine); err != nil {
		return
	}

	flushPing, err := clientReader.ReadString('\n')
	if err != nil || flushPing != "PING\r\n" {
		return
	}
	p.sawFlushPing.Store(true)

	if p.stage == stageDropDuringFlush {
		p.signalReached()
		return
	}
	if _, err := io.WriteString(upTLS, flushPing); err != nil {
		return
	}

	flushPong, err := readUntilPong(upReader, clientTLS, p.stage != stageFlush)
	if err != nil {
		return
	}
	if p.stage == stageFlush {
		p.signalReached()
		p.waitClientCloseOrRelease(clientTLS)
		_, _ = io.WriteString(clientTLS, flushPong)
		return
	}
	if _, err := io.WriteString(clientTLS, flushPong); err != nil {
		return
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(clientTLS, upReader)
		_ = clientTLS.Close()
	}()
	for {
		line, err := clientReader.ReadString('\n')
		if err != nil {
			_ = upTLS.Close()
			break
		}
		if strings.HasPrefix(line, "UNSUB ") {
			p.sawUnsub.Store(true)
		}
		if _, err := io.WriteString(upTLS, line); err != nil {
			_ = upTLS.Close()
			break
		}
		if strings.HasPrefix(line, "PUB ") || strings.HasPrefix(line, "HPUB ") {
			_, _ = io.Copy(upTLS, clientReader)
			_ = upTLS.Close()
			break
		}
	}
	<-done
}

func readUntilPong(upReader *bufio.Reader, client io.Writer, forwardOther bool) (string, error) {
	for {
		line, err := upReader.ReadString('\n')
		if err != nil {
			return "", err
		}
		if line == "PONG\r\n" {
			return line, nil
		}
		if forwardOther {
			if _, err := io.WriteString(client, line); err != nil {
				return "", err
			}
		}
	}
}

func (p *stageProxy) signalReached() {
	select {
	case p.reached <- struct{}{}:
	default:
	}
}

func (p *stageProxy) waitClientCloseOrRelease(conn net.Conn) {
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
	case <-p.release:
		_ = conn.SetReadDeadline(time.Now())
		<-eof
	}
}

func (p *stageProxy) waitReached(t *testing.T) {
	t.Helper()
	select {
	case <-p.reached:
	case <-time.After(3 * time.Second):
		t.Fatal("Open never reached expected proxy stage")
	}
}

func (p *stageProxy) waitClientClosed(t *testing.T) {
	t.Helper()
	select {
	case <-p.clientClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("client connection was not closed after Open failed")
	}
}

type openResult struct {
	client *jetstream.Client
	err    error
}

func startOpen(ctx context.Context, cfg jetstream.Config) <-chan openResult {
	done := make(chan openResult, 1)
	go func() {
		c, err := jetstream.Open(ctx, cfg)
		done <- openResult{c, err}
	}()
	return done
}

func failedOpen(t *testing.T, ctx context.Context, cfg jetstream.Config) error {
	t.Helper()
	c, err := jetstream.Open(ctx, cfg)
	requireNoClient(t, c)
	return err
}

func requireNoClient(t *testing.T, c *jetstream.Client) {
	t.Helper()
	if c != nil {
		if c.Conn != nil {
			t.Cleanup(c.Conn.Close)
		}
		t.Fatal("failed Open returned a non-nil client")
	}
}

func TestOpenStartupControlAndPause(t *testing.T) {
	s := broker.Start(t)
	cfg := s.Config(broker.Publisher)

	t.Run("healthy_control_and_reconnect_after_canceled_short_startup", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		c, err := jetstream.Open(ctx, cfg)
		cancel()
		if err != nil {
			t.Fatalf("healthy Open failed: %v", err)
		}
		defer c.Conn.Close()
		if c.Conn.Opts.Timeout != 3*time.Second || c.Conn.Opts.MaxReconnect != -1 || c.Conn.Opts.ReconnectBufSize != -1 || !c.Conn.Opts.SkipHostLookup {
			t.Fatalf("unexpected client options: timeout=%v maxReconnect=%d bufSize=%d skipHostLookup=%v",
				c.Conn.Opts.Timeout, c.Conn.Opts.MaxReconnect, c.Conn.Opts.ReconnectBufSize, c.Conn.Opts.SkipHostLookup)
		}
		if c.Conn.NumSubscriptions() != 0 {
			t.Fatalf("probe subscription leaked: count=%d", c.Conn.NumSubscriptions())
		}
		ack, err := c.Publish(t.Context(), stream, message("startup-control"))
		if err != nil || ack.Sequence != 1 {
			t.Fatalf("publish after healthy Open: ack=%v err=%v", ack, err)
		}
		changed := c.Conn.StatusChanged(nats.RECONNECTING, nats.CONNECTED)
		defer c.Conn.RemoveStatusListener(changed)
		s.Stop(t)
		waitStatus(t, changed, nats.RECONNECTING)
		s.Restart(t)
		waitStatus(t, changed, nats.CONNECTED)
		ack, err = c.Publish(t.Context(), stream, message("startup-reconnected"))
		if err != nil || ack.Sequence != 2 {
			t.Fatalf("publish after reconnect: ack=%v err=%v", ack, err)
		}
		drainCtx, drainCancel := context.WithTimeout(t.Context(), time.Second)
		defer drainCancel()
		if err := c.Drain(drainCtx); err != nil {
			t.Fatalf("drain failed: %v", err)
		}
	})

	t.Run("pre_canceled_and_pre_expired", func(t *testing.T) {
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		start := time.Now()
		if err := failedOpen(t, canceled, cfg); !errors.Is(err, context.Canceled) || errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("pre-canceled Open = %v, want context.Canceled", err)
		}
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("pre-canceled Open took %v", elapsed)
		}

		expired, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer expireCancel()
		if err := failedOpen(t, expired, cfg); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("pre-expired Open = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("paused_broker_caller_canceled", func(t *testing.T) {
		s.Pause(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		timer := time.AfterFunc(100*time.Millisecond, cancel)
		defer timer.Stop()
		start := time.Now()
		err := failedOpen(t, ctx, cfg)
		elapsed := time.Since(start)
		if !errors.Is(err, context.Canceled) || errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("paused cancel Open = %v (elapsed %v), want context.Canceled", err, elapsed)
		}
		if elapsed >= time.Second {
			t.Fatalf("paused cancel Open waited %v, expected prompt cancellation", elapsed)
		}
	})

	t.Run("paused_broker_caller_deadline", func(t *testing.T) {
		s.Pause(t)
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := failedOpen(t, ctx, cfg)
		elapsed := time.Since(start)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, jetstream.ErrUnavailable) {
			t.Fatalf("paused deadline Open = %v (elapsed %v), want context.DeadlineExceeded", err, elapsed)
		}
		if elapsed >= time.Second {
			t.Fatalf("paused deadline Open waited %v, expected prompt expiry", elapsed)
		}
	})

	t.Run("paused_broker_internal_timeout_with_live_parent", func(t *testing.T) {
		s.Pause(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		start := time.Now()
		err := failedOpen(t, ctx, cfg)
		elapsed := time.Since(start)
		if ctx.Err() != nil {
			t.Fatalf("parent context unexpectedly ended: %v", ctx.Err())
		}
		if !errors.Is(err, jetstream.ErrUnavailable) || err.Error() != jetstream.ErrUnavailable.Error() ||
			errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			t.Fatalf("internal timeout Open = %v (elapsed %v), want ErrUnavailable", err, elapsed)
		}
		if elapsed < 2500*time.Millisecond || elapsed > 5*time.Second {
			t.Fatalf("internal timeout Open elapsed = %v, want ~3s", elapsed)
		}
	})

	t.Run("healthy_recovery_after_resume", func(t *testing.T) {
		c, err := jetstream.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Open after broker resume failed: %v", err)
		}
		defer c.Conn.Close()
		ack, err := c.Publish(t.Context(), stream, message("after-resume"))
		if err != nil || ack.Sequence == 0 {
			t.Fatalf("publish after resume: ack=%v err=%v", ack, err)
		}
		drainCtx, drainCancel := context.WithTimeout(t.Context(), time.Second)
		defer drainCancel()
		if err := c.Drain(drainCtx); err != nil {
			t.Fatalf("drain after resume failed: %v", err)
		}
	})
}

func TestOpenStartupStages(t *testing.T) {
	s := broker.Start(t)
	baseCfg := s.Config(broker.Publisher)

	t.Run("proxy_passthrough_control", func(t *testing.T) {
		p := startStageProxy(t, baseCfg, stagePassthrough)
		c, err := jetstream.Open(t.Context(), p.cfg)
		if err != nil {
			t.Fatalf("passthrough Open failed: %v", err)
		}
		if !p.sawInfo.Load() || !p.sawConnect.Load() || !p.sawConnectPong.Load() || !p.sawSub.Load() || !p.sawFlushPing.Load() {
			c.Conn.Close()
			t.Fatalf("incomplete startup trace: info=%v connect=%v pong=%v sub=%v ping=%v",
				p.sawInfo.Load(), p.sawConnect.Load(), p.sawConnectPong.Load(), p.sawSub.Load(), p.sawFlushPing.Load())
		}
		ack, err := c.Publish(t.Context(), stream, message("proxy-control"))
		if err != nil || ack.Sequence == 0 {
			c.Conn.Close()
			t.Fatalf("passthrough publish: ack=%v err=%v", ack, err)
		}
		drainCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := c.Drain(drainCtx); err != nil {
			t.Fatalf("passthrough Drain failed: %v", err)
		}
		p.waitClientClosed(t)
		if !p.sawUnsub.Load() {
			t.Fatal("probe subscription was never unsubscribed")
		}
	})

	for _, tc := range []struct {
		name  string
		stage proxyStage
		check func(*testing.T, *stageProxy)
	}{
		{
			name:  "connect_before_info",
			stage: stageBeforeInfo,
			check: func(t *testing.T, p *stageProxy) {
				t.Helper()
				if p.sawInfo.Load() || p.sawConnect.Load() {
					t.Fatal("unexpected progress beyond before-INFO")
				}
			},
		},
		{
			name:  "connect_tls_handshake",
			stage: stageTLSHandshake,
			check: func(t *testing.T, p *stageProxy) {
				t.Helper()
				if !p.sawInfo.Load() || !p.sawClientHello.Load() || p.sawConnect.Load() {
					t.Fatal("did not stall specifically during TLS handshake")
				}
			},
		},
		{
			name:  "connect_after_tls_before_pong",
			stage: stageConnectPong,
			check: func(t *testing.T, p *stageProxy) {
				t.Helper()
				if !p.sawConnect.Load() || !p.sawConnectPong.Load() || p.sawSub.Load() {
					t.Fatal("did not stall specifically during CONNECT PONG")
				}
			},
		},
		{
			name:  "flush_after_connect",
			stage: stageFlush,
			check: func(t *testing.T, p *stageProxy) {
				t.Helper()
				if !p.sawConnectPong.Load() || !p.sawSub.Load() || !p.sawFlushPing.Load() {
					t.Fatal("did not reach post-connect Flush stage")
				}
			},
		},
	} {
		t.Run(tc.name+"_canceled", func(t *testing.T) {
			p := startStageProxy(t, baseCfg, tc.stage)
			ctx, cancel := context.WithCancel(t.Context())
			start := time.Now()
			done := startOpen(ctx, p.cfg)
			p.waitReached(t)
			tc.check(t, p)
			cancelAt := time.Now()
			cancel()
			result := <-done
			requireNoClient(t, result.client)
			err := result.err
			cancelLatency := time.Since(cancelAt)
			if !errors.Is(err, context.Canceled) || errors.Is(err, jetstream.ErrUnavailable) {
				t.Fatalf("%s cancel = %v (total %v, after cancel %v), want context.Canceled", tc.name, err, time.Since(start), cancelLatency)
			}
			if cancelLatency >= time.Second {
				t.Fatalf("%s cancel waited %v after cancel", tc.name, cancelLatency)
			}
			p.waitClientClosed(t)
			p.unblock()
			if got := p.accepts.Load(); got != 1 {
				t.Fatalf("%s accepted %d connections, want 1", tc.name, got)
			}
		})

		t.Run(tc.name+"_deadline", func(t *testing.T) {
			p := startStageProxy(t, baseCfg, tc.stage)
			ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
			defer cancel()
			start := time.Now()
			done := startOpen(ctx, p.cfg)
			p.waitReached(t)
			tc.check(t, p)
			result := <-done
			requireNoClient(t, result.client)
			err := result.err
			elapsed := time.Since(start)
			if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, jetstream.ErrUnavailable) {
				t.Fatalf("%s deadline = %v (elapsed %v), want context.DeadlineExceeded", tc.name, err, elapsed)
			}
			if elapsed >= time.Second {
				t.Fatalf("%s deadline waited %v", tc.name, elapsed)
			}
			p.waitClientClosed(t)
			p.unblock()
			if got := p.accepts.Load(); got != 1 {
				t.Fatalf("%s accepted %d connections, want 1", tc.name, got)
			}
		})
	}

	t.Run("flush_internal_timeout_with_live_parent", func(t *testing.T) {
		p := startStageProxy(t, baseCfg, stageFlush)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		start := time.Now()
		err := failedOpen(t, ctx, p.cfg)
		elapsed := time.Since(start)
		if !p.sawSub.Load() || !p.sawFlushPing.Load() {
			t.Fatal("flush internal timeout did not reach Flush stage")
		}
		if ctx.Err() != nil {
			t.Fatalf("parent unexpectedly ended: %v", ctx.Err())
		}
		if !errors.Is(err, jetstream.ErrUnavailable) || err.Error() != jetstream.ErrUnavailable.Error() ||
			errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			t.Fatalf("flush internal timeout = %v (elapsed %v), want ErrUnavailable", err, elapsed)
		}
		if elapsed < 2500*time.Millisecond || elapsed > 5*time.Second {
			t.Fatalf("flush internal timeout elapsed = %v, want ~3s", elapsed)
		}
		p.waitClientClosed(t)
	})

	t.Run("drop_after_connect_pong_with_live_parent", func(t *testing.T) {
		for range 5 {
			p := startStageProxy(t, baseCfg, stageDropAfterConnectPong)
			ctx, cancel := context.WithTimeout(t.Context(), 1200*time.Millisecond)
			start := time.Now()
			err := failedOpen(t, ctx, p.cfg)
			elapsed := time.Since(start)
			cancel()
			if !p.sawConnectPong.Load() {
				t.Fatal("drop test did not reach CONNECT PONG")
			}
			if !errors.Is(err, jetstream.ErrUnavailable) || err.Error() != jetstream.ErrUnavailable.Error() ||
				errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("post-connect drop = %v (elapsed %v), want ErrUnavailable", err, elapsed)
			}
			if elapsed >= time.Second {
				t.Fatalf("post-connect drop hung %v", elapsed)
			}
			p.close()
		}
	})

	t.Run("flush_broker_drop_with_live_parent", func(t *testing.T) {
		p := startStageProxy(t, baseCfg, stageDropDuringFlush)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		start := time.Now()
		err := failedOpen(t, ctx, p.cfg)
		elapsed := time.Since(start)
		if !p.sawSub.Load() || !p.sawFlushPing.Load() {
			t.Fatal("drop test did not reach Flush stage")
		}
		if !errors.Is(err, jetstream.ErrUnavailable) || err.Error() != jetstream.ErrUnavailable.Error() ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("flush broker drop = %v (elapsed %v), want ErrUnavailable", err, elapsed)
		}
		if elapsed >= time.Second {
			t.Fatalf("flush broker drop hung %v", elapsed)
		}
	})

	t.Run("wrong_inbox_permission_with_live_parent", func(t *testing.T) {
		cfg := baseCfg
		cfg.InboxPrefix = s.Config(broker.Subscriber).InboxPrefix
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err := failedOpen(t, ctx, cfg)
		if !errors.Is(err, jetstream.ErrUnavailable) || err.Error() != jetstream.ErrUnavailable.Error() ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wrong inbox prefix Open = %v, want ErrUnavailable", err)
		}
	})

	t.Run("wrong_ca_tls_with_live_parent", func(t *testing.T) {
		otherDir := t.TempDir()
		if err := mtls.Write(otherDir, broker.Publisher); err != nil {
			t.Fatal(err)
		}
		cfg := baseCfg
		cfg.CAFile = filepath.Join(otherDir, "ca.pem")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err := failedOpen(t, ctx, cfg)
		if !errors.Is(err, jetstream.ErrUnavailable) || err.Error() != jetstream.ErrUnavailable.Error() ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wrong CA Open = %v, want ErrUnavailable", err)
		}
	})

	t.Run("closed_port_with_live_parent", func(t *testing.T) {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		cfg := baseCfg
		cfg.URL = "tls://" + addr
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		err = failedOpen(t, ctx, cfg)
		if !errors.Is(err, jetstream.ErrUnavailable) || err.Error() != jetstream.ErrUnavailable.Error() ||
			errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("closed port Open = %v, want ErrUnavailable", err)
		}
	})
}
