package probe_test

import (
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v7"

	"example.com/backend/tests/fixtures/probe"
)

func startEchoServer(t *testing.T, network, addr string) string {
	t.Helper()
	ln, err := net.Listen(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer func() { _ = c.Close() }()
				_, _ = io.Copy(c, c)
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return ln.Addr().String()
}

func awaitProxyStats(t *testing.T, p *probe.CountingProxy, wantActive, wantTotal int64) {
	t.Helper()
	pending := errors.New("proxy stats mismatch")
	_, err := backoff.Retry(t.Context(), func() (struct{}, error) {
		active, total := p.Stats()
		if active == wantActive && total == wantTotal {
			return struct{}{}, nil
		}
		return struct{}{}, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(2*time.Second))
	if err != nil {
		active, total := p.Stats()
		t.Fatalf("proxy stats = (%d, %d), want (%d, %d)", active, total, wantActive, wantTotal)
	}
}

func TestCountingProxyForwardsStatsAndClose(t *testing.T) {
	t.Parallel()
	target := startEchoServer(t, "tcp4", "127.0.0.1:0")
	proxy := probe.StartCountingProxy(t, target)

	c1, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c1.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(c1, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "hello" {
		t.Fatalf("echo = %q, want hello", buf)
	}
	awaitProxyStats(t, proxy, 1, 1)

	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}
	awaitProxyStats(t, proxy, 0, 1)

	c2, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c2.Close() }()
	if _, err := c2.Write([]byte("world")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(c2, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "world" {
		t.Fatalf("echo = %q, want world", buf)
	}
	awaitProxyStats(t, proxy, 1, 2)

	proxy.Close()
	proxy.Close()
	if active, total := proxy.Stats(); active != 0 || total != 2 {
		t.Fatalf("after Close stats = (%d, %d), want (0, 2)", active, total)
	}
	if _, err := c2.Read(buf); err == nil {
		t.Fatal("expected closed proxy connection to fail Read")
	}
	probe.WaitClosed(t, proxy.Addr(), time.Second)
}

func TestCountingProxyHalfClose(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer func() { _ = c.Close() }()
				req, err := io.ReadAll(c)
				if err != nil {
					return
				}
				_, _ = c.Write(append([]byte("reply:"), req...))
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})

	proxy := probe.StartCountingProxy(t, ln.Addr().String())
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		t.Fatalf("conn type = %T, want *net.TCPConn", conn)
	}
	if _, err := tc.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	if err := tc.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	reply, err := io.ReadAll(tc)
	if err != nil {
		t.Fatal(err)
	}
	if string(reply) != "reply:ping" {
		t.Fatalf("half-close reply = %q, want reply:ping", reply)
	}
	awaitProxyStats(t, proxy, 0, 1)
}

func TestCountingProxyDialsIPv6Target(t *testing.T) {
	t.Parallel()
	target := startEchoServer(t, "tcp6", "[::1]:0")
	proxy := probe.StartCountingProxy(t, target)

	c, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", proxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write([]byte("v6")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "v6" {
		t.Fatalf("echo = %q, want v6", buf)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	awaitProxyStats(t, proxy, 0, 1)
}

func TestCountingProxyConcurrentClientsAndUnreachableTarget(t *testing.T) {
	t.Parallel()
	target := startEchoServer(t, "tcp4", "127.0.0.1:0")
	proxy := probe.StartCountingProxy(t, target)

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			c, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", proxy.Addr())
			if err != nil {
				errCh <- err
				return
			}
			defer func() { _ = c.Close() }()
			if _, err := c.Write([]byte("ping")); err != nil {
				errCh <- err
				return
			}
			buf := make([]byte, 4)
			if _, err := io.ReadFull(c, buf); err != nil {
				errCh <- err
				return
			}
			if string(buf) != "ping" {
				errCh <- errors.New("unexpected echo reply")
			}
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	awaitProxyStats(t, proxy, 0, 8)

	closedLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := closedLn.Addr().String()
	_ = closedLn.Close()

	deadProxy := probe.StartCountingProxy(t, deadAddr)
	c, err := (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp4", deadProxy.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err == nil {
		t.Fatal("expected proxy to close client when upstream dial fails")
	}
	deadProxy.Close()
}
