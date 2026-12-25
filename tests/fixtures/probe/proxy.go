package probe

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type CountingProxy struct {
	ln        net.Listener
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	active    atomic.Int64
	total     atomic.Int64
	closeOnce sync.Once
	mu        sync.Mutex
	closed    bool
	conns     map[net.Conn]struct{}
}

func StartCountingProxy(t *testing.T, target string) *CountingProxy {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	pCtx, pCancel := context.WithCancel(context.Background())
	p := &CountingProxy{
		ln:     ln,
		cancel: pCancel,
		conns:  make(map[net.Conn]struct{}),
	}
	p.wg.Go(func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(pCtx, "tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				_ = client.Close()
				_ = upstream.Close()
				return
			}
			p.conns[client] = struct{}{}
			p.conns[upstream] = struct{}{}
			p.total.Add(1)
			p.active.Add(1)
			p.mu.Unlock()
			p.wg.Go(func() {
				defer func() {
					_ = client.Close()
					_ = upstream.Close()
					p.mu.Lock()
					delete(p.conns, client)
					delete(p.conns, upstream)
					p.mu.Unlock()
					p.active.Add(-1)
				}()
				var done sync.WaitGroup
				done.Go(func() {
					if _, err := io.Copy(upstream, client); err != nil {
						_ = upstream.Close()
						_ = client.Close()
						return
					}
					closeWrite(upstream)
				})
				done.Go(func() {
					if _, err := io.Copy(client, upstream); err != nil {
						_ = client.Close()
						_ = upstream.Close()
						return
					}
					closeWrite(client)
				})
				done.Wait()
			})
		}
	})
	t.Cleanup(p.Close)
	return p
}

func closeWrite(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
		return
	}
	_ = c.Close()
}

func (p *CountingProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *CountingProxy) Stats() (active, total int64) {
	return p.active.Load(), p.total.Load()
}

func (p *CountingProxy) Close() {
	p.closeOnce.Do(func() {
		p.cancel()
		_ = p.ln.Close()
		p.mu.Lock()
		p.closed = true
		conns := make([]net.Conn, 0, len(p.conns))
		for c := range p.conns {
			conns = append(conns, c)
			delete(p.conns, c)
		}
		p.mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
		p.wg.Wait()
	})
}
