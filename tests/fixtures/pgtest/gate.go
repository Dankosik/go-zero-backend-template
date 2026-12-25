//go:build integration

package pgtest

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
)

type Gate struct {
	Config  postgres.Config
	mu      sync.Mutex
	holding bool
	dropped bool
	release chan struct{}
	waiting chan struct{}
	cancel  context.CancelFunc
}

func (c *Cluster) Gate(t *testing.T, login string) *Gate {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	g := &Gate{Config: c.Config(login), waiting: make(chan struct{}, 1), cancel: cancel}
	g.Config.Address = listener.Addr().String()
	var sessions sync.WaitGroup
	sessions.Go(func() {
		for {
			app, err := listener.Accept()
			if err != nil {
				return
			}
			sessions.Go(func() {
				defer func() { _ = app.Close() }()
				db, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp4", c.address)
				if err != nil {
					return
				}
				defer func() { _ = db.Close() }()
				stop := context.AfterFunc(ctx, func() {
					_ = app.Close()
					_ = db.Close()
				})
				defer stop()
				var requests sync.WaitGroup
				requests.Go(func() {
					_, _ = io.Copy(db, app)
					_ = db.Close()
				})
				_, _ = io.Copy(&replies{gate: g, app: app, ctx: ctx}, db)
				_ = app.Close()
				requests.Wait()
			})
		}
	})
	t.Cleanup(func() {
		g.Drop()
		_ = listener.Close()
		sessions.Wait()
	})
	return g
}

type replies struct {
	gate *Gate
	app  net.Conn
	ctx  context.Context
}

func (r *replies) Write(b []byte) (int, error) {
	g := r.gate
	g.mu.Lock()
	var release chan struct{}
	if g.holding {
		release = g.release
	}
	g.mu.Unlock()
	if release != nil {
		select {
		case g.waiting <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		}
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
	}
	return r.app.Write(b)
}

func (g *Gate) Hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.dropped || g.holding {
		return
	}
	select {
	case <-g.waiting:
	default:
	}
	g.holding = true
	g.release = make(chan struct{})
}

func (g *Gate) Wait(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-g.waiting:
	case <-t.Context().Done():
		t.Fatalf("cancelled waiting for PostgreSQL reply: %v", t.Context().Err())
	case <-timer.C:
		t.Fatal("no PostgreSQL reply withheld")
	}
}

func (g *Gate) Release() {
	g.mu.Lock()
	if g.holding {
		g.holding = false
		close(g.release)
		g.release = nil
	}
	g.mu.Unlock()
}

func (g *Gate) Drop() {
	g.cancel()
	g.mu.Lock()
	g.dropped = true
	if g.holding {
		g.holding = false
		close(g.release)
		g.release = nil
	}
	g.mu.Unlock()
}
