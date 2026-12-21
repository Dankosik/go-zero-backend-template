//go:build integration

package pgtest

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
)

type Gate struct {
	Config  postgres.Config
	hold    atomic.Bool
	waiting chan struct{}
	release chan struct{}
	once    sync.Once
	cancel  context.CancelFunc
}

func (c *Cluster) Gate(t *testing.T, login string) *Gate {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	g := &Gate{Config: c.Config(login), waiting: make(chan struct{}, 1), release: make(chan struct{}), cancel: cancel}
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
	if g := r.gate; g.hold.Load() {
		select {
		case g.waiting <- struct{}{}:
		default:
		}
		<-g.release
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
	}
	return r.app.Write(b)
}

func (g *Gate) Hold() { g.hold.Store(true) }

func (g *Gate) Wait(t *testing.T) {
	t.Helper()
	select {
	case <-g.waiting:
	case <-time.After(2 * time.Second):
		t.Fatal("no PostgreSQL reply withheld")
	}
}

func (g *Gate) Release() {
	g.once.Do(func() { close(g.release) })
}

func (g *Gate) Drop() {
	g.cancel()
	g.Release()
}
