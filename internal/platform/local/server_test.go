package local

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

func TestServiceConfigPreservesProcessTracing(t *testing.T) {
	defer otel.SetTextMapPropagator(otel.GetTextMapPropagator())
	otel.SetTextMapPropagator(propagation.Baggage{})
	_ = (Server{ShutdownWaitMillis: 4000}).Service("settings")
	if _, ok := otel.GetTextMapPropagator().(propagation.Baggage); !ok {
		t.Fatal("reading service settings changed global propagation")
	}
}

func TestStartupDeadline(t *testing.T) {
	const budget = 3 * time.Second
	earliest := time.Now().Add(budget)
	ctx, cancel := Startup(budget)
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok || deadline.Before(earliest) || deadline.After(time.Now().Add(budget)) {
		t.Fatalf("invalid startup deadline %v", deadline)
	}
	expired, stop := Startup(0)
	defer stop()
	if !errors.Is(expired.Err(), context.DeadlineExceeded) {
		t.Fatal("expired budget allowed startup")
	}
}

func TestServerValidate(t *testing.T) {
	c := Server{ListenOn: "0.0.0.0:443", TimeoutMillis: 5000, ShutdownWaitMillis: 7000, MaxBytes: 512, MaxConcurrent: 8}
	for _, address := range []string{"0.0.0.0:443", "127.0.0.1:1", "[::]:443", "[2001:db8::1]:65535"} {
		server := c
		server.ListenOn = address
		if err := server.Validate(); err != nil {
			t.Errorf("%s: %v", address, err)
		}
	}
	if wait := c.Service("app").Shutdown.WaitTime; wait != 7*time.Second {
		t.Errorf("shutdown wait %v", wait)
	}
	for name, invalidate := range map[string]func(*Server){
		"implicit wildcard": func(c *Server) { c.ListenOn = ":443" },
		"hostname":          func(c *Server) { c.ListenOn = "example.org:443" },
		"port zero":         func(c *Server) { c.ListenOn = "[::1]:0" },
		"scope":             func(c *Server) { c.ListenOn = "[::1%lo0]:443" },
		"invalid operation": func(c *Server) { c.TimeoutMillis = math.MaxInt64 },
		"short operation":   func(c *Server) { c.TimeoutMillis = 99 },
		"negative shutdown": func(c *Server) { c.ShutdownWaitMillis = math.MinInt64 },
		"shutdown overflow": func(c *Server) { c.ShutdownWaitMillis = time.Duration(math.MaxInt64).Milliseconds() + 1 },
		"short drain":       func(c *Server) { c.ShutdownWaitMillis-- },
	} {
		server := c
		invalidate(&server)
		if server.Validate() == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestPeerValidateServer(t *testing.T) {
	c := Server{ListenOn: "0.0.0.0:443", TimeoutMillis: 5000, ShutdownWaitMillis: 7000, MaxBytes: 512, MaxConcurrent: 8}
	p := Peer{Target: "peer.internal:443", TimeoutMillis: 4950}
	if err := p.ValidateServer(c); err != nil {
		t.Fatal(err)
	}
	loopback := c
	loopback.ListenOn = "127.0.0.1:443"
	if err := (Peer{Target: "localhost:443", TimeoutMillis: 100}).ValidateServer(loopback); err == nil {
		t.Error("accepted localhost as a loopback self-target")
	}
	for _, target := range []string{"127.0.0.1:443", "localhost:443", "[::1]:443", "0.0.0.0:8443"} {
		peer := p
		peer.Target = target
		if peer.ValidateServer(c) == nil {
			t.Errorf("accepted %s", target)
		}
	}
	p.TimeoutMillis++
	if p.ValidateServer(c) == nil {
		t.Error("accepted insufficient caller reserve")
	}
}
