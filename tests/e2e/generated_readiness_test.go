//go:build messaging

package e2e_test

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"example.com/backend/internal/probe"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestGeneratedReadiness(t *testing.T) {
	t.Setenv("GOWORK", "off")
	l := &lab{root: t.TempDir() + "/product", bin: t.TempDir()}
	runGo(t, "../..", "run", "./dev/generator", "new-project", "example.org/peercheck", l.root, "--idempotency")
	generate := func(args ...string) {
		t.Helper()
		runGo(t, l.root, append([]string{"run", "./dev/generator"}, args...)...)
	}
	generate("add-service", "maths", "rpc")
	generate("add-service", "calc", "api", "--rpc-client=maths", "--idempotency")
	generate("add-service", "plain", "api", "--rpc-client=maths")
	generate("add-service", "custom", "rpc")
	contract := l.root + "/api/proto/custom/v1/custom.proto"
	data, err := os.ReadFile(contract)
	check(t, err)
	check(t, os.WriteFile(contract, bytes.Replace(data, []byte("rpc Double("), []byte("rpc Scale("), 1), 0600))
	generate("add-service", "independent", "api", "--rpc-client=custom")
	generate("generate")
	generate("generate")
	generate("check")
	runGo(t, l.root, "build", "-mod=readonly", "-o", l.bin, "./services/...")

	pg := pgtest.Start(t)
	pg.Provision(t, l.root, "calc", "app")
	start := func(name, addr, peer string) *process {
		t.Helper()
		fields := map[string]any{"Profile": "local", "ListenOn": addr, "TimeoutMillis": 1000, "MaxBytes": 4096, "MaxConcurrent": 32}
		if peer != "" {
			fields["Peer"] = map[string]any{"Target": peer, "TimeoutMillis": 400}
		}
		if name == "calc" {
			fields["Postgres"] = pg.Config("calc_app")
		}
		p := l.start(t, name, nil, "-f", config(t, fields))
		p.listening(t, addr)
		return p
	}
	ready := func(addr string, want int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		base := "http://" + addr
		r := probe.WaitReady(ctx, base, want, 4096)
		live := probe.Send(t.Context(), base+"/livez", "", "", 4096)
		if r.Err != nil || r.Status != want || live.Err != nil || live.Status != http.StatusOK {
			t.Fatalf("%s: ready = %d (%v), want %d, live = %d (%v), want 200", addr, r.Status, r.Err, want, live.Status, live.Err)
		}
	}
	local := freeAddr(t)
	defer start("independent", local, freeAddr(t)).stop(t)
	ready(local, 200)
	solo(t.Context(), local).expect(t, 200, `{"result":10}`)

	maths, calc, plain := freeAddr(t), freeAddr(t), freeAddr(t)
	defer start("calc", calc, maths).stop(t)
	defer start("plain", plain, maths).stop(t)
	remote := func(want int, body string) {
		t.Helper()
		for _, addr := range []string{calc, plain} {
			ready(addr, want)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			result := solo(ctx, addr)
			cancel()
			result.expect(t, want, body)
		}
	}
	remote(503, "unavailable")
	peer := start("maths", maths, "")
	remote(200, `{"result":10}`)
	peer.stop(t)
	remote(503, "unavailable")
	defer start("maths", maths, "").stop(t)
	remote(200, `{"result":10}`)
	pg.Stop(t)
	ready(calc, 503)
	ready(plain, 200)
}
