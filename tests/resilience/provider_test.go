//go:build messaging

package resilience_test

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"example.com/backend/tests/fixtures/pgtest"
)

type paymentProvider struct {
	server    *httptest.Server
	reference string
	fenced    atomic.Bool
	charges   atomic.Int32
}

func uncertainPayment(t *testing.T, db *pgtest.Cluster) *paymentProvider {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, db.AdminDSN("orders"))
	restoreCheck(t, err)
	defer conn.Close(ctx)
	p := &paymentProvider{reference: uuid.NewString()}
	_, err = conn.Exec(ctx, `CREATE SCHEMA simulator;
        CREATE TABLE simulator.payment(reference uuid PRIMARY KEY, outcome text NOT NULL,
            reserved boolean NOT NULL DEFAULT true, CHECK(reserved OR outcome='declined'))`)
	restoreCheck(t, err)
	_, err = conn.Exec(ctx, "INSERT INTO simulator.payment VALUES ($1,'unknown')", p.reference)
	restoreCheck(t, err)
	var paid sync.Map
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			if p.fenced.Load() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if _, duplicate := paid.LoadOrStore(r.URL.Path, true); !duplicate {
				p.charges.Add(1)
				panic(http.ErrAbortHandler)
			}
		}
		if _, ok := paid.Load(r.URL.Path); !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(p.server.Close)
	p.server.Client().Timeout = 2 * time.Second
	res, err := p.server.Client().Post(p.server.URL+"/"+p.reference, "application/json", nil)
	if err == nil {
		res.Body.Close()
		t.Fatal("charge unexpectedly returned a reply")
	}
	if p.charges.Load() != 1 {
		t.Fatal("charge was not accepted before reply loss")
	}
	p.fenced.Store(true)
	return p
}

func (p *paymentProvider) reconcile(t *testing.T, target *pgtest.Cluster) {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, target.AdminDSN("orders"))
	restoreCheck(t, err)
	defer conn.Close(ctx)
	var reference string
	restoreCheck(t, conn.QueryRow(ctx, `SELECT reference::text FROM simulator.payment
        WHERE reserved AND outcome='unknown'`).Scan(&reference))
	stale, err := p.server.Client().Post(p.server.URL+"/"+reference, "application/json", nil)
	restoreCheck(t, err)
	stale.Body.Close()
	if stale.StatusCode != http.StatusForbidden {
		t.Fatal("payment dispatch was still permitted")
	}
	release := func(ref string) int64 {
		tag, err := conn.Exec(ctx, `UPDATE simulator.payment SET reserved=false
            WHERE reference=$1 AND reserved AND outcome='declined'`, ref)
		restoreCheck(t, err)
		return tag.RowsAffected()
	}
	inquire := func(ref string) bool {
		res, err := p.server.Client().Get(p.server.URL + "/" + ref)
		restoreCheck(t, err)
		res.Body.Close()
		if res.StatusCode != http.StatusOK {
			return false
		}
		tag, err := conn.Exec(ctx, `UPDATE simulator.payment SET outcome='paid'
            WHERE reference=$1 AND reserved AND outcome='unknown'`, ref)
		restoreCheck(t, err)
		return tag.RowsAffected() == 1
	}
	other := uuid.NewString()
	if inquire(other) || release(reference) != 0 || !inquire(reference) || release(reference) != 0 ||
		p.charges.Load() != 1 {
		t.Fatal("provider outcome, charge count or reservation invariant violated")
	}
	p.fenced.Store(false)
	repeat, err := p.server.Client().Post(p.server.URL+"/"+reference, "application/json", nil)
	restoreCheck(t, err)
	repeat.Body.Close()
	if repeat.StatusCode != http.StatusOK || p.charges.Load() != 1 {
		t.Fatal("reusing the recovered provider reference caused a second action")
	}
	_, err = conn.Exec(ctx, "INSERT INTO simulator.payment VALUES ($1,'declined')", other)
	restoreCheck(t, err)
	if release(other) != 1 || release(other) != 0 {
		t.Fatal("a confirmed decline must release its own reservation once")
	}
}
