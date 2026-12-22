//go:build integration

package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zeromicro/go-zero/rest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/handler"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/examples/messaging/orders/internal/svc"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/runtime"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/fixtures/pgtest"
)

const (
	product = "00000000-0000-4000-8000-000000000001"
	body    = `{"productId":"` + product + `","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}`
	key     = `"30000000-0000-4000-8000-000000000001"`
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func post(ctx context.Context, serve http.HandlerFunc, payload string, keys ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, "POST", "/v1/drafts", strings.NewReader(payload))
	r.Header.Set("Authorization", "Bearer fixture-buyer")
	r.Header.Set("Content-Type", "application/json")
	for _, k := range keys {
		r.Header.Add("Idempotency-Key", k)
	}
	w := httptest.NewRecorder()
	serve(w, r)
	return w
}

func problem(t *testing.T, w *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var p struct {
		Code string `json:"code"`
	}
	if w.Code != status || w.Header().Get("Content-Type") != "application/problem+json" ||
		json.Unmarshal(w.Body.Bytes(), &p) != nil || p.Code != code {
		t.Fatalf("want %d %s, got %d %s", status, code, w.Code, w.Body.String())
	}
}

func startCatalog(t *testing.T, dir string) (string, *exec.Cmd) {
	t.Helper()
	check(t, exec.CommandContext(t.Context(), "go", "build", "-tags=integration", "-o", dir+"/catalog", "../../../integration/cmd/catalog").Run())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	addr := listener.Addr().String()
	check(t, listener.Close())
	cmd := exec.CommandContext(t.Context(), dir+"/catalog")
	cmd.Env = append(os.Environ(), "CATALOG_ADDR="+addr, "CATALOG_CALLS="+dir+"/calls")
	cmd.Stderr = os.Stderr
	check(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return addr, cmd
}

func mount(t *testing.T, cluster *pgtest.Cluster, target, access string) (*svc.ServiceContext, http.HandlerFunc) {
	t.Helper()
	config := local.Config{ListenOn: "127.0.0.1:8080", Profile: "local", MaxConcurrent: 32, MaxBytes: 4096, TimeoutMillis: 1800}
	service, err := svc.New(config, local.Peer{Target: target, TimeoutMillis: 400}, cluster.Config("orders_app"))
	check(t, err)
	t.Cleanup(func() { check(t, service.Close()) })
	server, err := web.New("orders", config, service.Ready)
	check(t, err)
	handler.Register(server.Routes, service.Drafts, config.MaxBytes, buyer.Access(access))
	router, err := rest.NewServerless(server.Routes)
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for {
		_, err := service.Drafts.Catalog.GetOffer(ctx, &catalogv1.GetOfferRequest{ProductId: product})
		if err == nil {
			break
		}
		check(t, ctx.Err())
		time.Sleep(20 * time.Millisecond)
	}
	return service, router.Serve
}

func pending(t *testing.T, db *pgx.Conn, wait string, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for {
		var blocked bool
		check(t, db.QueryRow(ctx, `SELECT count(*)=$2 FROM pg_catalog.pg_locks
            WHERE NOT granted AND locktype=$1`, wait, count).Scan(&blocked))
		if blocked {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func checkDrafts(t *testing.T, cluster *pgtest.Cluster, want int) {
	t.Helper()
	ctx := t.Context()
	fresh, err := pgx.Connect(ctx, cluster.AdminDSN("orders"))
	check(t, err)
	defer fresh.Close(ctx)
	var drafts, receipts, publications, expiries int
	check(t, fresh.QueryRow(ctx, `SELECT (SELECT count(*) FROM app.order_draft),
            (SELECT count(*) FROM app.draft_request),
            (SELECT count(*) FROM app.river_job WHERE kind='publish_event_v1'),
            (SELECT count(*) FROM app.river_job WHERE kind='order_draft_expiry_v1')`).
		Scan(&drafts, &receipts, &publications, &expiries))
	if drafts != want || receipts != want || publications != want || expiries != want {
		t.Fatalf("wanted %d of each, got drafts=%d receipts=%d publications=%d expiries=%d", want, drafts, receipts, publications, expiries)
	}
}

type controlledCatalog struct {
	catalogv1.UnimplementedCatalogServiceServer
	calls atomic.Int32
	next  chan func(context.Context) error
}

func (c *controlledCatalog) GetOffer(ctx context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	c.calls.Add(1)
	select {
	case fault := <-c.next:
		if err := fault(ctx); err != nil {
			return nil, err
		}
	default:
	}
	return &catalogv1.GetOfferResponse{ProductId: req.GetProductId(), AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7))}, nil
}

func serveCatalog(t *testing.T) (*controlledCatalog, string) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	catalog := &controlledCatalog{next: make(chan func(context.Context) error, 1)}
	server := grpc.NewServer()
	catalogv1.RegisterCatalogServiceServer(server, catalog)
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		check(t, <-stopped)
	})
	return catalog, listener.Addr().String()
}

func TestOrdersReplayProductAccess(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	catalog, target := serveCatalog(t)
	service, original := mount(t, cluster, target, "")
	other := uuid.New()
	changed := strings.Replace(body, product, other.String(), 1)
	var revoked atomic.Bool
	server, err := rest.NewServer(rest.RestConf{})
	check(t, err)
	handler.Register(server, service.Drafts, 4096, func(r *http.Request) handler.Buyer {
		b := buyer.Access("")(r)
		b.CanOrder = func(id uuid.UUID) bool {
			return id == other || id.String() == product && !revoked.Load()
		}
		return b
	})
	router, err := rest.NewServerless(server)
	check(t, err)
	for _, path := range []string{"initial", "catalog failure", "conflicting insert"} {
		t.Run(path, func(t *testing.T) {
			k := `"` + uuid.NewString() + `"`
			revoked.Store(true)
			ctx := t.Context()
			before := catalog.calls.Load()
			retry := make(chan *httptest.ResponseRecorder, 1)
			release := make(chan struct{})
			if path != "initial" {
				entered := make(chan struct{})
				catalog.next <- func(ctx context.Context) error {
					close(entered)
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
						if path == "catalog failure" {
							return status.Error(codes.Unavailable, "offline")
						}
						return nil
					}
				}
				go func() { retry <- post(ctx, router.Serve, changed, k) }()
				select {
				case <-entered:
				case early := <-retry:
					t.Fatalf("HTTP %d before Catalog", early.Code)
				}
			}
			winner := post(ctx, original, body, k)
			close(release)
			if path == "initial" {
				retry <- post(ctx, router.Serve, changed, k)
			}
			denied := <-retry
			if winner.Code != http.StatusCreated {
				t.Fatalf("winner returned HTTP %d", winner.Code)
			}
			problem(t, denied, 403, "forbidden")
			revoked.Store(false)
			problem(t, post(ctx, router.Serve, changed, k), 422, "idempotency_payload_mismatch")
			want := int32(2)
			if path == "initial" {
				want = 1
			}
			if got := catalog.calls.Load() - before; got != want {
				t.Fatalf("got %d Catalog calls, want %d", got, want)
			}
		})
	}
	checkDrafts(t, cluster, 3)
}

func TestOrdersCatalogDeadline(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	catalog, target := serveCatalog(t)
	_, a := mount(t, cluster, target, "")
	_, b := mount(t, cluster, target, "")
	before := catalog.calls.Load()
	parent, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancel()
	catalog.next <- func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	expired := post(parent, a, body, key)
	check(t, parent.Err())
	if catalog.calls.Load() != before+1 {
		t.Fatal("expected one timed out Catalog lookup")
	}
	checkDrafts(t, cluster, 0)
	problem(t, expired, 504, "timeout")

	catalog.next <- func(context.Context) error { return status.Error(codes.Unavailable, "offline") }
	problem(t, post(t.Context(), a, body, key), 503, "dependency_unavailable")
	if catalog.calls.Load() != before+2 {
		t.Fatal("expected one unavailable Catalog lookup")
	}
	checkDrafts(t, cluster, 0)

	entered := make(chan struct{})
	catalog.next <- func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	delayed := make(chan *httptest.ResponseRecorder, 1)
	go func() { delayed <- post(t.Context(), b, body, key) }()
	select {
	case <-entered:
	case w := <-delayed:
		t.Fatalf("got HTTP %d before Catalog lookup", w.Code)
	}
	winner := post(t.Context(), a, body, key)
	replay := <-delayed
	if winner.Code != 201 || replay.Code != 201 || !bytes.Equal(winner.Body.Bytes(), replay.Body.Bytes()) {
		t.Fatalf("delayed request missed concurrent winner, HTTP %d and %d", replay.Code, winner.Code)
	}
	if got := catalog.calls.Load() - before; got != 4 {
		t.Fatalf("got %d Catalog lookups for four requests", got)
	}
	checkDrafts(t, cluster, 1)
}

func TestOrdersReplay(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	db, err := pgx.Connect(ctx, cluster.AdminDSN("orders"))
	check(t, err)
	defer db.Close(ctx)

	dir := t.TempDir()
	target, catalog := startCatalog(t, dir)
	access := dir + "/grant"
	check(t, os.WriteFile(access, []byte("allow"), 0o600))
	service, a := mount(t, cluster, target, access)
	_, b := mount(t, cluster, target, access)
	for _, keys := range [][]string{nil, {key, key}, {key + ", " + key}, {strings.Trim(key, `"`)}} {
		problem(t, post(ctx, a, body, keys...), 400, "invalid_request")
	}
	for _, bad := range []string{
		strings.Replace(body, `"amountMinor":100,`, "", 1),
		strings.Replace(body, `"quantity":1`, `"quantity":1,"quantity":1`, 1),
		strings.Replace(body, `"quantity":1`, `"quantity":1,"extra":0`, 1),
		body + body,
	} {
		problem(t, post(ctx, a, bad, key), 400, "invalid_request")
	}
	calls, err := os.ReadFile(dir + "/calls")
	check(t, err)
	for _, remaining := range []time.Duration{500 * time.Millisecond, 899 * time.Millisecond, 900 * time.Millisecond} {
		short, cancel := context.WithTimeout(ctx, remaining)
		problem(t, post(short, a, body, key), 504, "timeout")
		cancel()
	}
	afterTimeout, err := os.ReadFile(dir + "/calls")
	check(t, err)
	if !bytes.Equal(calls, afterTimeout) {
		t.Fatal("insufficient time for local completion reached catalog")
	}
	problem(t, post(ctx, a, strings.Replace(body, "100,", "0,", 1), key), 409, "version_conflict")
	problem(t, post(ctx, a, strings.Replace(body, "7}", "6}", 1), key), 409, "version_conflict")
	checkDrafts(t, cluster, 0)

	bad := repository.Request{
		TenantID: uuid.NewString(), PrincipalID: uuid.NewString(), Key: uuid.NewString(),
		Intent: repository.Intent{ProductID: uuid.Nil.String(), Quantity: 1, AmountMinor: 100, Currency: "USD", OfferRevision: 7},
	}
	if _, err := service.Drafts.Store.Save(ctx, bad, func() bool { return true }); err == nil {
		t.Fatal("event encoding with zero product ID unexpectedly succeeded")
	}
	bad.Intent.ProductID = product
	bad.Intent.Quantity = -1
	if _, err := service.Drafts.Store.Save(ctx, bad, func() bool { return true }); err == nil {
		t.Fatal("invalid draft persisted")
	}
	_, err = db.Exec(ctx, `REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM orders_app`)
	check(t, err)
	problem(t, post(ctx, a, body, key), 503, "dependency_unavailable")
	_, err = db.Exec(ctx, `GRANT USAGE ON SEQUENCE app.river_job_id_seq TO orders_app`)
	check(t, err)
	_, err = db.Exec(ctx, `REVOKE INSERT ON app.draft_request FROM orders_app`)
	check(t, err)
	problem(t, post(ctx, a, body, key), 503, "dependency_unavailable")
	_, err = db.Exec(ctx, `GRANT INSERT ON app.draft_request TO orders_app`)
	check(t, err)
	checkDrafts(t, cluster, 0)

	lock, err := db.Begin(ctx)
	check(t, err)
	defer func() { _ = lock.Rollback(ctx) }()
	_, err = lock.Exec(ctx, `LOCK TABLE app.river_job IN SHARE MODE`)
	check(t, err)
	winner := make(chan *httptest.ResponseRecorder, 1)
	go func() { winner <- post(ctx, a, body, key) }()
	pending(t, db, "relation", 1)
	problem(t, post(ctx, a, body, key), 409, "idempotency_in_progress")
	equal, conflict := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
	changed := strings.Replace(body, `"quantity":1`, `"quantity":2`, 1)
	go func() { equal <- post(ctx, b, body, key) }()
	go func() { conflict <- post(ctx, b, changed, key) }()
	pending(t, db, "transactionid", 2)
	check(t, lock.Rollback(ctx))
	original := <-winner
	if original.Code != 201 {
		t.Fatalf("winner returned %d %s", original.Code, original.Body)
	}
	retry := <-equal
	if retry.Code != 201 || !bytes.Equal(original.Body.Bytes(), retry.Body.Bytes()) {
		t.Fatalf("unexpected winning receipt %d %s", retry.Code, retry.Body)
	}
	problem(t, <-conflict, 422, "idempotency_payload_mismatch")
	checkDrafts(t, cluster, 1)
	var draft repository.Response
	check(t, json.Unmarshal(original.Body.Bytes(), &draft))
	if draft.Status != "draft" || draft.Revision != 1 || draft.AmountMinor != 100 || draft.ProductID != product || draft.ExpiresAt.IsZero() {
		t.Fatal("accepted draft does not match the authorized snapshot")
	}
	tag, err := db.Exec(ctx, `UPDATE app.order_draft SET status='expired',revision=2 WHERE draft_id=$1`, draft.DraftID)
	check(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatal("draft missing after commit")
	}
	before, err := os.ReadFile(dir + "/calls")
	check(t, err)
	problem(t, post(ctx, b, strings.Replace(body, product, uuid.NewString(), 1), key), 403, "forbidden")
	unread := strings.NewReader(body)
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/drafts", unread)
	unauthorized := httptest.NewRecorder()
	b(unauthorized, request)
	problem(t, unauthorized, 401, "unauthorized")
	if unread.Len() != len(body) {
		t.Fatal("unauthenticated body was read")
	}
	check(t, os.WriteFile(access, []byte("deny"), 0o600))
	problem(t, post(ctx, b, "bad input", key), 403, "forbidden")
	problem(t, post(ctx, b, body, key), 403, "forbidden")
	problem(t, post(ctx, b, changed, key), 403, "forbidden")
	check(t, os.WriteFile(access, []byte("allow"), 0o600))
	problem(t, post(ctx, b, changed, key), 422, "idempotency_payload_mismatch")
	if replay := post(ctx, b, body, key); replay.Code != 201 || !bytes.Equal(original.Body.Bytes(), replay.Body.Bytes()) {
		t.Fatal("expiry changed the historical reply")
	}
	after, err := os.ReadFile(dir + "/calls")
	check(t, err)
	if len(before) == 0 || !bytes.Equal(before, after) {
		t.Fatal("replay or conflict reached catalog")
	}
	check(t, catalog.Process.Kill())
	_ = catalog.Wait()
	start := time.Now()
	problem(t, post(ctx, b, body, `"`+uuid.NewString()+`"`), 503, "dependency_unavailable")
	if time.Since(start) > time.Second {
		t.Fatal("new work exceeded dependency budget")
	}
	if replay := post(ctx, b, body, key); replay.Code != 201 || !bytes.Equal(original.Body.Bytes(), replay.Body.Bytes()) {
		t.Fatal("offline replay did not recover the saved reply")
	}
	checkDrafts(t, cluster, 1)

	for _, scope := range []repository.Request{
		{TenantID: "10000000-0000-4000-8000-000000000001", PrincipalID: uuid.NewString()},
		{TenantID: uuid.NewString(), PrincipalID: "20000000-0000-4000-8000-000000000001"},
	} {
		scope.Key, scope.Intent = strings.Trim(key, `"`), draft.Intent
		if _, err := service.Drafts.Store.Lookup(ctx, scope); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("expected a replay miss for a different buyer scope, got %v", err)
		}
		other, err := service.Drafts.Store.Save(ctx, scope, func() bool { return true })
		check(t, err)
		if other.DraftID == draft.DraftID {
			t.Fatal("receipt leaked across buyer scopes")
		}
		server, err := rest.NewServer(rest.RestConf{})
		check(t, err)
		handler.Register(server, service.Drafts, 4096, func(*http.Request) handler.Buyer {
			return handler.Buyer{
				TenantID:    uuid.MustParse(scope.TenantID),
				PrincipalID: uuid.MustParse(scope.PrincipalID),
				CanOrder:    func(id uuid.UUID) bool { return id.String() == product },
			}
		})
		router, err := rest.NewServerless(server)
		check(t, err)
		replayed := post(ctx, router.Serve, body, key)
		var got repository.Response
		if replayed.Code != http.StatusCreated || json.Unmarshal(replayed.Body.Bytes(), &got) != nil || got.DraftID != other.DraftID {
			t.Fatal("handler did not replay the authorized buyer's receipt with Catalog offline")
		}
	}
	checkDrafts(t, cluster, 3)
}
