//go:build integration

package handler_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/backend/examples/messaging/orders/integration/buyer"
	"example.com/backend/examples/messaging/orders/internal/handler"
	"example.com/backend/examples/messaging/orders/internal/repository"
	"example.com/backend/examples/messaging/orders/internal/svc"
	"example.com/backend/examples/rpc/gen/catalogv1"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/oteltest"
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

func mount(t *testing.T, cluster *pgtest.Cluster, target, access string) (*svc.ServiceContext, http.HandlerFunc) {
	t.Helper()
	return mountWithConfig(t, cluster.Config("orders_app"), target, buyer.Access(access))
}

func pending(t *testing.T, db *pgx.Conn, wait string, count int) {
	t.Helper()
	pgtest.AwaitSQL(t, db, time.Second, time.Millisecond, `SELECT count(*)=$2 FROM pg_catalog.pg_locks
        WHERE NOT granted AND locktype=$1`, wait, count)
}

func checkDrafts(t *testing.T, cluster *pgtest.Cluster, want int) {
	t.Helper()
	ctx := t.Context()
	fresh, err := pgx.Connect(ctx, cluster.AdminDSN("orders"))
	check(t, err)
	defer func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = fresh.Close(cleanCtx)
	}()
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
	reply atomic.Pointer[catalogv1.GetOfferResponse]
	stop  func()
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
	if r := c.reply.Load(); r != nil {
		return r, nil
	}
	return &catalogv1.GetOfferResponse{ProductId: req.GetProductId(), AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7))}, nil
}

func serveCatalog(t *testing.T) (*controlledCatalog, string) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	server := grpc.NewServer()
	stopped := make(chan error, 1)
	wait := sync.OnceValue(func() error {
		server.Stop()
		return <-stopped
	})
	catalog := &controlledCatalog{
		next: make(chan func(context.Context) error, 1),
		stop: func() {
			t.Helper()
			check(t, wait())
		},
	}
	catalogv1.RegisterCatalogServiceServer(server, catalog)
	go func() { stopped <- server.Serve(listener) }()
	t.Cleanup(func() {
		if err := wait(); err != nil {
			t.Errorf("catalog server exit: %v", err)
		}
	})
	return catalog, listener.Addr().String()
}

func TestExpiryEnqueueFailure(t *testing.T) {
	ctx := t.Context()
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	_, target := serveCatalog(t)
	_, serve := mount(t, cluster, target, "")
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("orders"))
	check(t, err)
	defer func() { _ = admin.Close(ctx) }()
	_, err = admin.Exec(ctx, `CREATE FUNCTION app.hold_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(777);
			RETURN NEW;
		END $$;
		CREATE TRIGGER hold_expiry BEFORE INSERT ON app.river_job FOR EACH ROW
			WHEN (NEW.kind = 'order_draft_expiry_v1') EXECUTE FUNCTION app.hold_expiry();
		SELECT pg_advisory_lock(777)`)
	check(t, err)
	blocked := post(ctx, serve, body, key)
	checkDrafts(t, cluster, 0)
	problem(t, blocked, 503, "dependency_unavailable")
	cfg := cluster.Config("orders_app")
	cfg.WriteStatementTimeoutMillis = 200
	_, short := mountWithConfig(t, cfg, target, buyer.Access(""))
	problem(t, post(ctx, short, body, key), 504, "timeout")
	checkDrafts(t, cluster, 0)
	_, err = admin.Exec(ctx, "SELECT pg_advisory_unlock(777)")
	check(t, err)
	if retry := post(ctx, serve, body, key); retry.Code != http.StatusCreated {
		t.Fatalf("retry after expiry lock timeout returned %d", retry.Code)
	}
	checkDrafts(t, cluster, 1)
}

func TestOrdersReplayProductAccess(t *testing.T) {
	cluster := pgtest.Start(t)
	cluster.Provision(t, "../..", "orders", "app,worker")
	catalog, target := serveCatalog(t)
	service, original := mount(t, cluster, target, "")
	other := uuid.New()
	changed := strings.Replace(body, product, other.String(), 1)
	var revoked atomic.Bool
	mux := http.NewServeMux()
	handler.Register(mux, service.Drafts, 4096, func(r *http.Request) handler.Buyer {
		b := buyer.Access("")(r)
		b.CanOrder = func(id uuid.UUID) bool {
			return id == other || id.String() == product && !revoked.Load()
		}
		return b
	})
	for _, path := range []string{"initial", "catalog failure", "conflicting insert"} {
		t.Run(path, func(t *testing.T) {
			reader := oteltest.RecordMetrics(t)
			k := `"` + uuid.New().String() + `"`
			revoked.Store(true)
			ctx := t.Context()
			reqCtx, cancelReq := context.WithCancel(ctx)
			before := catalog.calls.Load()
			retry := make(chan *httptest.ResponseRecorder, 1)
			release := make(chan struct{})
			releaseOnce := sync.OnceFunc(func() { close(release) })
			var wg sync.WaitGroup
			defer func() {
				cancelReq()
				releaseOnce()
				wg.Wait()
				select {
				case <-catalog.next:
				default:
				}
			}()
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
				wg.Go(func() { retry <- post(reqCtx, mux.ServeHTTP, changed, k) })
				select {
				case <-entered:
				case early := <-retry:
					t.Fatalf("HTTP %d before Catalog", early.Code)
				}
			}
			winner := post(ctx, original, body, k)
			releaseOnce()
			if path == "initial" {
				retry <- post(ctx, mux.ServeHTTP, changed, k)
			}
			denied := <-retry
			if winner.Code != http.StatusCreated {
				t.Fatalf("winner returned HTTP %d", winner.Code)
			}
			problem(t, denied, 403, "forbidden")
			revoked.Store(false)
			problem(t, post(ctx, mux.ServeHTTP, changed, k), 422, "idempotency_payload_mismatch")
			outcomes := map[string]int64{}
			for _, point := range oteltest.IntSumPoints(t, oteltest.CollectMetrics(t, reader), "idempotency_outcomes_total") {
				if op, _ := point.Attributes.Value("operation"); op.AsString() != "create_draft" {
					t.Fatalf("unexpected operation %q", op.AsString())
				}
				outcome, _ := point.Attributes.Value("op_outcome")
				outcomes[outcome.AsString()] += point.Value
			}
			if outcomes["denied"] != 1 || outcomes["mismatch"] != 1 || outcomes["created"] != 1 {
				t.Fatalf("create outcomes = %v, want one created, denied and mismatch", outcomes)
			}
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

	for _, malformed := range []*catalogv1.GetOfferResponse{
		{ProductId: "other", AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7))},
		{ProductId: product, Currency: "USD", OfferRevision: new(int64(7))},
		{ProductId: product, AmountMinor: new(int64(100)), Currency: "EUR", OfferRevision: new(int64(7))},
	} {
		catalog.reply.Store(malformed)
		problem(t, post(t.Context(), a, body, key), 502, "invalid_reply")
	}
	catalog.reply.Store(nil)
	checkDrafts(t, cluster, 0)
	before = catalog.calls.Load() - 2

	entered := make(chan struct{})
	catalog.next <- func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	reqCtx, cancelReq := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelReq()
		wg.Wait()
	}()
	delayed := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { delayed <- post(reqCtx, b, body, key) })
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
	t.Cleanup(func() {
		cleanCtx, stop := cleanupContext(t)
		defer stop()
		_ = db.Close(cleanCtx)
	})

	revoke := func(revokeSQL, grantSQL string) func() {
		t.Helper()
		_, err := db.Exec(ctx, revokeSQL)
		check(t, err)
		restore := sync.OnceFunc(func() {
			cleanCtx, stop := cleanupContext(t)
			defer stop()
			if _, err := db.Exec(cleanCtx, grantSQL); err != nil {
				t.Errorf("restore grant (%s): %v", grantSQL, err)
			}
		})
		t.Cleanup(restore)
		return restore
	}

	dir := t.TempDir()
	catalog, target := serveCatalog(t)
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
	if catalog.calls.Load() != 0 {
		t.Fatal("invalid request reached catalog")
	}
	problem(t, post(ctx, a, strings.Replace(body, "100,", "0,", 1), key), 409, "version_conflict")
	problem(t, post(ctx, a, strings.Replace(body, "7}", "6}", 1), key), 409, "version_conflict")
	checkDrafts(t, cluster, 0)

	bad := repository.Request{
		TenantID: uuid.New().String(), PrincipalID: uuid.New().String(), Key: uuid.New().String(),
		Intent: repository.Intent{ProductID: uuid.Nil().String(), Quantity: 1, AmountMinor: 100, Currency: "USD", OfferRevision: 7},
	}
	if _, err := service.Drafts.Store.Save(ctx, bad); err == nil {
		t.Fatal("event encoding with zero product ID unexpectedly succeeded")
	}
	bad.Intent.ProductID = product
	bad.Intent.Quantity = -1
	if _, err := service.Drafts.Store.Save(ctx, bad); err == nil {
		t.Fatal("invalid draft persisted")
	}

	restoreSeq := revoke(
		`REVOKE USAGE ON SEQUENCE app.river_job_id_seq FROM orders_app`,
		`GRANT USAGE ON SEQUENCE app.river_job_id_seq TO orders_app`,
	)
	problem(t, post(ctx, a, body, key), 503, "dependency_unavailable")
	restoreSeq()

	restoreDraftReq := revoke(
		`REVOKE INSERT ON app.draft_request FROM orders_app`,
		`GRANT INSERT ON app.draft_request TO orders_app`,
	)
	problem(t, post(ctx, a, body, key), 503, "dependency_unavailable")
	restoreDraftReq()
	checkDrafts(t, cluster, 0)

	lock, err := db.Begin(ctx)
	check(t, err)
	reqCtx, cancelReqs := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancelReqs()
		_ = postgres.Rollback(ctx, lock)
		wg.Wait()
	}()
	_, err = lock.Exec(ctx, `LOCK TABLE app.river_job IN SHARE MODE`)
	check(t, err)
	winner := make(chan *httptest.ResponseRecorder, 1)
	wg.Go(func() { winner <- post(reqCtx, a, body, key) })
	pending(t, db, "relation", 1)
	problem(t, post(ctx, a, body, key), 409, "idempotency_in_progress")
	equal, conflict := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
	changed := strings.Replace(body, `"quantity":1`, `"quantity":2`, 1)
	wg.Go(func() { equal <- post(reqCtx, b, body, key) })
	wg.Go(func() { conflict <- post(reqCtx, b, changed, key) })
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
	before := catalog.calls.Load()
	problem(t, post(ctx, b, strings.Replace(body, product, uuid.New().String(), 1), key), 403, "forbidden")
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
	if before == 0 || catalog.calls.Load() != before {
		t.Fatal("replay or conflict reached catalog")
	}
	catalog.stop()
	start := time.Now()
	problem(t, post(ctx, b, body, `"`+uuid.New().String()+`"`), 503, "dependency_unavailable")
	if time.Since(start) > time.Second {
		t.Fatal("new work exceeded dependency budget")
	}
	if replay := post(ctx, b, body, key); replay.Code != 201 || !bytes.Equal(original.Body.Bytes(), replay.Body.Bytes()) {
		t.Fatal("offline replay did not recover the saved reply")
	}
	rawKey := strings.Trim(key, `"`)
	for _, corrupt := range []struct {
		name    string
		payload string
		alter   string
		restore string
	}{
		{
			name:    "comparison_version",
			payload: body,
			alter:   `UPDATE app.draft_request SET comparison_version=2 WHERE idempotency_key=$1`,
			restore: `UPDATE app.draft_request SET comparison_version=1 WHERE idempotency_key=$1`,
		},
		{
			name:    "response_version",
			payload: body,
			alter:   `UPDATE app.draft_request SET response_version=2 WHERE idempotency_key=$1`,
			restore: `UPDATE app.draft_request SET response_version=1 WHERE idempotency_key=$1`,
		},
		{
			name:    "corrupt_saved_product",
			payload: changed,
			alter:   `UPDATE app.draft_request SET intent=jsonb_set(intent, '{productId}', '"not-a-uuid"') WHERE idempotency_key=$1`,
			restore: `UPDATE app.draft_request SET intent=jsonb_set(intent, '{productId}', to_jsonb($2::text)) WHERE idempotency_key=$1`,
		},
	} {
		t.Run("draft_request_"+corrupt.name, func(t *testing.T) {
			_, err := db.Exec(t.Context(), corrupt.alter, rawKey)
			check(t, err)
			restoreRow := sync.OnceFunc(func() {
				cleanCtx, stop := cleanupContext(t)
				defer stop()
				var restoreErr error
				if strings.Contains(corrupt.restore, "$2") {
					_, restoreErr = db.Exec(cleanCtx, corrupt.restore, rawKey, product)
				} else {
					_, restoreErr = db.Exec(cleanCtx, corrupt.restore, rawKey)
				}
				if restoreErr != nil {
					t.Errorf("restore draft_request %s: %v", corrupt.name, restoreErr)
				}
			})
			t.Cleanup(restoreRow)
			problem(t, post(t.Context(), b, corrupt.payload, key), 500, "outcome_unknown")
			restoreRow()
		})
	}
	if replay := post(ctx, b, body, key); replay.Code != 201 || !bytes.Equal(original.Body.Bytes(), replay.Body.Bytes()) {
		t.Fatal("replay failed after restoring draft_request")
	}
	checkDrafts(t, cluster, 1)

	for _, scope := range []repository.Request{
		{TenantID: "10000000-0000-4000-8000-000000000001", PrincipalID: uuid.New().String()},
		{TenantID: uuid.New().String(), PrincipalID: "20000000-0000-4000-8000-000000000001"},
	} {
		scope.Key, scope.Intent = strings.Trim(key, `"`), draft.Intent
		if _, found, err := service.Drafts.Store.Lookup(ctx, scope); err != nil || found {
			t.Fatalf("expected a replay miss for a different buyer scope, got found=%v err=%v", found, err)
		}
		other, err := service.Drafts.Store.Save(ctx, scope)
		check(t, err)
		if other.DraftID == draft.DraftID {
			t.Fatal("receipt leaked across buyer scopes")
		}
		mux := http.NewServeMux()
		handler.Register(mux, service.Drafts, 4096, func(*http.Request) handler.Buyer {
			return handler.Buyer{
				TenantID:    uuid.MustParse(scope.TenantID),
				PrincipalID: uuid.MustParse(scope.PrincipalID),
				CanOrder:    func(id uuid.UUID) bool { return id.String() == product },
			}
		})
		replayed := post(ctx, mux.ServeHTTP, body, key)
		var got repository.Response
		if replayed.Code != http.StatusCreated || json.Unmarshal(replayed.Body.Bytes(), &got) != nil || got.DraftID != other.DraftID {
			t.Fatal("handler did not replay the authorized buyer's receipt with Catalog offline")
		}
	}
	checkDrafts(t, cluster, 3)
}
