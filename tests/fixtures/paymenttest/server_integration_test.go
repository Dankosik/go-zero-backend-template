//go:build integration

package paymenttest_test

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"example.com/backend/internal/platform/postgres"
	"example.com/backend/tests/fixtures/paymenttest"
	"example.com/backend/tests/fixtures/pgtest"
)

func TestServerReplayAndInquiryByIDActions(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cluster := pgtest.Start(t)
	cluster.Prepare(t, "provider", "app")
	admin, err := pgx.Connect(ctx, cluster.AdminDSN("provider"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = admin.Close(cleanCtx)
	})
	if err := paymenttest.Provision(ctx, admin); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.NewPool(ctx, "provider", cluster.Config("provider_app"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	srv := paymenttest.Start(t, pool)
	client := newPaymentTestClient(t, srv.CAFile)
	const chargeBody = `{"merchant_ref":"m-1","reservation_ref":"r-1","amount_minor":500,"currency":"USD","payment_token":"tok_ok"}`

	postCharge := func(ctx context.Context, idemKey, attemptID string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/charges", strings.NewReader(chargeBody))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+srv.CurrentAPIKey())
		req.Header.Set("User-Agent", "paymenttest-integration/1.0")
		req.Header.Set("Idempotency-Key", idemKey)
		if attemptID != "" {
			req.Header.Set("X-Attempt-Id", attemptID)
		}
		return client.Do(req)
	}
	getByID := func(ctx context.Context, chargeID string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/charges/"+chargeID, http.NoBody)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+srv.OperatorAPIKey)
		req.Header.Set("User-Agent", "paymenttest-integration/1.0")
		return client.Do(req)
	}

	resp, err := postCharge(t.Context(), "idem-1", "att-1")
	if err != nil {
		t.Fatal(err)
	}
	var created struct {
		ID string `json:"id"`
	}
	err = json.UnmarshalRead(resp.Body, &created)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || created.ID == "" {
		t.Fatalf("initial charge got status=%d body=%+v err=%v", resp.StatusCode, created, err)
	}

	srv.QueueCharge("idem-1", paymenttest.ChargeAction{RawReply: `{"id":"raw-replay"}`})
	rawResp, err := postCharge(t.Context(), "idem-1", "att-2")
	if err != nil {
		t.Fatal(err)
	}
	rawBody, err := io.ReadAll(rawResp.Body)
	_ = rawResp.Body.Close()
	if err != nil || rawResp.StatusCode != http.StatusOK || rawResp.Header.Get("Idempotent-Replayed") != "true" || string(rawBody) != `{"id":"raw-replay"}` {
		t.Fatalf("replay RawReply got status=%d header=%q body=%q err=%v", rawResp.StatusCode, rawResp.Header.Get("Idempotent-Replayed"), rawBody, err)
	}

	heldAttempt := make(chan string, 1)
	srv.QueueCharge("idem-1", paymenttest.ChargeAction{HoldCommittedAttempt: heldAttempt})
	holdCtx, cancelHold := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() {
		cancelHold()
		wg.Wait()
	}()
	holdErr := make(chan error, 1)
	wg.Go(func() {
		r, err := postCharge(holdCtx, "idem-1", "att-replay-hold")
		if err == nil {
			_ = r.Body.Close()
		}
		holdErr <- err
	})
	select {
	case gotAttempt := <-heldAttempt:
		if gotAttempt != "att-replay-hold" {
			t.Fatalf("HoldCommittedAttempt = %q, want att-replay-hold", gotAttempt)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for replay HoldCommittedAttempt")
	}
	cancelHold()
	wg.Wait()
	if err := <-holdErr; err == nil {
		t.Fatal("expected cancelled replay HoldCommittedAttempt to fail")
	}

	srv.QueueInquiry(created.ID, paymenttest.InquiryAction{Status: http.StatusServiceUnavailable})
	errResp, err := getByID(t.Context(), created.ID)
	if err != nil {
		t.Fatal(err)
	}
	errBody, err := io.ReadAll(errResp.Body)
	_ = errResp.Body.Close()
	if err != nil || errResp.StatusCode != http.StatusServiceUnavailable || string(errBody) != `{"code":"provider_error"}` {
		t.Fatalf("by-ID default ErrorCode got status=%d body=%q err=%v", errResp.StatusCode, errBody, err)
	}

	srv.QueueInquiry(created.ID, paymenttest.InquiryAction{RawReply: `{"id":"raw-by-id"}`})
	rawIDResp, err := getByID(t.Context(), created.ID)
	if err != nil {
		t.Fatal(err)
	}
	rawIDBody, err := io.ReadAll(rawIDResp.Body)
	_ = rawIDResp.Body.Close()
	if err != nil || rawIDResp.StatusCode != http.StatusOK || string(rawIDBody) != `{"id":"raw-by-id"}` {
		t.Fatalf("by-ID RawReply got status=%d body=%q err=%v", rawIDResp.StatusCode, rawIDBody, err)
	}

	inqHeld := make(chan struct{})
	srv.QueueInquiry(created.ID, paymenttest.InquiryAction{HoldUntilDisconnect: inqHeld})
	inqCtx, cancelInq := context.WithCancel(t.Context())
	inqErr := make(chan error, 1)
	wg.Go(func() {
		r, err := getByID(inqCtx, created.ID)
		if err == nil {
			_ = r.Body.Close()
		}
		inqErr <- err
	})
	select {
	case <-inqHeld:
	case <-time.After(3 * time.Second):
		cancelInq()
		wg.Wait()
		t.Fatal("timed out waiting for by-ID HoldUntilDisconnect")
	}
	cancelInq()
	wg.Wait()
	if err := <-inqErr; err == nil {
		t.Fatal("expected cancelled by-ID HoldUntilDisconnect to fail")
	}
}
