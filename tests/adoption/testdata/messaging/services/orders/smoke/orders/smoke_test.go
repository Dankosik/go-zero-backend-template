//go:build smoke

package smoke_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"example.com/backend/internal/probe"
	"example.com/backend/tests/adoption/testdata/messaging/internal/gen/catalogv1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
)

type catalog struct {
	catalogv1.UnimplementedCatalogServiceServer
	entered, release chan struct{}
}

func (c catalog) GetOffer(ctx context.Context, req *catalogv1.GetOfferRequest) (*catalogv1.GetOfferResponse, error) {
	close(c.entered)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.release:
		return &catalogv1.GetOfferResponse{ProductId: req.ProductId, AmountMinor: new(int64(100)), Currency: "USD", OfferRevision: new(int64(7))}, nil
	}
}

func send(ctx context.Context, key string) int {
	body := `{"productId":"00000000-0000-4000-8000-000000000001","quantity":1,"amountMinor":100,"currency":"USD","offerRevision":7}`
	req, err := http.NewRequestWithContext(ctx, "POST", "http://"+os.Getenv("SMOKE_ADDR")+"/v1/drafts", strings.NewReader(body))
	if err != nil {
		return 0
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer fixture-buyer")
	req.Header.Set("Idempotency-Key", `"`+key+`"`)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer res.Body.Close()
	if res.StatusCode == 201 {
		var reply struct {
			DraftID string `json:"draftId"`
			Status  string `json:"status"`
			Amount  int    `json:"amountMinor"`
		}
		if json.NewDecoder(res.Body).Decode(&reply) != nil || reply.DraftID == "" || reply.Status != "draft" || reply.Amount != 100 {
			return 0
		}
	}
	return res.StatusCode
}

func TestSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	mode := os.Getenv("SMOKE_MODE")
	peers := probe.PeerAddresses(t)
	const id = "catalog/catalog"
	if len(peers) != 1 || peers[id] == "" || mode == "outage" && os.Getenv("SMOKE_OUTAGE") != id {
		t.Fatal("expected Catalog as the only dependency")
	}
	peer := catalog{entered: make(chan struct{}), release: make(chan struct{})}
	if mode == "drain" {
		listener, err := net.Listen("tcp", peers[id])
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer()
		catalogv1.RegisterCatalogServiceServer(server, peer)
		defer server.Stop()
		go func() { _ = server.Serve(listener) }()
	}
	addr := os.Getenv("SMOKE_ADDR")
	if r := probe.WaitReady(ctx, "http://"+addr, 200, 65536); r.Err != nil || r.Status != 200 {
		t.Fatal("draft API not ready")
	}
	if r := probe.Get(ctx, "http://"+addr+"/livez", 65536); r.Err != nil || r.Status != 200 {
		t.Fatal("draft API not live")
	}
	const known = "00000000-0000-4000-8000-000000000002"
	switch mode {
	case "healthy":
		for _, key := range []string{known, uuid.NewString()} {
			for {
				status := send(ctx, key)
				if status == 201 {
					break
				}
				if status != 503 || ctx.Err() != nil {
					t.Fatalf("draft creation: HTTP %d", status)
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
	case "outage":
		if send(ctx, known) != 201 || send(ctx, uuid.NewString()) != 503 {
			t.Fatal("saved outcome or new request during Catalog outage")
		}
	case "drain":
		result := make(chan int, 1)
		key := uuid.NewString()
	connect:
		for {
			go func() { result <- send(ctx, key) }()
			select {
			case <-peer.entered:
				break connect
			case status := <-result:
				if status != 503 {
					t.Fatalf("drain request finished early: HTTP %d", status)
				}
				time.Sleep(100 * time.Millisecond)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		fmt.Println("SMOKE_TERM")
		if probe.WaitReady(ctx, "http://"+addr, 503, 65536).Status != 503 || send(ctx, known) != 503 {
			t.Fatal("draining API admitted a request")
		}
		close(peer.release)
		fmt.Println("SMOKE_FINISH_REQUEST")
		if status := <-result; status != 201 {
			t.Fatalf("in-flight request: HTTP %d", status)
		}
		fmt.Println("SMOKE_WAIT_CLOSED")
		probe.WaitClosed(t, addr, 2*time.Second)
	default:
		t.Fatal("unexpected smoke mode")
	}
}
