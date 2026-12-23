package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"example.org/acme/internal/platform/postgres"
	"example.org/acme/services/inventory/events/subscriber"
)

func TestStartupFailureClosesConnections(t *testing.T) {
	raw, err := os.ReadFile("startup.json")
	if err != nil {
		t.Fatal(err)
	}
	var setup struct {
		Config
		MonitorURL string
	}
	if err := json.Unmarshal(raw, &setup); err != nil {
		t.Fatal(err)
	}
	setup.LogicalConsumer = subscriber.LogicalConsumer
	setup.Durable = subscriber.DefaultDurable
	setup.Generation = "g1"
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	observer, err := postgres.NewWorkerPool(ctx, "inventory", setup.Postgres)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	sessions := func() (int, int64) {
		var active int
		var total int64
		err := observer.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM pg_stat_activity WHERE usename = current_user AND pid <> pg_backend_pid()),
			sessions FROM pg_stat_database WHERE datname = current_database()`).Scan(&active, &total)
		if err != nil {
			t.Fatal(err)
		}
		return active, total
	}
	connections := func() (int, int64) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, setup.MonitorURL+"/varz", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := (&http.Client{Timeout: time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var stats struct {
			Active int   `json:"connections"`
			Total  int64 `json:"total_connections"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
			t.Fatal(err)
		}
		return stats.Active, stats.Total
	}
	_, pgBefore := sessions()
	_, natsBefore := connections()
	if err := run(ctx, setup.Config); !errors.Is(err, subscriber.ErrAccess) {
		t.Fatalf("run with revoked stock update grant: got %v, want ErrAccess", err)
	}
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		pgOpen, pgTotal := sessions()
		natsOpen, natsTotal := connections()
		if pgOpen == 0 && natsOpen == 0 && pgTotal > pgBefore && natsTotal > natsBefore {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after run: PostgreSQL %d open, %d new sessions, NATS %d open, %d new connections",
				pgOpen, pgTotal-pgBefore, natsOpen, natsTotal-natsBefore)
		}
	}
}
