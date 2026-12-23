package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"example.org/acme/internal/platform/jetstream"
	"example.org/acme/internal/platform/postgres"
	"example.org/acme/services/inventory/events/subscriber"
)

type startupProbe struct {
	Config
	MonitorURL string
}

func loadStartupProbe(t *testing.T) startupProbe {
	t.Helper()
	raw, err := os.ReadFile("startup.json")
	if err != nil {
		t.Fatal(err)
	}
	var setup startupProbe
	if err := json.Unmarshal(raw, &setup); err != nil {
		t.Fatal(err)
	}
	setup.LogicalConsumer = subscriber.LogicalConsumer
	setup.Durable = subscriber.DefaultDurable
	setup.Generation = "g1"
	return setup
}

func newConnectionObservers(t *testing.T, ctx context.Context, setup startupProbe) (func() (int, int64), func() (int, int64)) {
	t.Helper()
	observer, err := postgres.NewWorkerPool(ctx, "inventory", setup.Postgres)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(observer.Close)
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
	return sessions, connections
}

func TestStartupFailureClosesConnections(t *testing.T) {
	setup := loadStartupProbe(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	sessions, connections := newConnectionObservers(t, ctx, setup)

	_, pgBefore := sessions()
	_, natsBefore := connections()
	if err := run(ctx, setup.Config); !errors.Is(err, subscriber.ErrAccess) {
		t.Fatalf("run with revoked stock update grant: got %v, want ErrAccess", err)
	}
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		pgOpen, pgTotal := sessions()
		natsOpen, natsTotal := connections()
		if pgOpen == 0 && natsOpen == 0 && pgTotal > pgBefore && natsTotal == natsBefore {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after revoked grant run: PostgreSQL %d open, %d new sessions, NATS %d open, %d new connections (want 0)",
				pgOpen, pgTotal-pgBefore, natsOpen, natsTotal-natsBefore)
		}
	}
}

func TestStartupBindFailureClosesBothConnections(t *testing.T) {
	setup := loadStartupProbe(t)
	setup.Durable = "DOES_NOT_EXIST"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	sessions, connections := newConnectionObservers(t, ctx, setup)

	_, pgBefore := sessions()
	_, natsBefore := connections()
	if err := run(ctx, setup.Config); !errors.Is(err, jetstream.ErrUnavailable) {
		t.Fatalf("run with missing durable: got %v, want jetstream.ErrUnavailable", err)
	}
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		pgOpen, pgTotal := sessions()
		natsOpen, natsTotal := connections()
		if pgOpen == 0 && natsOpen == 0 && pgTotal > pgBefore && natsTotal > natsBefore {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after bind failure run: PostgreSQL %d open, %d new sessions, NATS %d open, %d new connections",
				pgOpen, pgTotal-pgBefore, natsOpen, natsTotal-natsBefore)
		}
	}
}
