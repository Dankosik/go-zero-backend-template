package pressure

import (
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
)

func TestPublishStatusLeavesOtherFilesIntact(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "status")
	probe := path + ".tmp"
	if err := os.WriteFile(probe, []byte("owner data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	previous, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = previous.Close() }()
	if !writeStatus(path, status{Reason: "healthy", Limit: 5}) {
		t.Fatal("status publication failed")
	}
	if data, err := io.ReadAll(previous); err != nil || string(data) != "old" {
		t.Fatalf("changed status for an existing reader: %q, %v", data, err)
	}
	var got status
	if !read(path, &got) || got.Reason != "healthy" || got.Limit != 5 {
		t.Fatalf("unexpected status: %+v", got)
	}
	if data, err := os.ReadFile(probe); err != nil || string(data) != "owner data" {
		t.Fatalf("changed adjacent file: %q, %v", data, err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("status permissions: %v, %v", info, err)
	}
	blocked := filepath.Join(dir, "blocked")
	if err := os.Mkdir(blocked, 0o700); err != nil {
		t.Fatal(err)
	}
	if writeStatus(blocked, status{}) {
		t.Fatal("replaced a directory")
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 3 {
		t.Fatalf("failed publication left temporary files: %v, %v", files, err)
	}
}

func TestPublishStatusPreservesReadersOnEncodingError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "status")
	const original = `{"Reason":"healthy","Limit":5}`
	if err := os.WriteFile(path, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	previous, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = previous.Close() }()

	invalidTime := time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC)
	if writeStatus(path, status{SampledAt: invalidTime, Reason: "disk"}) {
		t.Fatal("published a timestamp outside the RFC 3339 year range")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != original {
		t.Errorf("changed published status: %q, %v", data, err)
	}
	if data, err := io.ReadAll(previous); err != nil || string(data) != original {
		t.Errorf("changed status for an existing reader: %q, %v", data, err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 || files[0].Name() != "status" {
		t.Errorf("failed publication left temporary files: %v, %v", files, err)
	}
}

func newFixture(now time.Time) (*Gate, sample) {
	p := policy{
		IntervalMS: 100, FreshMS: 1000, MaxAgeMS: 4000,
		ReserveBytes: 10000, MarginBytes: 1000, MaxWALBytes: 10000, WALMarginBytes: 1000,
		CloseBacklog: 8, ReopenBacklog: 2, ReserveConnections: 2,
	}
	g := &Gate{maxLimit: 3, policy: p, status: status{ProjectedConnections: 20}}
	s := sample{
		ObservedAt: now, FreeBytes: 12500, WALBytes: 5000,
		SampledAt: now, UsableConnections: 24, Sessions: 10, LSNBytes: 1000,
	}
	return g, s
}

func TestPressureStopsBeforeCommit(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*sample)
	}{
		{"probe expired", "stale", func(s *sample) { s.ObservedAt = s.ObservedAt.Add(-time.Second) }},
		{"database expired", "stale", func(s *sample) { s.SampledAt = s.SampledAt.Add(-time.Second) }},
		{"future probe", "stale", func(s *sample) { s.ObservedAt = s.ObservedAt.Add(time.Second) }},
		{"disk reserve", "disk", func(s *sample) { s.FreeBytes = 11000 }},
		{"disk loss", "disk", func(s *sample) { s.FreeBytes -= 1000 }},
		{"retained WAL", "wal", func(s *sample) { s.WALBytes = 9000 }},
		{"WAL growth", "wal", func(s *sample) { s.LSNBytes += 1000 }},
		{"WAL regression", "wal", func(s *sample) { s.LSNBytes-- }},
		{"surge", "connections", func(s *sample) { s.UsableConnections = 19 }},
		{"other sessions", "connections", func(s *sample) { s.Sessions = 22 }},
		{"exhausted", "age", func(s *sample) { s.OldestMS = 4000 }},
		{"overdue", "age", func(s *sample) { s.OverdueMS = 4000 }},
		{"full", "backlog", func(s *sample) { s.Pending = 8 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			g, current := newFixture(now)
			g.observe(now, current, "")
			if !g.Allow() || !g.PermitCommit() {
				t.Fatal("expected room for a new obligation")
			}
			defer g.Release()
			tc.change(&current)
			state := g.observe(now, current, "")
			if state.Reason != tc.reason || g.PermitCommit() || g.Allow() {
				t.Fatalf("unsafe admission under %s, state %+v", tc.name, state)
			}
		})
	}
}

func TestPressureReopensOnDrainAndLimitsStarts(t *testing.T) {
	now := time.Now().Add(-10 * time.Millisecond)
	g, current := newFixture(now)
	current.AllocatedBytes = 1 << 30
	current.Scheduled = 40
	current.Pending = 9
	if g.observe(now, current, "").Reason != "backlog" || g.Allow() {
		t.Fatal("admitted above the high water mark")
	}
	current.Pending = 5
	current.Completed = 4
	if g.observe(now, current, "").Reason != "hold" || g.Allow() {
		t.Fatal("reopened in the hysteresis band")
	}
	current.Pending = 2
	if g.observe(now, current, "").Reason != "hold" || g.Allow() {
		t.Fatal("missing jobs alone do not prove useful drain")
	}
	current.Pending = 1
	current.Completed++
	now = now.Add(time.Millisecond)
	current.ObservedAt = now
	if g.observe(now, current, "").Limit != 1 || !g.Allow() {
		t.Fatal("first recovering slot unavailable")
	}
	g.Release()
	if g.Allow() {
		t.Fatal("unbounded starts between probes")
	}
	current.Pending = 0
	current.Completed++
	for want := 2; want <= 3; want++ {
		if got := g.observe(now, current, "").Limit; got != want {
			t.Fatalf("got %d slots, want %d", got, want)
		}
	}
	if g.observe(now, current, "database").Limit > 0 || g.Allow() {
		t.Fatal("database error left the gate open")
	}
	if g.observe(now, current, "").Limit != 0 {
		t.Fatal("reopened on pre-failure storage evidence")
	}
	g.Close()
	if g.observe(now, current, "").Reason != "stopped" || g.Allow() {
		t.Fatal("late sample undid stop")
	}
}

func TestPressureRequestChecksFreshnessIndependently(t *testing.T) {
	now := time.Now().Add(-time.Minute)
	g, current := newFixture(now)
	if g.observe(now, current, "").Limit == 0 || g.Allow() || g.PermitCommit() {
		t.Fatal("stalled sampler left a live permit")
	}
}

func TestPressureOptionalProbeStillBoundsConcurrentMisses(t *testing.T) {
	t.Setenv("ORDERS_PRESSURE_CONFIG", "")
	g, err := Start(t.Context(), postgres.Config{MaxConns: 8}, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	var wg sync.WaitGroup
	var active atomic.Int32
	for range 24 {
		wg.Go(func() {
			if g.Allow() {
				active.Add(1)
			}
		})
	}
	wg.Wait()
	if active.Load() != 3 {
		t.Fatalf("got %d concurrent permits", active.Load())
	}
	for range active.Load() {
		g.Release()
	}
	if !g.Allow() {
		t.Fatal("did not return capacity")
	}
	g.Release()
}
