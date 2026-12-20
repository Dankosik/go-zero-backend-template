package pressure

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/backend/internal/platform/postgres"
)

func newFixture(now time.Time) (*Gate, sample) {
	p := policy{
		IntervalMS: 100, FreshMS: 1000, MaxAgeMS: 4000,
		ReserveBytes: 10000, MarginBytes: 1000, MaxWALBytes: 10000, WALMarginBytes: 1000,
		CloseBacklog: 8, ReopenBacklog: 2, ReserveConnections: 2,
	}
	g := &Gate{maxLimit: 3, policy: p, status: status{ProjectedConnections: 20}}
	s := sample{
		storage:   storage{ObservedAt: now, FreeBytes: 12500, WALBytes: 5000},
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

func TestPressureDiagnosticsIndependentOfCapacity(t *testing.T) {
	g, current := newFixture(time.Now())
	current.ObservedAt = current.ObservedAt.UTC()
	state := g.observe(time.Now(), current, "")
	path := filepath.Join(t.TempDir(), "status.json")
	if !writeStatus(path, state) {
		t.Fatal("cannot read status")
	}
	var observed struct {
		FreeBytes, WALBytes int64
		Reason              string
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &observed) != nil || observed.Reason != "recovering" ||
		observed.FreeBytes != current.FreeBytes || observed.WALBytes != current.WALBytes {
		t.Fatalf("status unavailable %v", err)
	}
	if writeStatus(filepath.Join(path, "blocked"), state) || !g.Allow() || !g.PermitCommit() {
		t.Fatal("failed diagnostic output blocked commits")
	}
	g.Release()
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
