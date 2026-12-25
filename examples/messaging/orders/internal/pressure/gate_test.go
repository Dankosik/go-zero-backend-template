package pressure

import (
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
	if g.status.Reason != "stale" {
		t.Fatalf("stale permit left reason %q, want %q", g.status.Reason, "stale")
	}
}

func TestPressureFaultPreservesLastKnownGoodBaseline(t *testing.T) {
	t.Run("database_fault_preserves_wal_baseline", func(t *testing.T) {
		now := time.Now().Add(-10 * time.Millisecond)
		g, current := newFixture(now)
		if state := g.observe(now, current, ""); state.Limit == 0 {
			t.Fatalf("expected open gate on baseline, got %+v", state)
		}

		now = now.Add(time.Millisecond)
		faulted := g.observe(now, sample{SampledAt: now}, "database")
		if faulted.Reason != "database" || faulted.Limit != 0 || faulted.ProbeErrors != 1 {
			t.Fatalf("unexpected fault state: %+v", faulted)
		}
		if faulted.LSNBytes != current.LSNBytes || faulted.FreeBytes != current.FreeBytes {
			t.Fatalf("fault overwrote baseline sample: %+v", faulted.sample)
		}

		now = now.Add(time.Millisecond)
		next := current
		next.ObservedAt = now
		next.SampledAt = now
		next.LSNBytes += g.policy.WALMarginBytes
		recovered := g.observe(now, next, "")
		if recovered.Reason != "wal" || recovered.Limit != 0 {
			t.Fatalf("WAL surge across database fault was missed: %+v", recovered)
		}
	})

	t.Run("probe_fault_preserves_disk_baseline", func(t *testing.T) {
		now := time.Now().Add(-10 * time.Millisecond)
		g, current := newFixture(now)
		current.FreeBytes = 15000
		if state := g.observe(now, current, ""); state.Limit == 0 {
			t.Fatalf("expected open gate on baseline, got %+v", state)
		}

		now = now.Add(time.Millisecond)
		faulted := g.observe(now, sample{SampledAt: now}, "probe")
		if faulted.Reason != "probe" || faulted.Limit != 0 {
			t.Fatalf("unexpected probe fault state: %+v", faulted)
		}

		now = now.Add(time.Millisecond)
		next := current
		next.ObservedAt = now
		next.SampledAt = now
		next.FreeBytes -= g.policy.MarginBytes
		recovered := g.observe(now, next, "")
		if recovered.Reason != "disk" || recovered.Limit != 0 {
			t.Fatalf("disk loss across probe fault was missed: %+v", recovered)
		}
	})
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

func TestPressureThrottledState(t *testing.T) {
	now := time.Now().Add(-10 * time.Millisecond)
	g, current := newFixture(now)
	for range 3 {
		now = now.Add(time.Millisecond)
		current.ObservedAt = now
		current.SampledAt = now
		g.observe(now, current, "")
	}
	if g.status.Reason != "open" || g.status.Limit != 3 {
		t.Fatalf("expected open gate at limit 3, got %+v", g.status)
	}

	now = now.Add(time.Millisecond)
	current.ObservedAt = now
	current.SampledAt = now
	current.Pending = 5
	state := g.observe(now, current, "")
	if state.Reason != "throttled" || state.Limit != 1 || state.Remaining != 1 {
		t.Fatalf("expected throttled state with limit=1 remaining=1, got %+v", state)
	}
	if !g.Allow() || !g.PermitCommit() {
		t.Fatal("throttled gate refused its single permitted request")
	}
	if g.Allow() {
		t.Fatal("throttled gate admitted a second concurrent request")
	}
	g.Release()
	if g.Allow() {
		t.Fatal("throttled gate exceeded per-sample remaining budget")
	}

	now = now.Add(time.Millisecond)
	current.ObservedAt = now
	current.SampledAt = now
	current.Pending = 0
	state = g.observe(now, current, "")
	if state.Reason != "recovering" || state.Limit != 2 || state.Remaining != 2 {
		t.Fatalf("expected recovery from throttled state, got %+v", state)
	}
}
