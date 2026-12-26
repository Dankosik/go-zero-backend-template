package telemetry

import (
	"math"
	"runtime/metrics"
	"slices"
	"testing"
	"time"
)

func TestGogcPercentDecoding(t *testing.T) {
	if got := gogcPercent(100); got != 100 {
		t.Fatalf("gogcPercent(100) = %d, want 100", got)
	}
	if got := gogcPercent(0); got != 0 {
		t.Fatalf("gogcPercent(0) = %d, want 0", got)
	}
	if got := gogcPercent(math.MaxUint64); got != -1 {
		t.Fatalf("gogcPercent(MaxUint64 / GOGC=off) = %d, want -1", got)
	}
}

func TestRebinRuntimeHistogram(t *testing.T) {
	// Native buckets: [-Inf, 0, 0.0005, 0.001, 0.002, 0.01, 0.05, 0.2, 2.0, +Inf]
	// Counts:            3    5       7      11    13    17    19   23   29
	h := &metrics.Float64Histogram{
		Buckets: []float64{math.Inf(-1), 0, 0.0005, 0.001, 0.002, 0.01, 0.05, 0.2, 2.0, math.Inf(1)},
		Counts:  []uint64{3, 5, 7, 11, 13, 17, 19, 23, 29},
	}
	targets := []float64{0.001, 0.01, 0.1}
	start := time.Unix(100, 0)
	ts := time.Unix(110, 0)

	dp, ok := rebinRuntimeHistogram(h, targets, start, ts)
	if !ok {
		t.Fatal("rebinRuntimeHistogram returned ok=false on valid histogram")
	}

	// Targets snap to native upper bounds >= target: 0.001 -> 0.001, 0.01 -> 0.01, 0.1 -> 0.2.
	wantBounds := []float64{0.001, 0.01, 0.2}
	if !slices.Equal(dp.Bounds, wantBounds) {
		t.Fatalf("Bounds = %v, want %v", dp.Bounds, wantBounds)
	}
	// Counts merged by native upper bound:
	//   <= 0.001: [-Inf,0)=3 + [0,0.0005)=5 + [0.0005,0.001)=7 => 15
	//   <= 0.01:  [0.001,0.002)=11 + [0.002,0.01)=13           => 24
	//   <= 0.2:   [0.01,0.05)=17 + [0.05,0.2)=19               => 36
	//   +Inf:     [0.2,2.0)=23 + [2.0,+Inf)=29                 => 52
	wantCounts := []uint64{15, 24, 36, 52}
	if !slices.Equal(dp.BucketCounts, wantCounts) {
		t.Fatalf("BucketCounts = %v, want %v", dp.BucketCounts, wantCounts)
	}
	if dp.Count != 127 {
		t.Fatalf("Count = %d, want 127", dp.Count)
	}
	// Sum from finite positive native lower bounds:
	//   0.0005*7 + 0.001*11 + 0.002*13 + 0.01*17 + 0.05*19 + 0.2*23 + 2.0*29 = 63.7605
	const wantSum = 63.7605
	if math.IsNaN(dp.Sum) || math.IsInf(dp.Sum, 0) || math.Abs(dp.Sum-wantSum) > 1e-9 {
		t.Fatalf("Sum = %v, want %v", dp.Sum, wantSum)
	}
	if !dp.StartTime.Equal(start) || !dp.Time.Equal(ts) {
		t.Fatalf("timestamps = (%v, %v), want (%v, %v)", dp.StartTime, dp.Time, start, ts)
	}
	// Mutating source backing array after rebin must not mutate returned datapoint.
	h.Counts[0] = 999
	h.Buckets[2] = 999
	if dp.BucketCounts[0] != 15 || dp.Bounds[0] != 0.001 {
		t.Fatalf("rebinned datapoint aliased source histogram slices: bounds=%v counts=%v", dp.Bounds, dp.BucketCounts)
	}

	// Degenerate histogram returns ok=false.
	if _, ok := rebinRuntimeHistogram(nil, targets, start, ts); ok {
		t.Fatal("expected ok=false for nil histogram")
	}
	if _, ok := rebinRuntimeHistogram(&metrics.Float64Histogram{Buckets: []float64{0}}, targets, start, ts); ok {
		t.Fatal("expected ok=false for degenerate histogram")
	}
}
