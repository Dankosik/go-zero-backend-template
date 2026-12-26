package telemetry_test

import (
	"errors"
	"math"
	"net/http"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"example.com/backend/internal/platform/telemetry"
)

func collectManualMetrics(t *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	out := make(map[string]metricdata.Metrics)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if _, dup := out[m.Name]; dup {
				t.Fatalf("duplicate metric %q across scopes", m.Name)
			}
			out[m.Name] = m
		}
	}
	return out
}

func TestObserveRuntimeRejectsNilProvider(t *testing.T) {
	stop, err := telemetry.ObserveRuntime(nil)
	if !errors.Is(err, telemetry.ErrConfig) || stop != nil {
		t.Fatalf("ObserveRuntime(nil) = (nonNil=%t, %v), want (false, ErrConfig)", stop != nil, err)
	}
}

func TestObserveRuntimeAndProducerMetrics(t *testing.T) {
	prevLimit := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prevLimit) })
	prevGOGC := debug.SetGCPercent(150)
	t.Cleanup(func() { debug.SetGCPercent(prevGOGC) })

	reader := sdkmetric.NewManualReader(sdkmetric.WithProducer(telemetry.NewSchedulerLatencyProducer()))
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(t.Context()) })

	stop, err := telemetry.ObserveRuntime(mp)
	if err != nil {
		t.Fatalf("ObserveRuntime() = %v", err)
	}
	t.Cleanup(stop)

	// Collect with unlimited GOMEMLIMIT: go.memory.limit must be omitted.
	metrics := collectManualMetrics(t, reader)
	if _, ok := metrics["go.memory.limit"]; ok {
		t.Fatalf("expected go.memory.limit to be omitted when unlimited, got %+v", metrics["go.memory.limit"])
	}

	// Set a finite limit and re-collect: go.memory.limit must report the exact configured limit.
	const testLimit int64 = 512 << 20
	debug.SetMemoryLimit(testLimit)
	metrics = collectManualMetrics(t, reader)

	required := []string{
		"go.memory.used",
		"go.memory.limit",
		"go.memory.gc.goal",
		"go.memory.allocated",
		"go.memory.gc.cycles",
		"go.cpu.time",
		"go.goroutine.count",
		"go.processor.limit",
		"go.config.gogc",
		"go.schedule.duration",
		"go_memory_heap_live_bytes",
		"go_gc_limiter_last_enabled_cycle",
		"go_threads",
		"go_goroutines_runnable",
	}
	for _, name := range required {
		if _, ok := metrics[name]; !ok {
			t.Fatalf("missing runtime metric %q", name)
		}
	}

	limitSum, ok := metrics["go.memory.limit"].Data.(metricdata.Sum[int64])
	if !ok || limitSum.IsMonotonic || len(limitSum.DataPoints) != 1 || limitSum.DataPoints[0].Value != testLimit {
		t.Fatalf("unexpected go.memory.limit = %+v, want non-monotonic sum %d", metrics["go.memory.limit"].Data, testLimit)
	}

	usedSum, ok := metrics["go.memory.used"].Data.(metricdata.Sum[int64])
	if !ok || usedSum.IsMonotonic {
		t.Fatalf("unexpected go.memory.used data type: %T", metrics["go.memory.used"].Data)
	}
	var seenMemTypes []string
	var totalUsed int64
	for _, dp := range usedSum.DataPoints {
		if v, exists := dp.Attributes.Value("go.memory.type"); exists {
			seenMemTypes = append(seenMemTypes, v.AsString())
		}
		totalUsed += dp.Value
	}
	slices.Sort(seenMemTypes)
	if !slices.Equal(seenMemTypes, []string{"other", "stack"}) || totalUsed <= 0 {
		t.Fatalf("go.memory.used types=%v total=%d, want [other stack] with positive total", seenMemTypes, totalUsed)
	}

	cpuSum, ok := metrics["go.cpu.time"].Data.(metricdata.Sum[float64])
	if !ok || !cpuSum.IsMonotonic {
		t.Fatalf("unexpected go.cpu.time data: %+v", metrics["go.cpu.time"].Data)
	}
	var seenCPUStates []string
	for _, dp := range cpuSum.DataPoints {
		if v, exists := dp.Attributes.Value("go.cpu.state"); exists {
			seenCPUStates = append(seenCPUStates, v.AsString())
		}
	}
	slices.Sort(seenCPUStates)
	if !slices.Equal(seenCPUStates, []string{"gc", "idle", "scavenge", "user"}) {
		t.Fatalf("go.cpu.time states=%v, want [gc idle scavenge user]", seenCPUStates)
	}

	schedHist, ok := metrics["go.schedule.duration"].Data.(metricdata.Histogram[float64])
	if !ok || len(schedHist.DataPoints) != 1 {
		t.Fatalf("unexpected go.schedule.duration data: %+v", metrics["go.schedule.duration"].Data)
	}
	dp := schedHist.DataPoints[0]
	if len(dp.Bounds) == 0 || len(dp.Bounds) > 12 || len(dp.BucketCounts) != len(dp.Bounds)+1 {
		t.Fatalf("unbounded or malformed go.schedule.duration buckets: len(Bounds)=%d len(Counts)=%d", len(dp.Bounds), len(dp.BucketCounts))
	}
	if !slices.IsSorted(dp.Bounds) || dp.Bounds[0] <= 0 || math.IsInf(dp.Bounds[len(dp.Bounds)-1], 0) {
		t.Fatalf("invalid go.schedule.duration bounds: %v", dp.Bounds)
	}
	var bucketTotal uint64
	for _, c := range dp.BucketCounts {
		bucketTotal += c
	}
	if bucketTotal != dp.Count {
		t.Fatalf("go.schedule.duration count=%d != sum(BucketCounts)=%d", dp.Count, bucketTotal)
	}
	if math.IsNaN(dp.Sum) || math.IsInf(dp.Sum, 0) || dp.Sum < 0 {
		t.Fatalf("invalid go.schedule.duration sum: %v", dp.Sum)
	}
	if dp.StartTime.IsZero() || dp.Time.Before(dp.StartTime) {
		t.Fatalf("invalid go.schedule.duration timestamps: start=%v time=%v", dp.StartTime, dp.Time)
	}

	procSum, ok := metrics["go.processor.limit"].Data.(metricdata.Sum[int64])
	if !ok || len(procSum.DataPoints) != 1 || procSum.DataPoints[0].Value != int64(runtime.GOMAXPROCS(0)) {
		t.Fatalf("go.processor.limit = %+v, want %d", metrics["go.processor.limit"].Data, runtime.GOMAXPROCS(0))
	}
	gogcSum, ok := metrics["go.config.gogc"].Data.(metricdata.Sum[int64])
	if !ok || gogcSum.IsMonotonic || len(gogcSum.DataPoints) != 1 || gogcSum.DataPoints[0].Value != 150 {
		t.Fatalf("go.config.gogc = %+v, want non-monotonic sum 150", metrics["go.config.gogc"].Data)
	}
	goroutinesSum, ok := metrics["go.goroutine.count"].Data.(metricdata.Sum[int64])
	if !ok || len(goroutinesSum.DataPoints) != 1 || goroutinesSum.DataPoints[0].Value <= 0 {
		t.Fatalf("go.goroutine.count = %+v, want > 0", metrics["go.goroutine.count"].Data)
	}
	allocSum, ok := metrics["go.memory.allocated"].Data.(metricdata.Sum[int64])
	if !ok || !allocSum.IsMonotonic || len(allocSum.DataPoints) != 1 || allocSum.DataPoints[0].Value <= 0 {
		t.Fatalf("go.memory.allocated = %+v, want monotonic > 0", metrics["go.memory.allocated"].Data)
	}
	cyclesSum, ok := metrics["go.memory.gc.cycles"].Data.(metricdata.Sum[int64])
	if !ok || !cyclesSum.IsMonotonic || len(cyclesSum.DataPoints) != 1 || cyclesSum.DataPoints[0].Value < 0 {
		t.Fatalf("go.memory.gc.cycles = %+v, want monotonic >= 0", metrics["go.memory.gc.cycles"].Data)
	}
	threadsGauge, ok := metrics["go_threads"].Data.(metricdata.Gauge[int64])
	if !ok || len(threadsGauge.DataPoints) != 1 || threadsGauge.DataPoints[0].Value <= 0 {
		t.Fatalf("go_threads = %+v, want > 0", metrics["go_threads"].Data)
	}
	limiterGauge, ok := metrics["go_gc_limiter_last_enabled_cycle"].Data.(metricdata.Gauge[int64])
	if !ok || len(limiterGauge.DataPoints) != 1 || limiterGauge.DataPoints[0].Value < 0 {
		t.Fatalf("go_gc_limiter_last_enabled_cycle = %+v, want >= 0", metrics["go_gc_limiter_last_enabled_cycle"].Data)
	}
	runnableGauge, ok := metrics["go_goroutines_runnable"].Data.(metricdata.Gauge[int64])
	if !ok || len(runnableGauge.DataPoints) != 1 || runnableGauge.DataPoints[0].Value < 0 {
		t.Fatalf("go_goroutines_runnable = %+v, want >= 0", metrics["go_goroutines_runnable"].Data)
	}
	liveGauge, ok := metrics["go_memory_heap_live_bytes"].Data.(metricdata.Gauge[int64])
	if !ok || len(liveGauge.DataPoints) != 1 || liveGauge.DataPoints[0].Value < 0 || liveGauge.DataPoints[0].Value > totalUsed {
		t.Fatalf("go_memory_heap_live_bytes = %+v, want in [0, %d]", metrics["go_memory_heap_live_bytes"].Data, totalUsed)
	}
	goalSum, ok := metrics["go.memory.gc.goal"].Data.(metricdata.Sum[int64])
	if !ok || goalSum.IsMonotonic || len(goalSum.DataPoints) != 1 || goalSum.DataPoints[0].Value <= 0 {
		t.Fatalf("go.memory.gc.goal = %+v, want > 0", metrics["go.memory.gc.goal"].Data)
	}

	// GOGC=off (-1) must be decoded to -1 rather than overflowing to MaxInt64.
	debug.SetGCPercent(-1)
	offMetrics := collectManualMetrics(t, reader)
	offGOGC, ok := offMetrics["go.config.gogc"].Data.(metricdata.Sum[int64])
	if !ok || len(offGOGC.DataPoints) != 1 || offGOGC.DataPoints[0].Value != -1 {
		t.Fatalf("go.config.gogc(off) = %+v, want -1", offMetrics["go.config.gogc"].Data)
	}
	debug.SetGCPercent(prevGOGC)

	// Concurrent collections must remain race-free across observer and producer.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			var rm metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &rm); err != nil {
				t.Errorf("concurrent Collect() = %v", err)
			}
		})
	}
	wg.Wait()

	// Unregister removes only the observers, even when called concurrently.
	wg.Go(stop)
	wg.Go(stop)
	wg.Wait()
	afterStop := collectManualMetrics(t, reader)
	if _, ok := afterStop["go.goroutine.count"]; ok {
		t.Fatalf("expected observable runtime metrics to stop after unregister")
	}
	if _, ok := afterStop["go.schedule.duration"]; !ok {
		t.Fatal("unregister removed the reader's scheduler histogram")
	}
}

func TestStartExportsRuntimeMetricsOverOTLP(t *testing.T) {
	prevLimit := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prevLimit) })

	saveGlobals(t)
	_ = captureLogs(t)
	const configuredLimit int64 = 384 << 20
	debug.SetMemoryLimit(configuredLimit)

	srv, caFile, captured := newTLSCollector(t, http.StatusOK)
	rt, err := telemetry.Start(t.Context(), "invitations", telemetry.Config{
		Enabled:          true,
		Endpoint:         strings.TrimPrefix(srv.URL, "https://"),
		CAFile:           caFile,
		SampleRatio:      1,
		ExportIntervalMs: 100,
	})
	if err != nil {
		t.Fatalf("Start(enabled) = %v", err)
	}
	if err := rt.Shutdown(2 * time.Second); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}

	_, metricNames := decodeOTLPNames(t, captured)
	for _, want := range []string{
		"go.memory.used",
		"go.memory.limit",
		"go.cpu.time",
		"go.goroutine.count",
		"go.processor.limit",
		"go.schedule.duration",
		"go_memory_heap_live_bytes",
		"go_gc_limiter_last_enabled_cycle",
	} {
		if !metricNames[want] {
			t.Fatalf("OTLP export missing runtime metric %q (got %v)", want, metricNames)
		}
	}
}
