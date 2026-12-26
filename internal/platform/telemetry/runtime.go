package telemetry

import (
	"context"
	"fmt"
	"math"
	"runtime/metrics"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/sdk/instrumentation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/semconv/v1.45.0/goconv"

	"example.com/backend/internal/platform/runtime"
)

const runtimeScopeName = "example.com/backend/internal/platform/telemetry/runtime"

func ObserveRuntime(provider metric.MeterProvider) (unregister func(), err error) {
	if provider == nil {
		return nil, fmt.Errorf("%w: missing meter provider", ErrConfig)
	}
	meter := provider.Meter(runtimeScopeName, metric.WithSchemaURL(semconv.SchemaURL))

	samples := make([]metrics.Sample, 0, 18)
	addSample := func(name string) int {
		samples = append(samples, metrics.Sample{Name: name})
		return len(samples) - 1
	}
	instruments := make([]metric.Observable, 0, 13)

	memoryUsed, err := goconv.NewMemoryUsed(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, memoryUsed.Inst())
	idxMemTotal := addSample("/memory/classes/total:bytes")
	idxMemHeapReleased := addSample("/memory/classes/heap/released:bytes")
	idxMemHeapStacks := addSample("/memory/classes/heap/stacks:bytes")

	memoryLimit, err := goconv.NewMemoryLimit(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, memoryLimit.Inst())
	idxMemLimit := addSample(local.MetricGOMEMLIMIT)

	memoryGCGoal, err := goconv.NewMemoryGCGoal(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, memoryGCGoal.Inst())
	idxMemGCGoal := addSample("/gc/heap/goal:bytes")

	memoryAllocated, err := goconv.NewMemoryAllocated(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, memoryAllocated.Inst())
	idxMemAllocated := addSample("/gc/heap/allocs:bytes")

	gcCycles, err := goconv.NewMemoryGCCyclesObservable(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, gcCycles.Inst())
	idxGCCycles := addSample("/gc/cycles/total:gc-cycles")

	cpuTime, err := goconv.NewCPUTimeObservable(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, cpuTime.Inst())
	idxCPUUser := addSample("/cpu/classes/user:cpu-seconds")
	idxCPUGCTotal := addSample("/cpu/classes/gc/total:cpu-seconds")
	idxCPUScavengeTotal := addSample("/cpu/classes/scavenge/total:cpu-seconds")
	idxCPUIdle := addSample("/cpu/classes/idle:cpu-seconds")

	goroutineCount, err := goconv.NewGoroutineCount(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, goroutineCount.Inst())
	idxGoroutines := addSample("/sched/goroutines:goroutines")

	processorLimit, err := goconv.NewProcessorLimit(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, processorLimit.Inst())
	idxProcessorLimit := addSample(local.MetricGOMAXPROCS)

	configGOGC, err := goconv.NewConfigGogc(meter)
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, configGOGC.Inst())
	idxConfigGOGC := addSample(local.MetricGOGC)

	gauges := [...]struct {
		sample            int
		name, description string
		gauge             metric.Int64ObservableGauge
	}{
		{
			sample:      addSample("/gc/heap/live:bytes"),
			name:        "go_memory_heap_live_bytes",
			description: "Heap memory occupied by live objects marked by the previous GC cycle.",
		},
		{
			sample:      addSample("/gc/limiter/last-enabled:gc-cycle"),
			name:        "go_gc_limiter_last_enabled_cycle",
			description: "GC cycle when the Go GC CPU limiter was last enabled (0 if never enabled).",
		},
		{
			sample:      addSample("/sched/threads/total:threads"),
			name:        "go_threads",
			description: "Current count of live OS threads owned by the Go runtime.",
		},
		{
			sample:      addSample("/sched/goroutines/runnable:goroutines"),
			name:        "go_goroutines_runnable",
			description: "Count of runnable goroutines waiting for CPU execution.",
		},
	}
	for i := range gauges {
		g := &gauges[i]
		g.gauge, err = meter.Int64ObservableGauge(g.name, metric.WithDescription(g.description))
		if err != nil {
			return nil, err
		}
		instruments = append(instruments, g.gauge)
	}

	memStackOpt := metric.WithAttributes(memoryUsed.AttrMemoryType(goconv.MemoryTypeStack))
	memOtherOpt := metric.WithAttributes(memoryUsed.AttrMemoryType(goconv.MemoryTypeOther))
	cpuUserOpt := metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateUser))
	cpuGCOpt := metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateGC))
	cpuScavengeOpt := metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateScavenge))
	cpuIdleOpt := metric.WithAttributes(cpuTime.AttrCPUState(goconv.CPUStateIdle))

	var mu sync.Mutex
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		mu.Lock()
		defer mu.Unlock()
		metrics.Read(samples)

		total := readUint64(samples[idxMemTotal])
		released := readUint64(samples[idxMemHeapReleased])
		stacks := readUint64(samples[idxMemHeapStacks])
		var used, other uint64
		if total > released {
			used = total - released
		}
		if used > stacks {
			other = used - stacks
		}
		o.ObserveInt64(memoryUsed.Inst(), clampInt64(stacks), memStackOpt)
		o.ObserveInt64(memoryUsed.Inst(), clampInt64(other), memOtherOpt)

		if limit, configured := local.ConfiguredMemoryLimit(samples[idxMemLimit].Value); configured {
			o.ObserveInt64(memoryLimit.Inst(), limit)
		}
		o.ObserveInt64(memoryGCGoal.Inst(), clampInt64(readUint64(samples[idxMemGCGoal])))
		o.ObserveInt64(memoryAllocated.Inst(), clampInt64(readUint64(samples[idxMemAllocated])))
		o.ObserveInt64(gcCycles.Inst(), clampInt64(readUint64(samples[idxGCCycles])))

		o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUUser]), cpuUserOpt)
		o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUGCTotal]), cpuGCOpt)
		o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUScavengeTotal]), cpuScavengeOpt)
		o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUIdle]), cpuIdleOpt)

		o.ObserveInt64(goroutineCount.Inst(), clampInt64(readUint64(samples[idxGoroutines])))
		o.ObserveInt64(processorLimit.Inst(), local.ProcessorLimit(samples[idxProcessorLimit].Value))
		if percent, ok := local.GOGCPercent(samples[idxConfigGOGC].Value); ok {
			o.ObserveInt64(configGOGC.Inst(), percent)
		}

		for _, g := range gauges {
			o.ObserveInt64(g.gauge, clampInt64(readUint64(samples[g.sample])))
		}
		return nil
	}, instruments...)
	if err != nil {
		return nil, err
	}
	return func() { _ = reg.Unregister() }, nil
}

const metricScheduleLatencies = "/sched/latencies:seconds"

var scheduleLatencyTargets = []float64{
	0.0001,
	0.00025,
	0.0005,
	0.001,
	0.0025,
	0.005,
	0.01,
	0.025,
	0.05,
	0.1,
	0.25,
	1.0,
}

type schedulerLatencyProducer struct {
	mu        sync.Mutex
	startTime time.Time
	samples   []metrics.Sample
}

func NewSchedulerLatencyProducer() sdkmetric.Producer {
	return &schedulerLatencyProducer{
		startTime: time.Now(),
		samples:   []metrics.Sample{{Name: metricScheduleLatencies}},
	}
}

func (p *schedulerLatencyProducer) Produce(context.Context) ([]metricdata.ScopeMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	metrics.Read(p.samples)
	v := p.samples[0].Value
	if v.Kind() != metrics.KindFloat64Histogram {
		return nil, nil
	}
	dp, ok := rebinRuntimeHistogram(v.Float64Histogram(), scheduleLatencyTargets, p.startTime, time.Now())
	if !ok {
		return nil, nil
	}
	return []metricdata.ScopeMetrics{
		{
			Scope: instrumentation.Scope{
				Name:      runtimeScopeName,
				SchemaURL: semconv.SchemaURL,
			},
			Metrics: []metricdata.Metrics{
				{
					Name:        goconv.ScheduleDuration{}.Name(),
					Description: goconv.ScheduleDuration{}.Description(),
					Unit:        goconv.ScheduleDuration{}.Unit(),
					Data: metricdata.Histogram[float64]{
						Temporality: metricdata.CumulativeTemporality,
						DataPoints:  []metricdata.HistogramDataPoint[float64]{dp},
					},
				},
			},
		},
	}, nil
}

func rebinRuntimeHistogram(h *metrics.Float64Histogram, targets []float64, start, ts time.Time) (metricdata.HistogramDataPoint[float64], bool) {
	if h == nil || len(h.Counts) == 0 || len(h.Buckets) != len(h.Counts)+1 {
		return metricdata.HistogramDataPoint[float64]{}, false
	}
	bounds := snapUpperBounds(h.Buckets[1:], targets)
	if len(bounds) == 0 {
		return metricdata.HistogramDataPoint[float64]{}, false
	}
	counts := make([]uint64, len(bounds)+1)
	var total uint64
	var lowerBoundSum float64
	dst := 0
	for i, c := range h.Counts {
		upper := h.Buckets[i+1]
		for dst < len(bounds) && upper > bounds[dst] {
			dst++
		}
		counts[dst] += c
		total += c
		bucketLower := h.Buckets[i]
		if c > 0 && bucketLower > 0 && !math.IsInf(bucketLower, 0) {
			lowerBoundSum += bucketLower * float64(c)
		}
	}
	return metricdata.HistogramDataPoint[float64]{
		StartTime:    start,
		Time:         ts,
		Count:        total,
		Sum:          lowerBoundSum,
		Bounds:       bounds,
		BucketCounts: counts,
		Attributes:   attribute.NewSet(),
	}, true
}

func snapUpperBounds(nativeUpper, targets []float64) []float64 {
	bounds := make([]float64, 0, len(targets))
	pos := 0
	for _, target := range targets {
		for pos < len(nativeUpper) && (math.IsInf(nativeUpper[pos], -1) || nativeUpper[pos] < target) {
			pos++
		}
		if pos >= len(nativeUpper) || math.IsInf(nativeUpper[pos], 1) {
			break
		}
		b := nativeUpper[pos]
		if len(bounds) == 0 || b > bounds[len(bounds)-1] {
			bounds = append(bounds, b)
		}
	}
	return bounds
}

func readUint64(s metrics.Sample) uint64 {
	if s.Value.Kind() == metrics.KindUint64 {
		return s.Value.Uint64()
	}
	return 0
}

func readFloat64(s metrics.Sample) float64 {
	if s.Value.Kind() == metrics.KindFloat64 {
		return s.Value.Float64()
	}
	return 0
}

func clampInt64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}
