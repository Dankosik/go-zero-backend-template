package telemetry

import (
	"context"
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

type runtimeSampleIndex int

const (
	idxMemTotal runtimeSampleIndex = iota
	idxMemHeapReleased
	idxMemHeapStacks
	idxMemLimit
	idxMemGCGoal
	idxMemAllocated
	idxMemHeapLive
	idxGCCycles
	idxGCLimiterCycle
	idxConfigGOGC
	idxCPUUser
	idxCPUGCTotal
	idxCPUScavengeTotal
	idxCPUIdle
	idxGoroutines
	idxGoroutinesRunnable
	idxProcessorLimit
	idxThreadsTotal
	runtimeSampleCount
)

// ObserveRuntime registers non-STW Go runtime/metrics observers on provider and
// returns an idempotent unregister callback. For the go.schedule.duration
// histogram, attach [NewSchedulerLatencyProducer] to the metric reader.
func ObserveRuntime(provider metric.MeterProvider) (func(), error) {
	if provider == nil {
		return nil, ErrConfig
	}
	meter := provider.Meter(runtimeScopeName, metric.WithSchemaURL(semconv.SchemaURL))

	memoryUsed, err := goconv.NewMemoryUsed(meter)
	if err != nil {
		return nil, err
	}
	memoryLimit, err := goconv.NewMemoryLimit(meter)
	if err != nil {
		return nil, err
	}
	memoryGCGoal, err := goconv.NewMemoryGCGoal(meter)
	if err != nil {
		return nil, err
	}
	memoryAllocated, err := goconv.NewMemoryAllocated(meter)
	if err != nil {
		return nil, err
	}
	gcCycles, err := goconv.NewMemoryGCCyclesObservable(meter)
	if err != nil {
		return nil, err
	}
	cpuTime, err := goconv.NewCPUTimeObservable(meter)
	if err != nil {
		return nil, err
	}
	goroutineCount, err := goconv.NewGoroutineCount(meter)
	if err != nil {
		return nil, err
	}
	processorLimit, err := goconv.NewProcessorLimit(meter)
	if err != nil {
		return nil, err
	}
	configGOGC, err := goconv.NewConfigGogc(meter)
	if err != nil {
		return nil, err
	}

	instruments := []metric.Observable{
		memoryUsed.Inst(), memoryLimit.Inst(), memoryGCGoal.Inst(),
		memoryAllocated.Inst(), gcCycles.Inst(), cpuTime.Inst(),
		goroutineCount.Inst(), processorLimit.Inst(), configGOGC.Inst(),
	}
	gauges := [...]struct {
		sample            runtimeSampleIndex
		name, description string
		gauge             metric.Int64ObservableGauge
	}{
		{
			sample: idxMemHeapLive, name: "go_memory_heap_live_bytes",
			description: "Heap memory occupied by live objects marked by the previous GC cycle.",
		},
		{
			sample: idxGCLimiterCycle, name: "go_gc_limiter_last_enabled_cycle",
			description: "GC cycle when the Go GC CPU limiter was last enabled (0 if never enabled).",
		},
		{
			sample: idxThreadsTotal, name: "go_threads",
			description: "Current count of live OS threads owned by the Go runtime.",
		},
		{
			sample: idxGoroutinesRunnable, name: "go_goroutines_runnable",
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

	samples := [runtimeSampleCount]metrics.Sample{
		idxMemTotal:           {Name: "/memory/classes/total:bytes"},
		idxMemHeapReleased:    {Name: "/memory/classes/heap/released:bytes"},
		idxMemHeapStacks:      {Name: "/memory/classes/heap/stacks:bytes"},
		idxMemLimit:           {Name: local.MetricGOMEMLIMIT},
		idxMemGCGoal:          {Name: "/gc/heap/goal:bytes"},
		idxMemAllocated:       {Name: "/gc/heap/allocs:bytes"},
		idxMemHeapLive:        {Name: "/gc/heap/live:bytes"},
		idxGCCycles:           {Name: "/gc/cycles/total:gc-cycles"},
		idxGCLimiterCycle:     {Name: "/gc/limiter/last-enabled:gc-cycle"},
		idxConfigGOGC:         {Name: local.MetricGOGC},
		idxCPUUser:            {Name: "/cpu/classes/user:cpu-seconds"},
		idxCPUGCTotal:         {Name: "/cpu/classes/gc/total:cpu-seconds"},
		idxCPUScavengeTotal:   {Name: "/cpu/classes/scavenge/total:cpu-seconds"},
		idxCPUIdle:            {Name: "/cpu/classes/idle:cpu-seconds"},
		idxGoroutines:         {Name: "/sched/goroutines:goroutines"},
		idxGoroutinesRunnable: {Name: "/sched/goroutines/runnable:goroutines"},
		idxProcessorLimit:     {Name: local.MetricGOMAXPROCS},
		idxThreadsTotal:       {Name: "/sched/threads/total:threads"},
	}

	var mu sync.Mutex
	reg, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		mu.Lock()
		defer mu.Unlock()
		metrics.Read(samples[:])

		// Go charges total minus released heap against GOMEMLIMIT.
		// Split that amount into stacks and all other managed memory.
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
		if v := samples[idxConfigGOGC].Value; v.Kind() == metrics.KindUint64 {
			o.ObserveInt64(configGOGC.Inst(), local.GOGCPercent(v.Uint64()))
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

// Targets in ascending seconds cap the histogram at 12 finite native edges
// plus the implicit +Inf bucket.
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

// NewSchedulerLatencyProducer exports go.schedule.duration with bounded buckets.
// StartTime marks producer creation. Go's cumulative counts can include earlier events.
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
	// Snap ascending targets up to distinct finite native edges so each
	// native bucket contributes its entire count to one output bucket.
	bounds := snapUpperBounds(h.Buckets[1:], targets)
	if len(bounds) == 0 {
		return metricdata.HistogramDataPoint[float64]{}, false
	}
	counts := make([]uint64, len(bounds)+1)
	var total uint64
	// Go supplies only counts and edges. Estimate the sum using finite,
	// positive lower bounds of the original latency buckets.
	var estimatedSum float64
	dst := 0
	for i, c := range h.Counts {
		upper := h.Buckets[i+1]
		for dst < len(bounds) && upper > bounds[dst] {
			dst++
		}
		counts[dst] += c
		total += c
		lo := h.Buckets[i]
		if c > 0 && lo > 0 && !math.IsInf(lo, 0) {
			estimatedSum += lo * float64(c)
		}
	}
	return metricdata.HistogramDataPoint[float64]{
		StartTime:    start,
		Time:         ts,
		Count:        total,
		Sum:          estimatedSum,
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
