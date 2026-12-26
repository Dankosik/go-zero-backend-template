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
)

const runtimeScopeName = "example.com/backend/internal/platform/telemetry/runtime"

const (
	metricMemTotal          = "/memory/classes/total:bytes"
	metricMemHeapReleased   = "/memory/classes/heap/released:bytes"
	metricMemHeapStacks     = "/memory/classes/heap/stacks:bytes"
	metricMemLimit          = "/gc/gomemlimit:bytes"
	metricMemGCGoal         = "/gc/heap/goal:bytes"
	metricMemAllocated      = "/gc/heap/allocs:bytes"
	metricMemHeapLive       = "/gc/heap/live:bytes"
	metricGCCycles          = "/gc/cycles/total:gc-cycles"
	metricGCLimiterCycle    = "/gc/limiter/last-enabled:gc-cycle"
	metricConfigGOGC        = "/gc/gogc:percent"
	metricCPUUser           = "/cpu/classes/user:cpu-seconds"
	metricCPUGCTotal        = "/cpu/classes/gc/total:cpu-seconds"
	metricCPUScavengeTotal  = "/cpu/classes/scavenge/total:cpu-seconds"
	metricCPUIdle           = "/cpu/classes/idle:cpu-seconds"
	metricGoroutines        = "/sched/goroutines:goroutines"
	metricGoroutinesRun     = "/sched/goroutines/runnable:goroutines"
	metricProcessorLimit    = "/sched/gomaxprocs:threads"
	metricThreadsTotal      = "/sched/threads/total:threads"
	metricScheduleLatencies = "/sched/latencies:seconds"
)

// scheduleLatencyTargets bounds go.schedule.duration cardinality by merging Go's
// native log-linear histogram buckets into at most 12 exact native boundaries
// spanning ~100us to ~1s plus the implicit +Inf bucket.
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
	idxGoroutinesRun
	idxProcessorLimit
	idxThreadsTotal
	runtimeSampleCount
)

var runtimeSampleNames = [runtimeSampleCount]string{
	idxMemTotal:         metricMemTotal,
	idxMemHeapReleased:  metricMemHeapReleased,
	idxMemHeapStacks:    metricMemHeapStacks,
	idxMemLimit:         metricMemLimit,
	idxMemGCGoal:        metricMemGCGoal,
	idxMemAllocated:     metricMemAllocated,
	idxMemHeapLive:      metricMemHeapLive,
	idxGCCycles:         metricGCCycles,
	idxGCLimiterCycle:   metricGCLimiterCycle,
	idxConfigGOGC:       metricConfigGOGC,
	idxCPUUser:          metricCPUUser,
	idxCPUGCTotal:       metricCPUGCTotal,
	idxCPUScavengeTotal: metricCPUScavengeTotal,
	idxCPUIdle:          metricCPUIdle,
	idxGoroutines:       metricGoroutines,
	idxGoroutinesRun:    metricGoroutinesRun,
	idxProcessorLimit:   metricProcessorLimit,
	idxThreadsTotal:     metricThreadsTotal,
}

// ObserveRuntime registers non-STW Go runtime/metrics observers on provider and
// returns an idempotent unregister callback. For the go.schedule.duration
// histogram, attach [NewRuntimeProducer] to the metric reader.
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
	heapLive, err := meter.Int64ObservableGauge("go_memory_heap_live_bytes",
		metric.WithDescription("Heap memory occupied by live objects marked by the previous GC cycle."),
	)
	if err != nil {
		return nil, err
	}
	gcLimiterCycle, err := meter.Int64ObservableGauge("go_gc_limiter_last_enabled_cycle",
		metric.WithDescription("GC cycle when the Go GC CPU limiter was last enabled (0 if never enabled)."),
	)
	if err != nil {
		return nil, err
	}
	threadsTotal, err := meter.Int64ObservableGauge("go_threads",
		metric.WithDescription("Current count of live OS threads owned by the Go runtime."),
	)
	if err != nil {
		return nil, err
	}
	goroutinesRunnable, err := meter.Int64ObservableGauge("go_goroutines_runnable",
		metric.WithDescription("Count of runnable goroutines waiting for CPU execution."),
	)
	if err != nil {
		return nil, err
	}

	memStackOpt := metric.WithAttributeSet(attribute.NewSet(memoryUsed.AttrMemoryType(goconv.MemoryTypeStack)))
	memOtherOpt := metric.WithAttributeSet(attribute.NewSet(memoryUsed.AttrMemoryType(goconv.MemoryTypeOther)))
	cpuUserOpt := metric.WithAttributeSet(attribute.NewSet(cpuTime.AttrCPUState(goconv.CPUStateUser)))
	cpuGCOpt := metric.WithAttributeSet(attribute.NewSet(cpuTime.AttrCPUState(goconv.CPUStateGC)))
	cpuScavengeOpt := metric.WithAttributeSet(attribute.NewSet(cpuTime.AttrCPUState(goconv.CPUStateScavenge)))
	cpuIdleOpt := metric.WithAttributeSet(attribute.NewSet(cpuTime.AttrCPUState(goconv.CPUStateIdle)))

	samples := make([]metrics.Sample, runtimeSampleCount)
	for i, name := range runtimeSampleNames {
		samples[i].Name = name
	}

	var mu sync.Mutex
	reg, err := meter.RegisterCallback(
		func(_ context.Context, o metric.Observer) error {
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

			if samples[idxMemLimit].Value.Kind() == metrics.KindUint64 {
				if limit := clampInt64(samples[idxMemLimit].Value.Uint64()); limit < math.MaxInt64 {
					o.ObserveInt64(memoryLimit.Inst(), limit)
				}
			}
			o.ObserveInt64(memoryGCGoal.Inst(), clampInt64(readUint64(samples[idxMemGCGoal])))
			o.ObserveInt64(memoryAllocated.Inst(), clampInt64(readUint64(samples[idxMemAllocated])))
			o.ObserveInt64(gcCycles.Inst(), clampInt64(readUint64(samples[idxGCCycles])))

			o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUUser]), cpuUserOpt)
			o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUGCTotal]), cpuGCOpt)
			o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUScavengeTotal]), cpuScavengeOpt)
			o.ObserveFloat64(cpuTime.Inst(), readFloat64(samples[idxCPUIdle]), cpuIdleOpt)

			o.ObserveInt64(goroutineCount.Inst(), clampInt64(readUint64(samples[idxGoroutines])))
			o.ObserveInt64(processorLimit.Inst(), clampInt64(readUint64(samples[idxProcessorLimit])))
			if samples[idxConfigGOGC].Value.Kind() == metrics.KindUint64 {
				o.ObserveInt64(configGOGC.Inst(), gogcPercent(samples[idxConfigGOGC].Value.Uint64()))
			}

			o.ObserveInt64(heapLive, clampInt64(readUint64(samples[idxMemHeapLive])))
			o.ObserveInt64(gcLimiterCycle, clampInt64(readUint64(samples[idxGCLimiterCycle])))
			o.ObserveInt64(threadsTotal, clampInt64(readUint64(samples[idxThreadsTotal])))
			o.ObserveInt64(goroutinesRunnable, clampInt64(readUint64(samples[idxGoroutinesRun])))
			return nil
		},
		memoryUsed.Inst(),
		memoryLimit.Inst(),
		memoryGCGoal.Inst(),
		memoryAllocated.Inst(),
		gcCycles.Inst(),
		cpuTime.Inst(),
		goroutineCount.Inst(),
		processorLimit.Inst(),
		configGOGC.Inst(),
		heapLive,
		gcLimiterCycle,
		threadsTotal,
		goroutinesRunnable,
	)
	if err != nil {
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = reg.Unregister()
		})
	}, nil
}

type runtimeProducer struct {
	mu        sync.Mutex
	startTime time.Time
	samples   []metrics.Sample
}

// NewRuntimeProducer returns a metric producer that exports Go's
// /sched/latencies:seconds runtime histogram as go.schedule.duration with
// bounded merged bucket boundaries.
func NewRuntimeProducer() sdkmetric.Producer {
	return &runtimeProducer{
		startTime: time.Now(),
		samples:   []metrics.Sample{{Name: metricScheduleLatencies}},
	}
}

func (p *runtimeProducer) Produce(context.Context) ([]metricdata.ScopeMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	metrics.Read(p.samples)
	var hist *metrics.Float64Histogram
	if p.samples[0].Value.Kind() == metrics.KindFloat64Histogram {
		hist = p.samples[0].Value.Float64Histogram()
	}
	dp, ok := rebinRuntimeHistogram(hist, scheduleLatencyTargets, p.startTime, time.Now())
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
	var sum float64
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
			sum += lo * float64(c)
		}
	}
	return metricdata.HistogramDataPoint[float64]{
		StartTime:    start,
		Time:         ts,
		Count:        total,
		Sum:          sum,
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

func gogcPercent(v uint64) int64 {
	if v > math.MaxInt64 {
		return -1
	}
	return int64(v)
}
