package local

import (
	"context"
	"io"
	"log/slog"
	goruntime "runtime"
	"runtime/metrics"

	"example.com/backend/internal/platform/runtime/correlation"
)

func NewHandler(w io.Writer) slog.Handler {
	return correlation.NewHandler(w)
}

func NewLogger(w io.Writer) *slog.Logger {
	return correlation.NewLogger(w)
}

// LogRuntime records the active Go settings without changing them.
// A gogc of -1 means GOGC=off. gomemlimit_configured indicates a finite soft limit.
func LogRuntime(ctx context.Context, role string) {
	const (
		procs = iota
		gc
		memory
	)
	samples := [...]metrics.Sample{
		procs:  {Name: MetricGOMAXPROCS},
		gc:     {Name: MetricGOGC},
		memory: {Name: MetricGOMEMLIMIT},
	}
	metrics.Read(samples[:])

	gomaxprocs := ProcessorLimit(samples[procs].Value)
	var gogc int64
	if v := samples[gc].Value; v.Kind() == metrics.KindUint64 {
		gogc = GOGCPercent(v.Uint64())
	}
	memLimit, configured := ConfiguredMemoryLimit(samples[memory].Value)

	attrs := make([]slog.Attr, 0, 6)
	if role != "" {
		attrs = append(attrs, slog.String("role", role))
	}
	attrs = append(attrs,
		slog.String("go_version", goruntime.Version()),
		slog.Int64("gomaxprocs", gomaxprocs),
		slog.Int64("gogc", gogc),
		slog.Bool("gomemlimit_configured", configured),
	)
	if configured {
		attrs = append(attrs, slog.Int64("gomemlimit_bytes", memLimit))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "process_runtime", attrs...)
}
