package local

import (
	"context"
	"io"
	"log/slog"
	goruntime "runtime"
	"runtime/metrics"

	"example.com/backend/internal/platform/runtime/correlation"
)

func NewLogger(w io.Writer) *slog.Logger {
	return correlation.NewLogger(w)
}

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
	gogc, _ := GOGCPercent(samples[gc].Value)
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
