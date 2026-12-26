package local

import (
	"context"
	"io"
	"log/slog"
	"math"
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

// LogRuntime emits one structured INFO record describing the active Go runtime
// envelope (version, GOMAXPROCS, GOGC, and whether GOMEMLIMIT is configured)
// read via runtime/metrics without mutating runtime settings.
func LogRuntime(ctx context.Context, role string) {
	samples := []metrics.Sample{
		{Name: "/sched/gomaxprocs:threads"},
		{Name: "/gc/gogc:percent"},
		{Name: "/gc/gomemlimit:bytes"},
	}
	metrics.Read(samples)

	var gomaxprocs int64
	if samples[0].Value.Kind() == metrics.KindUint64 {
		v := samples[0].Value.Uint64()
		if v > math.MaxInt64 {
			gomaxprocs = math.MaxInt64
		} else {
			gomaxprocs = int64(v)
		}
	}
	var gogc int64
	if samples[1].Value.Kind() == metrics.KindUint64 {
		v := samples[1].Value.Uint64()
		if v > math.MaxInt64 {
			gogc = -1
		} else {
			gogc = int64(v)
		}
	}
	memLimit := int64(math.MaxInt64)
	if samples[2].Value.Kind() == metrics.KindUint64 {
		v := samples[2].Value.Uint64()
		if v < math.MaxInt64 {
			memLimit = int64(v)
		}
	}
	configured := memLimit < math.MaxInt64

	attrs := make([]any, 0, 6)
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
	slog.InfoContext(ctx, "process_runtime", attrs...)
}
