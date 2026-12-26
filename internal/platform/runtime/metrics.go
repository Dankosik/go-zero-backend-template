package local

import (
	"math"
	"runtime/metrics"
)

// Runtime setting keys shared by startup logging and periodic observations.
const (
	MetricGOMAXPROCS = "/sched/gomaxprocs:threads"
	MetricGOGC       = "/gc/gogc:percent"
	MetricGOMEMLIMIT = "/gc/gomemlimit:bytes"
)

// ProcessorLimit returns the active GOMAXPROCS, or zero when unavailable.
func ProcessorLimit(v metrics.Value) int64 {
	if v.Kind() != metrics.KindUint64 {
		return 0
	}
	return int64(min(v.Uint64(), math.MaxInt64))
}

// GOGCPercent restores GOGC=off (-1) from the runtime's unsigned encoding.
func GOGCPercent(v uint64) int64 {
	if v > math.MaxInt64 {
		return -1
	}
	return int64(v)
}

// ConfiguredMemoryLimit reports the effective finite soft limit in bytes.
// The runtime uses MaxInt64 for unlimited memory. Zero is a finite limit.
func ConfiguredMemoryLimit(v metrics.Value) (int64, bool) {
	if v.Kind() != metrics.KindUint64 {
		return 0, false
	}
	limit := v.Uint64()
	if limit >= math.MaxInt64 {
		return 0, false
	}
	return int64(limit), true
}
