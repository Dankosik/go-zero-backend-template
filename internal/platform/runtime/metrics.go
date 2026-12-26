package local

import (
	"math"
	"runtime/metrics"
)

const (
	MetricGOMAXPROCS = "/sched/gomaxprocs:threads"
	MetricGOGC       = "/gc/gogc:percent"
	MetricGOMEMLIMIT = "/gc/gomemlimit:bytes"
)

func ProcessorLimit(v metrics.Value) int64 {
	if v.Kind() != metrics.KindUint64 {
		return 0
	}
	return int64(min(v.Uint64(), math.MaxInt64))
}

func GOGCPercent(v metrics.Value) (int64, bool) {
	if v.Kind() != metrics.KindUint64 {
		return 0, false
	}
	percent := v.Uint64()
	if percent > math.MaxInt64 {
		return -1, true
	}
	return int64(percent), true
}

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
