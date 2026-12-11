package roomscale

import (
	"math"
	"sort"
	"time"
)

// Percentile returns the requested percentile using nearest-rank ordering.
// The input is not modified.
func Percentile(durations []time.Duration, percentile float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	ordered := append([]time.Duration(nil), durations...)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i] < ordered[j]
	})
	if percentile <= 0 {
		return ordered[0]
	}
	if percentile >= 1 {
		return ordered[len(ordered)-1]
	}
	index := int(math.Ceil(percentile*float64(len(ordered)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(ordered) {
		index = len(ordered) - 1
	}
	return ordered[index]
}

func MaxDuration(durations []time.Duration) time.Duration {
	return Percentile(durations, 1)
}
