package orchestrator

import (
	"fmt"
	"math"
	"strings"
)

type Resources struct {
	CPUMillis int64 `json:"cpu_millis"`
	MemoryMiB int64 `json:"memory_mib"`
	DiskGiB   int64 `json:"disk_gib"`
}

func (r Resources) Validate() error {
	switch {
	case r.CPUMillis <= 0:
		return fmt.Errorf("cpu must be greater than zero")
	case r.MemoryMiB <= 0:
		return fmt.Errorf("memory must be greater than zero")
	case r.DiskGiB <= 0:
		return fmt.Errorf("disk must be greater than zero")
	default:
		return nil
	}
}

func CPUMillisFromCores(cores float64) (int64, error) {
	if cores <= 0 || math.IsNaN(cores) || math.IsInf(cores, 0) {
		return 0, fmt.Errorf("cpu cores must be a finite value greater than zero")
	}
	millis := int64(math.Round(cores * 1000))
	if millis <= 0 {
		return 0, fmt.Errorf("cpu cores must round to at least 1 millicore")
	}
	return millis, nil
}

func CPUCoresString(millis int64) string {
	if millis%1000 == 0 {
		return fmt.Sprintf("%d", millis/1000)
	}
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%.3f", float64(millis)/1000), "0"), ".")
}
