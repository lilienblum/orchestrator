package orchestrator

import "fmt"

type Host struct {
	ID                 string `json:"id"`
	Resources          `json:",inline"`
	CPUOvercommitMilli int64 `json:"cpu_overcommit_milli"`
	Enabled            bool  `json:"enabled"`
}

type HostStatus struct {
	Host
	UsedCPUMillis      int64 `json:"used_cpu_millis,omitempty"`
	UsedMemoryMiB      int64 `json:"used_memory_mib,omitempty"`
	UsedDiskGiB        int64 `json:"used_disk_gib,omitempty"`
	EffectiveCPUMillis int64 `json:"effective_cpu_millis,omitempty"`
	AvailableCPUMillis int64 `json:"available_cpu_millis,omitempty"`
	AvailableMemoryMiB int64 `json:"available_memory_mib,omitempty"`
	AvailableDiskGiB   int64 `json:"available_disk_gib,omitempty"`
}

func (h Host) Validate() error {
	if h.ID == "" {
		return fmt.Errorf("host id is required")
	}
	if err := h.Resources.Validate(); err != nil {
		return fmt.Errorf("host %s: %w", h.ID, err)
	}
	if h.CPUOvercommitMilli <= 0 {
		return fmt.Errorf("host %s: cpu overcommit must be greater than zero", h.ID)
	}
	return nil
}

func (h Host) EffectiveCPU() int64 {
	return h.CPUMillis * h.CPUOvercommitMilli / 1000
}
