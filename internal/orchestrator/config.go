package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
)

type HostConfig struct {
	Hosts []HostConfigEntry `json:"hosts"`
}

type HostConfigEntry struct {
	ID            string  `json:"id"`
	CPUCores      float64 `json:"cpu_cores"`
	MemoryMiB     int64   `json:"memory_mib"`
	DiskGiB       int64   `json:"disk_gib"`
	CPUOvercommit float64 `json:"cpu_overcommit"`
	Enabled       *bool   `json:"enabled"`
}

func (e HostConfigEntry) Host() (Host, error) {
	cpuMillis, err := CPUMillisFromCores(e.CPUCores)
	if err != nil {
		return Host{}, err
	}
	overcommit := int64(1000)
	if e.CPUOvercommit != 0 {
		if e.CPUOvercommit < 0 || math.IsNaN(e.CPUOvercommit) || math.IsInf(e.CPUOvercommit, 0) {
			return Host{}, fmt.Errorf("host %s: cpu overcommit must be a finite value greater than zero", e.ID)
		}
		overcommit = int64(math.Round(e.CPUOvercommit * 1000))
	}
	enabled := true
	if e.Enabled != nil {
		enabled = *e.Enabled
	}
	host := Host{
		ID: e.ID,
		Resources: Resources{
			CPUMillis: cpuMillis,
			MemoryMiB: e.MemoryMiB,
			DiskGiB:   e.DiskGiB,
		},
		CPUOvercommitMilli: overcommit,
		Enabled:            enabled,
	}
	return host, host.Validate()
}

func LoadHostsFile(ctx context.Context, store *Store, path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	var cfg HostConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return 0, err
	}
	hosts := make([]Host, 0, len(cfg.Hosts))
	seen := make(map[string]struct{}, len(cfg.Hosts))
	for _, entry := range cfg.Hosts {
		if _, ok := seen[entry.ID]; ok {
			return 0, fmt.Errorf("host config: duplicate host id %q", entry.ID)
		}
		seen[entry.ID] = struct{}{}
		host, err := entry.Host()
		if err != nil {
			return 0, fmt.Errorf("host config: %w", err)
		}
		hosts = append(hosts, host)
	}
	return len(hosts), store.ReplaceHosts(ctx, hosts)
}
