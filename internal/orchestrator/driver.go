package orchestrator

import (
	"context"
	"fmt"
	"io"
	"time"
)

type VMDriver interface {
	Start(context.Context, Machine) error
	Stop(context.Context, Machine) error
}

type SimulatedVMDriver struct {
	Output io.Writer
	Delay  time.Duration
}

func (d *SimulatedVMDriver) Start(ctx context.Context, machine Machine) error {
	return d.run(ctx, func() {
		if d.Output != nil {
			fmt.Fprintf(d.Output, "simulated start: machine=%s host=%s cpu=%s memory_mib=%d disk_gib=%d\n",
				machine.ID, machine.AssignedHostID, CPUCoresString(machine.CPUMillis), machine.MemoryMiB, machine.DiskGiB)
		}
	})
}

func (d *SimulatedVMDriver) Stop(ctx context.Context, machine Machine) error {
	return d.run(ctx, func() {
		if d.Output != nil {
			fmt.Fprintf(d.Output, "simulated stop: machine=%s host=%s\n", machine.ID, machine.AssignedHostID)
		}
	})
}

func (d *SimulatedVMDriver) run(ctx context.Context, fn func()) error {
	if d.Delay > 0 {
		timer := time.NewTimer(d.Delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	fn()
	return nil
}
