package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"

	"github.com/fly-hiring/177391/internal/orchestrator"
)

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		usage()
		return nil
	}
	switch args[0] {
	case "init":
		return initCmd(ctx, args[1:])
	case "resume":
		return resumeCmd(ctx, args[1:])
	case "hosts":
		return hostsCmd(ctx, args[1:])
	case "machines":
		return machinesCmd(ctx, args[1:])
	case "help", "-h", "--help":
		usage()
		return nil
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func initCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	dbDir := fs.String("db", "./data", "data directory")
	hostsPath := fs.String("hosts", "", "hosts JSON file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *hostsPath == "" {
		return fmt.Errorf("init requires --hosts")
	}
	return withRuntime(ctx, *dbDir, func(rt *orchestrator.Runtime) error {
		count, err := orchestrator.LoadHostsFile(ctx, rt.Store, *hostsPath)
		if err != nil {
			return err
		}
		fmt.Printf("loaded %d hosts into %s\n", count, *dbDir)
		return nil
	})
}

func resumeCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("resume", flag.ExitOnError)
	dbDir := fs.String("db", "./data", "data directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return withRuntime(ctx, *dbDir, func(rt *orchestrator.Runtime) error {
		if err := rt.Resume(ctx); err != nil {
			return err
		}
		fmt.Println("resumed active workflows")
		return nil
	})
}

func hostsCmd(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("hosts requires a subcommand: list")
	}
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("hosts list", flag.ExitOnError)
		dbDir := fs.String("db", "./data", "data directory")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		return withRuntime(ctx, *dbDir, func(rt *orchestrator.Runtime) error {
			hosts, err := rt.Store.ListHosts(ctx)
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
			fmt.Fprintln(w, "ID\tENABLED\tCPU\tEFFECTIVE_CPU\tUSED_CPU\tMEMORY_MIB\tUSED_MEMORY_MIB\tDISK_GIB\tUSED_DISK_GIB\tCPU_OVERCOMMIT")
			for _, host := range hosts {
				fmt.Fprintf(w, "%s\t%t\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%.3fx\n",
					host.ID,
					host.Enabled,
					orchestrator.CPUCoresString(host.CPUMillis),
					orchestrator.CPUCoresString(host.EffectiveCPUMillis),
					orchestrator.CPUCoresString(host.UsedCPUMillis),
					host.MemoryMiB,
					host.UsedMemoryMiB,
					host.DiskGiB,
					host.UsedDiskGiB,
					float64(host.CPUOvercommitMilli)/1000,
				)
			}
			return w.Flush()
		})
	default:
		return fmt.Errorf("unknown hosts subcommand %q", args[0])
	}
}

func machinesCmd(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("machines requires a subcommand: start, stop, list")
	}
	switch args[0] {
	case "start":
		fs := flag.NewFlagSet("machines start", flag.ExitOnError)
		dbDir := fs.String("db", "./data", "data directory")
		id := fs.String("id", "", "machine id")
		cpu := fs.Float64("cpu", 0, "CPU cores")
		memory := fs.Int64("memory", 0, "memory MiB")
		disk := fs.Int64("disk", 0, "disk GiB")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		cpuMillis, err := orchestrator.CPUMillisFromCores(*cpu)
		if err != nil {
			return err
		}
		req := orchestrator.StartMachineRequest{
			ID: *id,
			Resources: orchestrator.Resources{
				CPUMillis: cpuMillis,
				MemoryMiB: *memory,
				DiskGiB:   *disk,
			},
		}
		return withRuntime(ctx, *dbDir, func(rt *orchestrator.Runtime) error {
			if err := rt.Resume(ctx); err != nil {
				return err
			}
			machine, err := rt.Start(ctx, req)
			if errors.Is(err, orchestrator.ErrNoCapacity) {
				printMachine(machine)
				return nil
			}
			if err != nil {
				return err
			}
			printMachine(machine)
			return nil
		})
	case "stop":
		fs := flag.NewFlagSet("machines stop", flag.ExitOnError)
		dbDir := fs.String("db", "./data", "data directory")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 1 {
			return fmt.Errorf("machines stop requires a machine id")
		}
		return withRuntime(ctx, *dbDir, func(rt *orchestrator.Runtime) error {
			if err := rt.Resume(ctx); err != nil {
				return err
			}
			machine, err := rt.Stop(ctx, fs.Arg(0))
			if err != nil {
				return err
			}
			printMachine(machine)
			return nil
		})
	case "list":
		fs := flag.NewFlagSet("machines list", flag.ExitOnError)
		dbDir := fs.String("db", "./data", "data directory")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		return withRuntime(ctx, *dbDir, func(rt *orchestrator.Runtime) error {
			machines, err := rt.Store.ListMachines(ctx)
			if err != nil {
				return err
			}
			w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
			fmt.Fprintln(w, "ID\tSTATE\tHOST\tCPU\tMEMORY_MIB\tDISK_GIB\tREJECTION")
			for _, machine := range machines {
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%s\n",
					machine.ID,
					machine.State,
					machine.AssignedHostID,
					orchestrator.CPUCoresString(machine.CPUMillis),
					machine.MemoryMiB,
					machine.DiskGiB,
					machine.RejectionReason,
				)
			}
			return w.Flush()
		})
	default:
		return fmt.Errorf("unknown machines subcommand %q", args[0])
	}
}

func withRuntime(ctx context.Context, dbDir string, fn func(*orchestrator.Runtime) error) error {
	lock, err := orchestrator.AcquireProcessLock(dbDir)
	if err != nil {
		return err
	}
	defer lock.Close()

	rt, err := orchestrator.NewRuntime(ctx, dbDir, os.Stdout)
	if err != nil {
		return err
	}
	defer rt.Shutdown()

	return fn(rt)
}

func printMachine(machine orchestrator.Machine) {
	fmt.Printf("machine=%s state=%s host=%s cpu=%s memory_mib=%d disk_gib=%d",
		machine.ID,
		machine.State,
		machine.AssignedHostID,
		orchestrator.CPUCoresString(machine.CPUMillis),
		machine.MemoryMiB,
		machine.DiskGiB,
	)
	if machine.RejectionReason != "" {
		fmt.Printf(" rejection=%q", machine.RejectionReason)
	}
	fmt.Println()
}

func usage() {
	fmt.Println(`usage:
  orchestrator init --db ./data --hosts hosts.json
  orchestrator hosts list --db ./data
  orchestrator machines start --db ./data --id vm1 --cpu 2 --memory 1024 --disk 20
  orchestrator machines stop --db ./data vm1
  orchestrator machines list --db ./data
  orchestrator resume --db ./data`)
}
