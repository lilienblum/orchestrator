# Machines Work Sample

This is a prototype VM orchestrator written in Go. It uses `github.com/superfly/fsm` for machine lifecycle workflows and SQLite for the orchestrator's durable domain state.

The implementation intentionally does not start real VMs. VM start/stop actions go through a simulated driver; the runtime persists lifecycle state and the driver prints the action being simulated.

## Design

The prototype assumes one active orchestrator process owns a data directory at a time. CLI commands enforce this with an advisory `orchestrator.lock` file. The lock file records diagnostic owner metadata such as PID, hostname, and start time, but the OS `flock` remains the source of truth for ownership. The lock is separate from SQLite's database files because it claims ownership of both the SQLite state and the FSM history directory. This prevents accidental double-starts, but it is not active/active distributed coordination.

Persistent state is split by responsibility:

- `orchestrator.sqlite` stores hosts, machines, assignments, and rejection reasons.
- `fsm/` stores FSMv2's internal BoltDB workflow/event history.

Machine records are the source of truth for placement. Host utilization is reconstructed from non-terminal machine assignments, so a restart can recover the orchestrator's view from SQLite. On resume, the runtime first asks FSMv2 to continue persisted workflow runs, then reconciles any incomplete SQLite-visible lifecycle states by starting a new idempotent FSM run from the persisted machine record. The store and driver do not advance VM lifecycle states outside the FSM path.

The runtime exposes submit-and-wait APIs to demonstrate FSMv2's asynchronous workflow model. Submitting a start or stop enqueues an FSM run and returns immediately; callers that need the final state can wait for that run. The CLI waits so one-shot demo commands finish deterministically before the process exits.

Loading a hosts file reconciles the configured fleet. Hosts present in the file are inserted or updated, and previously known hosts omitted from the file are disabled so they are not considered for new placements. Existing machine assignments remain persisted for reconstruction and auditability.

## Lifecycle

Start machine FSM:

```text
validating -> scheduling -> provisioning -> running -> finished
```

Stop machine FSM:

```text
loading -> stopping -> terminated -> finished
```

The `scheduling` transition is the real placement decision. It persists a durable machine state of `scheduled` with the chosen host before provisioning starts. If no host fits, it persists the `rejected` machine state and reason, then returns `fsm.Abort(...)` so the workflow terminates instead of retrying forever.

VM driver calls are synchronous at the driver boundary; the FSM workflow is the asynchronous/retryable unit. The FSM records that a machine is provisioning or stopping, asks the driver to start/stop it, then advances the machine state. The stop workflow has one extra persisted SQLite state, `releasing`, between the driver stop and `terminated`; capacity is released once the machine reaches `releasing`.

Recovery assumes VM driver operations are idempotent by machine ID. A crash after `provisioning` is persisted but before `running`, or after `stopping` is persisted but before `releasing`, may cause resume/reconcile to call `Start` or `Stop` again. The simulated driver is intentionally harmless; a real driver would need to treat repeated start/stop requests as convergence checks.

## Placement Policy

Units:

- CPU: millicores internally; CLI accepts cores.
- Memory: MiB.
- Disk: GiB.

CPU may be overcommitted per host. Memory and disk are hard limits.

```text
effective_cpu = total_cpu * cpu_overcommit

A host fits if:
  used_cpu + requested_cpu <= effective_cpu
  used_memory_mib + requested_memory_mib <= total_memory_mib
  used_disk_gib + requested_disk_gib <= total_disk_gib
```

When multiple hosts fit, the scheduler uses deterministic best-fit:

1. For each candidate, calculate remaining resource ratios after placement:
   `remaining_cpu / effective_cpu`, `remaining_memory_mib / total_memory_mib`, and `remaining_disk_gib / total_disk_gib`.
2. Score the candidate as the largest of those ratios: `score = max(cpu_ratio, memory_ratio, disk_ratio)`.
3. Choose the host with the smallest score.
4. Break ties by host ID.

This packs machines onto the host where the request leaves the least dominant headroom, while still respecting every hard capacity check above.

## Host Config

Hosts are loaded from JSON with `init --hosts`. The example file shows all supported fields:

```json
{
  "id": "host-a",
  "cpu_cores": 4,
  "memory_mib": 4096,
  "disk_gib": 100,
  "cpu_overcommit": 1.0,
  "enabled": true
}
```

`cpu_overcommit` defaults to `1.0` when omitted. `enabled` defaults to `true`. Duplicate host IDs in one config file are rejected. When a later hosts file omits a previously known host, that host is disabled for new placements instead of being deleted.

When a start request cannot be placed, the CLI prints the persisted `rejected` machine and its rejection reason. This is treated as a scheduling decision, not as a process error.

## Running

Create a fleet:

```sh
go run ./cmd/orchestrator init --db ./data --hosts hosts.example.json
```

Start machines:

```sh
go run ./cmd/orchestrator machines start --db ./data --id vm1 --cpu 2 --memory 1024 --disk 20
go run ./cmd/orchestrator machines start --db ./data --id vm2 --cpu 6 --memory 4096 --disk 50
```

List state:

```sh
go run ./cmd/orchestrator hosts list --db ./data
go run ./cmd/orchestrator machines list --db ./data
```

Stop a machine:

```sh
go run ./cmd/orchestrator machines stop --db ./data vm1
```

Resume active FSM workflows after restart:

```sh
go run ./cmd/orchestrator resume --db ./data
```

## Testing

```sh
go test ./...
```

The test suite covers:

- no hosts and no-fit rejection
- multiple machines sharing one host within capacity
- exact-fit placement
- single-candidate placement
- multi-candidate deterministic best-fit placement
- CPU overcommit with memory/disk hard limits
- invalid non-finite CPU input
- host config reconciliation
- restart reconstruction from SQLite
- resume reconciliation for incomplete start/stop states
- stop/release behavior
