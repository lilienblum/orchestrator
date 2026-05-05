package orchestrator

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestPlacementScenarios(t *testing.T) {
	tests := []struct {
		name      string
		hosts     []Host
		req       StartMachineRequest
		wantState MachineState
		wantHost  string
		wantErr   error
	}{
		{
			name:      "no hosts",
			req:       startReq("vm-no-hosts", 1, 512, 10),
			wantState: StateRejected,
			wantErr:   ErrNoCapacity,
		},
		{
			name:      "no fit",
			hosts:     []Host{host("host-a", 1, 512, 10, 1)},
			req:       startReq("vm-no-fit", 2, 1024, 20),
			wantState: StateRejected,
			wantErr:   ErrNoCapacity,
		},
		{
			name:      "exact fit",
			hosts:     []Host{host("host-a", 2, 1024, 20, 1)},
			req:       startReq("vm-exact", 2, 1024, 20),
			wantState: StateRunning,
			wantHost:  "host-a",
		},
		{
			name: "single candidate",
			hosts: []Host{
				host("host-a", 1, 512, 10, 1),
				host("host-b", 4, 4096, 100, 1),
			},
			req:       startReq("vm-single", 2, 1024, 20),
			wantState: StateRunning,
			wantHost:  "host-b",
		},
		{
			name: "multi candidate best fit",
			hosts: []Host{
				host("host-a", 4, 4096, 100, 1),
				host("host-b", 8, 8192, 100, 1),
			},
			req:       startReq("vm-multi", 2, 1024, 20),
			wantState: StateRunning,
			wantHost:  "host-a",
		},
		{
			name: "multi candidate tie breaks by host id",
			hosts: []Host{
				host("host-b", 4, 4096, 100, 1),
				host("host-a", 4, 4096, 100, 1),
			},
			req:       startReq("vm-tie", 2, 1024, 20),
			wantState: StateRunning,
			wantHost:  "host-a",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			rt := newTestRuntime(t)
			defer rt.Shutdown()
			if err := rt.Store.UpsertHosts(ctx, tt.hosts); err != nil {
				t.Fatal(err)
			}
			machine, err := rt.Start(ctx, tt.req)
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("expected error %v, got %v", tt.wantErr, err)
			}
			if tt.wantErr == nil && err != nil {
				t.Fatalf("unexpected start error: %v", err)
			}
			if machine.State != tt.wantState {
				t.Fatalf("state = %s, want %s", machine.State, tt.wantState)
			}
			if machine.AssignedHostID != tt.wantHost {
				t.Fatalf("host = %q, want %q", machine.AssignedHostID, tt.wantHost)
			}
		})
	}
}

func TestCPUOvercommitOnly(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 1, 1000, 100, 2)}); err != nil {
		t.Fatal(err)
	}

	machine, err := rt.Start(ctx, startReq("vm-cpu-overcommit", 1.5, 500, 10))
	if err != nil {
		t.Fatalf("expected CPU-overcommitted machine to fit: %v", err)
	}
	if machine.AssignedHostID != "host-a" {
		t.Fatalf("host = %q, want host-a", machine.AssignedHostID)
	}

	machine, err = rt.Start(ctx, startReq("vm-memory-hard-limit", 0.1, 600, 10))
	if !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("expected memory hard-limit rejection, got %v", err)
	}
	if machine.State != StateRejected {
		t.Fatalf("state = %s, want rejected", machine.State)
	}
}

func TestMultipleMachinesShareHostWithinCapacity(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
		t.Fatal(err)
	}

	for _, req := range []StartMachineRequest{
		startReq("vm-a", 1, 512, 10),
		startReq("vm-b", 2, 1024, 20),
	} {
		machine, err := rt.Start(ctx, req)
		if err != nil {
			t.Fatalf("start %s: %v", req.ID, err)
		}
		if machine.AssignedHostID != "host-a" {
			t.Fatalf("%s host = %q, want host-a", req.ID, machine.AssignedHostID)
		}
	}

	hosts, err := rt.Store.ListHosts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 1 {
		t.Fatalf("hosts = %d, want 1", len(hosts))
	}
	if hosts[0].UsedCPUMillis != 3000 || hosts[0].UsedMemoryMiB != 1536 || hosts[0].UsedDiskGiB != 30 {
		t.Fatalf("usage = cpu:%d memory:%d disk:%d, want cpu:3000 memory:1536 disk:30",
			hosts[0].UsedCPUMillis, hosts[0].UsedMemoryMiB, hosts[0].UsedDiskGiB)
	}
}

func TestRejectsNonFiniteCPUValues(t *testing.T) {
	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := CPUMillisFromCores(value); err == nil {
			t.Fatalf("CPUMillisFromCores(%v) error = nil, want error", value)
		}
	}
	if _, err := CPUMillisFromCores(0.0001); err == nil {
		t.Fatal("CPUMillisFromCores with sub-millicore input error = nil, want error")
	}

	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), -1} {
		entry := HostConfigEntry{
			ID:            "host-bad-overcommit",
			CPUCores:      1,
			MemoryMiB:     1024,
			DiskGiB:       20,
			CPUOvercommit: value,
		}
		if _, err := entry.Host(); err == nil {
			t.Fatalf("HostConfigEntry.Host with cpu_overcommit=%v error = nil, want error", value)
		}
	}
}

func TestLoadHostsFileRejectsDuplicateHosts(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	path := filepath.Join(t.TempDir(), "hosts.json")
	body := []byte(`{"hosts":[{"id":"host-a","cpu_cores":1,"memory_mib":512,"disk_gib":10},{"id":"host-a","cpu_cores":2,"memory_mib":1024,"disk_gib":20}]}`)
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadHostsFile(ctx, rt.Store, path); err == nil {
		t.Fatal("LoadHostsFile with duplicate host ids error = nil, want error")
	}
}

func TestPersistenceReconstructsUtilizationAndStopReleases(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	rt, err := NewRuntime(ctx, dir, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
		t.Fatal(err)
	}
	machine, err := rt.Start(ctx, startReq("vm-persisted", 2, 1024, 20))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if machine.State != StateRunning {
		t.Fatalf("state = %s, want running", machine.State)
	}
	rt.Shutdown()

	rt, err = NewRuntime(ctx, dir, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Shutdown()
	if err := rt.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	hosts, err := rt.Store.ListHosts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 1 {
		t.Fatalf("hosts = %d, want 1", len(hosts))
	}
	if hosts[0].UsedCPUMillis != 2000 || hosts[0].UsedMemoryMiB != 1024 || hosts[0].UsedDiskGiB != 20 {
		t.Fatalf("usage = cpu:%d memory:%d disk:%d, want cpu:2000 memory:1024 disk:20",
			hosts[0].UsedCPUMillis, hosts[0].UsedMemoryMiB, hosts[0].UsedDiskGiB)
	}

	machine, err = rt.Stop(ctx, "vm-persisted")
	if err != nil {
		t.Fatalf("stop: %v", err)
	}
	if machine.State != StateTerminated {
		t.Fatalf("state = %s, want terminated", machine.State)
	}
	hosts, err = rt.Store.ListHosts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if hosts[0].UsedCPUMillis != 0 || hosts[0].UsedMemoryMiB != 0 || hosts[0].UsedDiskGiB != 0 {
		t.Fatalf("usage after stop = cpu:%d memory:%d disk:%d, want zero",
			hosts[0].UsedCPUMillis, hosts[0].UsedMemoryMiB, hosts[0].UsedDiskGiB)
	}
}

func TestReconcileRecoversIncompleteStartStates(t *testing.T) {
	ctx := context.Background()

	tests := []MachineState{
		StateValidating,
		StateScheduling,
		StateScheduled,
		StateProvisioning,
	}
	for _, state := range tests {
		t.Run(string(state), func(t *testing.T) {
			rt := newTestRuntime(t)
			defer rt.Shutdown()
			if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
				t.Fatal(err)
			}
			req := startReq("vm-"+string(state), 2, 1024, 20)
			if err := rt.Store.CreateStart(ctx, req); err != nil {
				t.Fatalf("create start: %v", err)
			}
			switch state {
			case StateScheduling:
				setMachineState(t, rt.Store, req.ID, StateScheduling)
			case StateScheduled:
				if _, _, err := rt.Store.Schedule(ctx, req.ID); err != nil {
					t.Fatalf("schedule: %v", err)
				}
			case StateProvisioning:
				if _, _, err := rt.Store.Schedule(ctx, req.ID); err != nil {
					t.Fatalf("schedule: %v", err)
				}
				if err := rt.Store.MarkProvisioning(ctx, req.ID); err != nil {
					t.Fatalf("mark provisioning: %v", err)
				}
			}
			driver := &countingDriver{}
			rt.driver = driver

			if err := rt.Reconcile(ctx); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			machine, err := rt.Store.GetMachine(ctx, req.ID)
			if err != nil {
				t.Fatal(err)
			}
			if machine.State != StateRunning {
				t.Fatalf("state = %s, want running", machine.State)
			}
			if machine.AssignedHostID != "host-a" {
				t.Fatalf("host = %q, want host-a", machine.AssignedHostID)
			}
			if calls := driver.startCalls.Load(); calls != 1 {
				t.Fatalf("driver start calls = %d, want 1", calls)
			}
		})
	}
}

func TestReconcilePersistsNoFitStartAsRejected(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	req := startReq("vm-no-host-reconcile", 1, 512, 10)
	if err := rt.Store.CreateStart(ctx, req); err != nil {
		t.Fatalf("create start: %v", err)
	}
	if err := rt.Reconcile(ctx); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	machine, err := rt.Store.GetMachine(ctx, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if machine.State != StateRejected {
		t.Fatalf("state = %s, want rejected", machine.State)
	}
	if machine.RejectionReason == "" {
		t.Fatal("expected rejection reason")
	}
}

func TestReconcileRecoversIncompleteStopStates(t *testing.T) {
	ctx := context.Background()

	tests := []struct {
		state        MachineState
		wantStopCall int32
	}{
		{state: StateStopping, wantStopCall: 1},
		{state: StateReleasing, wantStopCall: 0},
	}
	for _, tt := range tests {
		t.Run(string(tt.state), func(t *testing.T) {
			rt := newTestRuntime(t)
			defer rt.Shutdown()
			if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
				t.Fatal(err)
			}
			machine, err := rt.Start(ctx, startReq("vm-stop-"+string(tt.state), 2, 1024, 20))
			if err != nil {
				t.Fatalf("start: %v", err)
			}
			if err := rt.Store.PrepareStop(ctx, machine.ID); err != nil {
				t.Fatalf("prepare stop: %v", err)
			}
			if tt.state == StateReleasing {
				if err := rt.Store.MarkReleasing(ctx, machine.ID); err != nil {
					t.Fatalf("mark releasing: %v", err)
				}
			}
			driver := &countingDriver{}
			rt.driver = driver

			if err := rt.Reconcile(ctx); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			machine, err = rt.Store.GetMachine(ctx, machine.ID)
			if err != nil {
				t.Fatal(err)
			}
			if machine.State != StateTerminated {
				t.Fatalf("state = %s, want terminated", machine.State)
			}
			if calls := driver.stopCalls.Load(); calls != tt.wantStopCall {
				t.Fatalf("driver stop calls = %d, want %d", calls, tt.wantStopCall)
			}
		})
	}
}

func TestStaleStartTransitionCannotOverwriteStoppingMachine(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
		t.Fatal(err)
	}
	machine, err := rt.Start(ctx, startReq("vm-race", 2, 1024, 20))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if machine.State != StateRunning {
		t.Fatalf("state = %s, want running", machine.State)
	}

	if err := rt.Store.PrepareStop(ctx, "vm-race"); err != nil {
		t.Fatalf("prepare stop: %v", err)
	}
	err = rt.Store.MarkRunning(ctx, "vm-race")
	if !errors.Is(err, ErrInvalidState) {
		t.Fatalf("MarkRunning error = %v, want ErrInvalidState", err)
	}
	machine, err = rt.Store.GetMachine(ctx, "vm-race")
	if err != nil {
		t.Fatal(err)
	}
	if machine.State != StateStopping {
		t.Fatalf("state = %s, want stopping", machine.State)
	}
}

func TestHostUpdateCannotInvalidateExistingAssignments(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Start(ctx, startReq("vm-assigned", 2, 1024, 20)); err != nil {
		t.Fatalf("start: %v", err)
	}

	err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 1, 4096, 100, 1)})
	if !errors.Is(err, ErrHostCapacity) {
		t.Fatalf("UpsertHosts error = %v, want ErrHostCapacity", err)
	}
	hosts, err := rt.Store.ListHosts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 1 {
		t.Fatalf("hosts = %d, want 1", len(hosts))
	}
	if hosts[0].EffectiveCPUMillis != 4000 {
		t.Fatalf("effective CPU = %d, want 4000", hosts[0].EffectiveCPUMillis)
	}
}

func TestLoadHostsFileDisablesOmittedHosts(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	if err := rt.Store.UpsertHosts(ctx, []Host{
		host("host-a", 8, 8192, 200, 1),
		host("host-b", 1, 512, 10, 1),
	}); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "hosts.json")
	body := []byte(`{"hosts":[{"id":"host-b","cpu_cores":1,"memory_mib":512,"disk_gib":10,"cpu_overcommit":1.0}]}`)
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if count, err := LoadHostsFile(ctx, rt.Store, path); err != nil {
		t.Fatal(err)
	} else if count != 1 {
		t.Fatalf("loaded host count = %d, want 1", count)
	}

	hosts, err := rt.Store.ListHosts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	enabledByID := map[string]bool{}
	for _, host := range hosts {
		enabledByID[host.ID] = host.Enabled
	}
	if enabledByID["host-a"] {
		t.Fatal("host-a remained enabled after it was omitted from config")
	}
	if !enabledByID["host-b"] {
		t.Fatal("host-b should remain enabled")
	}

	machine, err := rt.Start(ctx, startReq("vm-too-large-for-current-config", 2, 1024, 20))
	if !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("start error = %v, want ErrNoCapacity", err)
	}
	if machine.State != StateRejected {
		t.Fatalf("state = %s, want rejected", machine.State)
	}
}

func TestSubmitStartDoesNotBlockOnDriver(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
		t.Fatal(err)
	}
	driver := newBlockingDriver()
	rt.driver = driver

	req := startReq("vm-submit", 2, 1024, 20)
	version, err := rt.SubmitStart(ctx, req)
	if err != nil {
		t.Fatalf("submit start: %v", err)
	}

	select {
	case <-driver.startCalled:
	case <-time.After(time.Second):
		t.Fatal("driver start was not called")
	}

	waitDone := make(chan error, 1)
	go func() {
		_, err := rt.WaitMachine(ctx, version, req.ID)
		waitDone <- err
	}()

	select {
	case err := <-waitDone:
		t.Fatalf("workflow completed before driver finished: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(driver.startRelease)

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("wait start: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("workflow did not finish after driver completion")
	}

	machine, err := rt.Store.GetMachine(ctx, req.ID)
	if err != nil {
		t.Fatal(err)
	}
	if machine.State != StateRunning {
		t.Fatalf("state = %s, want running", machine.State)
	}
}

func TestProvisionRetryCallsDriverAgain(t *testing.T) {
	ctx := context.Background()
	rt := newTestRuntime(t)
	defer rt.Shutdown()

	if err := rt.Store.UpsertHosts(ctx, []Host{host("host-a", 4, 4096, 100, 1)}); err != nil {
		t.Fatal(err)
	}
	driver := &failOnceStartDriver{}
	rt.driver = driver

	machine, err := rt.Start(ctx, startReq("vm-retry-start", 2, 1024, 20))
	if err != nil {
		t.Fatalf("start after retry: %v", err)
	}
	if machine.State != StateRunning {
		t.Fatalf("state = %s, want running", machine.State)
	}
	if calls := driver.calls.Load(); calls != 2 {
		t.Fatalf("driver start calls = %d, want 2", calls)
	}
}

func TestResumeAttemptsStartAndStopBeforeReturningErrors(t *testing.T) {
	startErr := errors.New("start resume failed")
	stopErr := errors.New("stop resume failed")
	stopCalled := false
	rt := &Runtime{
		resumeStart: func(context.Context) error {
			return startErr
		},
		resumeStop: func(context.Context) error {
			stopCalled = true
			return stopErr
		},
	}

	err := rt.Resume(context.Background())
	if !stopCalled {
		t.Fatal("resumeStop was not called")
	}
	if !errors.Is(err, startErr) {
		t.Fatalf("Resume error = %v, want start error", err)
	}
	if !errors.Is(err, stopErr) {
		t.Fatalf("Resume error = %v, want stop error", err)
	}
}

func newTestRuntime(t *testing.T) *Runtime {
	t.Helper()
	rt, err := NewRuntime(context.Background(), t.TempDir(), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

func host(id string, cpuCores float64, memoryMiB, diskGiB int64, overcommit float64) Host {
	cpuMillis, err := CPUMillisFromCores(cpuCores)
	if err != nil {
		panic(err)
	}
	return Host{
		ID: id,
		Resources: Resources{
			CPUMillis: cpuMillis,
			MemoryMiB: memoryMiB,
			DiskGiB:   diskGiB,
		},
		CPUOvercommitMilli: int64(overcommit * 1000),
		Enabled:            true,
	}
}

func startReq(id string, cpuCores float64, memoryMiB, diskGiB int64) StartMachineRequest {
	cpuMillis, err := CPUMillisFromCores(cpuCores)
	if err != nil {
		panic(err)
	}
	return StartMachineRequest{
		ID: id,
		Resources: Resources{
			CPUMillis: cpuMillis,
			MemoryMiB: memoryMiB,
			DiskGiB:   diskGiB,
		},
	}
}

func setMachineState(t *testing.T, store *Store, machineID string, state MachineState) {
	t.Helper()
	_, err := store.db.Exec(`UPDATE machines SET state = ?, updated_at = ? WHERE id = ?`, state, nowString(), machineID)
	if err != nil {
		t.Fatal(err)
	}
}

type countingDriver struct {
	startCalls atomic.Int32
	stopCalls  atomic.Int32
}

func (d *countingDriver) Start(ctx context.Context, machine Machine) error {
	d.startCalls.Add(1)
	return nil
}

func (d *countingDriver) Stop(ctx context.Context, machine Machine) error {
	d.stopCalls.Add(1)
	return nil
}

type blockingDriver struct {
	startCalled  chan Machine
	startRelease chan struct{}
}

func newBlockingDriver() *blockingDriver {
	return &blockingDriver{
		startCalled:  make(chan Machine, 1),
		startRelease: make(chan struct{}),
	}
}

func (d *blockingDriver) Start(ctx context.Context, machine Machine) error {
	d.startCalled <- machine
	select {
	case <-d.startRelease:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *blockingDriver) Stop(ctx context.Context, machine Machine) error {
	return nil
}

type failOnceStartDriver struct {
	calls atomic.Int32
}

func (d *failOnceStartDriver) Start(ctx context.Context, machine Machine) error {
	if d.calls.Add(1) == 1 {
		return errors.New("transient start failure")
	}
	return nil
}

func (d *failOnceStartDriver) Stop(ctx context.Context, machine Machine) error {
	return nil
}
