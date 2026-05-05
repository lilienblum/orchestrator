package orchestrator

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/oklog/ulid/v2"
	fsm "github.com/superfly/fsm"

	"github.com/sirupsen/logrus"
)

const machineQueue = "machine"

// fsm creates fsm.sock under DBPath; macOS rejects Unix socket paths near
// sockaddr_un's limit, which commonly happens with Go's nested test temp dirs.
const maxUnixSocketPath = 100

type Runtime struct {
	Store   *Store
	manager *fsm.Manager
	driver  VMDriver
	fsmLink string

	startMachine fsm.Start[StartMachineRequest, MachineWorkflowResponse]
	resumeStart  fsm.Resume
	stopMachine  fsm.Start[StopMachineRequest, MachineWorkflowResponse]
	resumeStop   fsm.Resume
}

type MachineWorkflowResponse struct {
	MachineID string `json:"machine_id,omitempty"`
	HostID    string `json:"host_id,omitempty"`
	State     string `json:"state,omitempty"`
}

func NewRuntime(ctx context.Context, dataDir string, output io.Writer) (*Runtime, error) {
	store, err := OpenStore(ctx, dataDir)
	if err != nil {
		return nil, err
	}
	fsmDir := filepath.Join(dataDir, "fsm")
	if err := os.MkdirAll(fsmDir, 0o755); err != nil {
		store.Close()
		return nil, fmt.Errorf("create fsm dir: %w", err)
	}
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	manager, fsmLink, err := newFSMManager(dataDir, fsmDir, logger)
	if err != nil {
		store.Close()
		return nil, err
	}
	rt := &Runtime{
		Store:   store,
		manager: manager,
		fsmLink: fsmLink,
	}
	rt.driver = &SimulatedVMDriver{Output: output}
	if err := rt.buildWorkflows(ctx); err != nil {
		rt.Shutdown()
		return nil, err
	}
	return rt, nil
}

func (rt *Runtime) Shutdown() {
	if rt == nil {
		return
	}
	if rt.manager != nil {
		rt.manager.Shutdown(5 * time.Second)
	}
	if rt.Store != nil {
		rt.Store.Close()
	}
	if rt.fsmLink != "" {
		_ = os.Remove(rt.fsmLink)
	}
}

func newFSMManager(dataDir, fsmDir string, logger *logrus.Logger) (*fsm.Manager, string, error) {
	fsmDBPath := fsmDir
	fsmLink := ""
	if len(filepath.Join(fsmDir, "fsm.sock")) > maxUnixSocketPath {
		var err error
		fsmDBPath, fsmLink, err = shortFSMPath(dataDir, fsmDir)
		if err != nil {
			return nil, "", err
		}
	}
	config := fsm.Config{
		DBPath: fsmDBPath,
		Logger: logger,
		Queues: map[string]int{
			machineQueue: 4,
		},
	}
	manager, err := fsm.New(config)
	if err == nil {
		return manager, fsmLink, nil
	}
	if fsmLink != "" {
		_ = os.Remove(fsmLink)
	}
	return nil, "", err
}

func shortFSMPath(dataDir, fsmDir string) (string, string, error) {
	absDataDir, err := filepath.Abs(dataDir)
	if err != nil {
		return "", "", err
	}
	absFSMDir, err := filepath.Abs(fsmDir)
	if err != nil {
		return "", "", err
	}
	sum := sha1.Sum([]byte(absDataDir))
	name := "fly-hiring-fsm-" + hex.EncodeToString(sum[:])[:12]
	linkRoot := "/private/tmp"
	if _, err := os.Stat(linkRoot); err != nil {
		linkRoot = os.TempDir()
	}
	link := filepath.Join(linkRoot, name)
	_ = os.Remove(link)
	if err := os.Symlink(absFSMDir, link); err != nil {
		return "", "", err
	}
	return link, link, nil
}

func (rt *Runtime) Resume(ctx context.Context) error {
	// A stale start may abort after a stop has claimed the machine. Still
	// resume stops so recovery is not blocked by an unrelated start failure.
	startErr := rt.resumeStart(ctx)
	stopErr := rt.resumeStop(ctx)
	reconcileErr := rt.Reconcile(ctx)
	return errors.Join(startErr, stopErr, reconcileErr)
}

func (rt *Runtime) Reconcile(ctx context.Context) error {
	if rt == nil || rt.Store == nil {
		return nil
	}
	machines, err := rt.Store.ListMachines(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, machine := range machines {
		if err := rt.reconcileMachine(ctx, machine); err != nil {
			errs = append(errs, fmt.Errorf("reconcile machine %s: %w", machine.ID, err))
		}
	}
	return errors.Join(errs...)
}

func (rt *Runtime) reconcileMachine(ctx context.Context, machine Machine) error {
	switch machine.State {
	case StateValidating, StateScheduling, StateScheduled, StateProvisioning:
		return rt.reconcileStart(ctx, machine)
	case StateStopping, StateReleasing:
		return rt.reconcileStop(ctx, machine.ID)
	case StateRunning, StateRejected, StateTerminated:
		return nil
	default:
		return fmt.Errorf("%w: machine %s is %s", ErrInvalidState, machine.ID, machine.State)
	}
}

func (rt *Runtime) reconcileStart(ctx context.Context, machine Machine) error {
	req := StartMachineRequest{
		ID:        machine.ID,
		Resources: machine.Resources,
	}
	resp := MachineWorkflowResponse{}
	version, err := rt.startMachine(ctx, machine.ID, fsm.NewRequest(&req, &resp), fsm.WithQueue(machineQueue))
	if err != nil {
		return err
	}
	_, err = rt.WaitMachine(ctx, version, machine.ID)
	if errors.Is(err, ErrNoCapacity) {
		return nil
	}
	return err
}

func (rt *Runtime) reconcileStop(ctx context.Context, machineID string) error {
	req := StopMachineRequest{ID: machineID}
	resp := MachineWorkflowResponse{}
	version, err := rt.stopMachine(ctx, machineID, fsm.NewRequest(&req, &resp), fsm.WithQueue(machineQueue))
	if err != nil {
		return err
	}
	_, err = rt.WaitMachine(ctx, version, machineID)
	return err
}

func (rt *Runtime) Start(ctx context.Context, req StartMachineRequest) (Machine, error) {
	version, err := rt.SubmitStart(ctx, req)
	if err != nil {
		return Machine{}, err
	}
	return rt.WaitMachine(ctx, version, req.ID)
}

func (rt *Runtime) SubmitStart(ctx context.Context, req StartMachineRequest) (ulid.ULID, error) {
	if err := req.Validate(); err != nil {
		return ulid.ULID{}, err
	}
	if _, err := rt.Store.GetMachine(ctx, req.ID); err == nil {
		return ulid.ULID{}, fmt.Errorf("%w: %s", ErrMachineExists, req.ID)
	} else if !errors.Is(err, ErrMachineNotFound) {
		return ulid.ULID{}, err
	}
	resp := MachineWorkflowResponse{}
	return rt.startMachine(ctx, req.ID, fsm.NewRequest(&req, &resp), fsm.WithQueue(machineQueue))
}

func (rt *Runtime) Stop(ctx context.Context, id string) (Machine, error) {
	version, err := rt.SubmitStop(ctx, id)
	if err != nil {
		return Machine{}, err
	}
	return rt.WaitMachine(ctx, version, id)
}

func (rt *Runtime) SubmitStop(ctx context.Context, id string) (ulid.ULID, error) {
	if id == "" {
		return ulid.ULID{}, fmt.Errorf("machine id is required")
	}
	req := StopMachineRequest{ID: id}
	resp := MachineWorkflowResponse{}
	return rt.stopMachine(ctx, id, fsm.NewRequest(&req, &resp), fsm.WithQueue(machineQueue))
}

func (rt *Runtime) WaitMachine(ctx context.Context, version ulid.ULID, id string) (Machine, error) {
	waitErr := rt.manager.Wait(ctx, version)
	machine, getErr := rt.Store.GetMachine(ctx, id)
	if getErr != nil {
		return Machine{}, getErr
	}
	return machine, waitErr
}

func abortOnTerminal(err error) error {
	if err != nil {
		if errors.Is(err, ErrInvalidState) || errors.Is(err, ErrMachineTerminal) {
			return fsm.Abort(err)
		}
	}
	return err
}

func (rt *Runtime) buildWorkflows(ctx context.Context) error {
	start, resumeStart, err := fsm.Register[StartMachineRequest, MachineWorkflowResponse](rt.manager, "start").
		Start("validating", rt.validateStart).
		To("scheduling", rt.schedule).
		To("provisioning", rt.provision).
		To("running", rt.markRunning).
		End("finished").
		Build(ctx)
	if err != nil {
		return err
	}
	stop, resumeStop, err := fsm.Register[StopMachineRequest, MachineWorkflowResponse](rt.manager, "stop").
		Start("loading", rt.loadStop).
		To("stopping", rt.stopVM).
		To("terminated", rt.markTerminated).
		End("finished").
		Build(ctx)
	if err != nil {
		return err
	}
	rt.startMachine = start
	rt.resumeStart = resumeStart
	rt.stopMachine = stop
	rt.resumeStop = resumeStop
	return nil
}

func (rt *Runtime) validateStart(ctx context.Context, req *fsm.Request[StartMachineRequest, MachineWorkflowResponse]) (*fsm.Response[MachineWorkflowResponse], error) {
	if err := req.Msg.Validate(); err != nil {
		return nil, fsm.Abort(err)
	}
	err := rt.Store.CreateStart(ctx, *req.Msg)
	if errors.Is(err, ErrMachineExists) {
		return nil, fsm.Abort(err)
	}
	if err != nil {
		return nil, err
	}
	return fsm.NewResponse(&MachineWorkflowResponse{
		MachineID: req.Msg.ID,
		State:     string(StateValidating),
	}), nil
}

func (rt *Runtime) schedule(ctx context.Context, req *fsm.Request[StartMachineRequest, MachineWorkflowResponse]) (*fsm.Response[MachineWorkflowResponse], error) {
	machine, _, err := rt.Store.Schedule(ctx, req.Msg.ID)
	if errors.Is(err, ErrNoCapacity) {
		return fsm.NewResponse(&MachineWorkflowResponse{
			MachineID: machine.ID,
			State:     string(StateRejected),
		}), fsm.Abort(err)
	}
	if err != nil {
		return nil, err
	}
	return fsm.NewResponse(&MachineWorkflowResponse{
		MachineID: machine.ID,
		HostID:    machine.AssignedHostID,
		State:     string(StateScheduled),
	}), nil
}

func (rt *Runtime) provision(ctx context.Context, req *fsm.Request[StartMachineRequest, MachineWorkflowResponse]) (*fsm.Response[MachineWorkflowResponse], error) {
	if err := abortOnTerminal(rt.Store.MarkProvisioning(ctx, req.Msg.ID)); err != nil {
		return nil, err
	}
	machine, err := rt.Store.GetMachine(ctx, req.Msg.ID)
	if err != nil {
		return nil, err
	}
	if err := rt.driver.Start(ctx, machine); err != nil {
		return nil, err
	}
	return fsm.NewResponse(&MachineWorkflowResponse{
		MachineID: machine.ID,
		HostID:    machine.AssignedHostID,
		State:     string(StateProvisioning),
	}), nil
}

func (rt *Runtime) markRunning(ctx context.Context, req *fsm.Request[StartMachineRequest, MachineWorkflowResponse]) (*fsm.Response[MachineWorkflowResponse], error) {
	if err := rt.Store.MarkRunning(ctx, req.Msg.ID); err != nil {
		return nil, abortOnTerminal(err)
	}
	machine, err := rt.Store.GetMachine(ctx, req.Msg.ID)
	if err != nil {
		return nil, err
	}
	return fsm.NewResponse(&MachineWorkflowResponse{
		MachineID: machine.ID,
		HostID:    machine.AssignedHostID,
		State:     string(StateRunning),
	}), nil
}

func (rt *Runtime) loadStop(ctx context.Context, req *fsm.Request[StopMachineRequest, MachineWorkflowResponse]) (*fsm.Response[MachineWorkflowResponse], error) {
	if req.Msg.ID == "" {
		return nil, fsm.Abort(fmt.Errorf("machine id is required"))
	}
	err := rt.Store.PrepareStop(ctx, req.Msg.ID)
	if errors.Is(err, ErrMachineNotFound) || errors.Is(err, ErrMachineTerminal) || errors.Is(err, ErrInvalidState) {
		return nil, fsm.Abort(err)
	}
	if err != nil {
		return nil, err
	}
	machine, err := rt.Store.GetMachine(ctx, req.Msg.ID)
	if err != nil {
		return nil, err
	}
	return fsm.NewResponse(&MachineWorkflowResponse{
		MachineID: machine.ID,
		HostID:    machine.AssignedHostID,
		State:     string(StateStopping),
	}), nil
}

func (rt *Runtime) stopVM(ctx context.Context, req *fsm.Request[StopMachineRequest, MachineWorkflowResponse]) (*fsm.Response[MachineWorkflowResponse], error) {
	machine, err := rt.Store.GetMachine(ctx, req.Msg.ID)
	if err != nil {
		return nil, err
	}
	if machine.State == StateStopping {
		if err := rt.driver.Stop(ctx, machine); err != nil {
			return nil, err
		}
	}
	if err := rt.Store.MarkReleasing(ctx, req.Msg.ID); err != nil {
		return nil, abortOnTerminal(err)
	}
	machine, err = rt.Store.GetMachine(ctx, req.Msg.ID)
	if err != nil {
		return nil, err
	}
	return fsm.NewResponse(&MachineWorkflowResponse{
		MachineID: machine.ID,
		HostID:    machine.AssignedHostID,
		State:     string(StateReleasing),
	}), nil
}

func (rt *Runtime) markTerminated(ctx context.Context, req *fsm.Request[StopMachineRequest, MachineWorkflowResponse]) (*fsm.Response[MachineWorkflowResponse], error) {
	if err := rt.Store.MarkTerminated(ctx, req.Msg.ID); err != nil {
		return nil, abortOnTerminal(err)
	}
	machine, err := rt.Store.GetMachine(ctx, req.Msg.ID)
	if err != nil {
		return nil, err
	}
	return fsm.NewResponse(&MachineWorkflowResponse{
		MachineID: machine.ID,
		HostID:    machine.AssignedHostID,
		State:     string(StateTerminated),
	}), nil
}
