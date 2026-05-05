package orchestrator

import (
	"fmt"
	"time"
)

type MachineState string

const (
	StateValidating   MachineState = "validating"
	StateScheduling   MachineState = "scheduling"
	StateScheduled    MachineState = "scheduled"
	StateProvisioning MachineState = "provisioning"
	StateRunning      MachineState = "running"
	StateRejected     MachineState = "rejected"
	StateStopping     MachineState = "stopping"
	StateReleasing    MachineState = "releasing"
	StateTerminated   MachineState = "terminated"
)

type Machine struct {
	ID              string       `json:"id"`
	State           MachineState `json:"state"`
	Resources       `json:"resources"`
	AssignedHostID  string    `json:"assigned_host_id,omitempty"`
	RejectionReason string    `json:"rejection_reason,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type StartMachineRequest struct {
	ID string `json:"id"`
	Resources
}

func (r StartMachineRequest) Name() string {
	return "machine"
}

func (r StartMachineRequest) Validate() error {
	if r.ID == "" {
		return fmt.Errorf("machine id is required")
	}
	return r.Resources.Validate()
}

type StopMachineRequest struct {
	ID string `json:"id"`
}

func (r StopMachineRequest) Name() string {
	return "machine"
}
