package orchestrator

import "errors"

var (
	ErrNoCapacity      = errors.New("no host has enough capacity")
	ErrMachineExists   = errors.New("machine already exists")
	ErrMachineNotFound = errors.New("machine not found")
	ErrMachineTerminal = errors.New("machine is already terminal")
	ErrInvalidState    = errors.New("machine is in an invalid state")
	ErrHostCapacity    = errors.New("host capacity is below current assignments")
)
