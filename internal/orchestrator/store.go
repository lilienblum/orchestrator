package orchestrator

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schemaSQL string

type Store struct {
	db *sql.DB
}

func OpenStore(ctx context.Context, dataDir string) (*Store, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}
	dbPath, err := filepath.Abs(filepath.Join(dataDir, "orchestrator.sqlite"))
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: dbPath}
	q := u.Query()
	q.Add("_pragma", "foreign_keys(1)")
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Set("_txlock", "immediate")
	u.RawQuery = q.Encode()

	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}
	store := &Store{db: db}
	if err := store.migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) migrate(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, schemaSQL); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	return nil
}

func (s *Store) UpsertHosts(ctx context.Context, hosts []Host) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := upsertHostsTx(ctx, tx, hosts); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ReplaceHosts(ctx context.Context, hosts []Host) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := upsertHostsTx(ctx, tx, hosts); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(hosts))
	for _, host := range hosts {
		seen[host.ID] = struct{}{}
	}
	rows, err := tx.QueryContext(ctx, `SELECT id FROM hosts`)
	if err != nil {
		return err
	}
	var omitted []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		if _, ok := seen[id]; !ok {
			omitted = append(omitted, id)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, id := range omitted {
		if _, err := tx.ExecContext(ctx, `UPDATE hosts SET enabled = 0 WHERE id = ?`, id); err != nil {
			return fmt.Errorf("disable omitted host %s: %w", id, err)
		}
	}
	return tx.Commit()
}

func upsertHostsTx(ctx context.Context, tx *sql.Tx, hosts []Host) error {
	for _, host := range hosts {
		if err := host.Validate(); err != nil {
			return err
		}
		usage, err := hostUsageTx(ctx, tx, host.ID)
		if err != nil {
			return fmt.Errorf("get usage for host %s: %w", host.ID, err)
		}
		if err := validateHostCapacity(host, usage); err != nil {
			return err
		}
		enabled := 0
		if host.Enabled {
			enabled = 1
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO hosts
			(id, cpu_millis, memory_mib, disk_gib, cpu_overcommit_milli, enabled)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				cpu_millis = excluded.cpu_millis,
				memory_mib = excluded.memory_mib,
				disk_gib = excluded.disk_gib,
				cpu_overcommit_milli = excluded.cpu_overcommit_milli,
				enabled = excluded.enabled`,
			host.ID, host.CPUMillis, host.MemoryMiB, host.DiskGiB, host.CPUOvercommitMilli, enabled)
		if err != nil {
			return fmt.Errorf("upsert host %s: %w", host.ID, err)
		}
	}
	return nil
}

func (s *Store) ListHosts(ctx context.Context) ([]HostStatus, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, cpu_millis, memory_mib, disk_gib, cpu_overcommit_milli, enabled
		FROM hosts ORDER BY id`)
	if err != nil {
		return nil, err
	}
	var hosts []HostStatus
	for rows.Next() {
		var host Host
		var enabled int
		if err := rows.Scan(&host.ID, &host.CPUMillis, &host.MemoryMiB, &host.DiskGiB, &host.CPUOvercommitMilli, &enabled); err != nil {
			rows.Close()
			return nil, err
		}
		host.Enabled = enabled == 1
		hosts = append(hosts, HostStatus{Host: host})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for i := range hosts {
		status := &hosts[i]
		used, err := s.hostUsage(ctx, status.ID)
		if err != nil {
			return nil, err
		}
		status.UsedCPUMillis = used.CPUMillis
		status.UsedMemoryMiB = used.MemoryMiB
		status.UsedDiskGiB = used.DiskGiB
		status.EffectiveCPUMillis = status.EffectiveCPU()
		status.AvailableCPUMillis = status.EffectiveCPUMillis - status.UsedCPUMillis
		status.AvailableMemoryMiB = status.MemoryMiB - status.UsedMemoryMiB
		status.AvailableDiskGiB = status.DiskGiB - status.UsedDiskGiB
	}
	return hosts, nil
}

func (s *Store) CreateStart(ctx context.Context, req StartMachineRequest) error {
	if err := req.Validate(); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	existing, err := getMachineTx(ctx, tx, req.ID)
	switch {
	case errors.Is(err, ErrMachineNotFound):
	case err != nil:
		return err
	case existing.CPUMillis == req.CPUMillis && existing.MemoryMiB == req.MemoryMiB && existing.DiskGiB == req.DiskGiB:
		return nil
	default:
		return fmt.Errorf("%w: %s", ErrMachineExists, req.ID)
	}
	now := nowString()
	_, err = tx.ExecContext(ctx, `INSERT INTO machines
		(id, state, cpu_millis, memory_mib, disk_gib, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		req.ID, StateValidating, req.CPUMillis, req.MemoryMiB, req.DiskGiB, now, now)
	if err != nil {
		return fmt.Errorf("create machine: %w", err)
	}
	return tx.Commit()
}

func (s *Store) Schedule(ctx context.Context, machineID string) (Machine, string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Machine{}, "", err
	}
	defer tx.Rollback()

	machine, err := getMachineTx(ctx, tx, machineID)
	if err != nil {
		return Machine{}, "", err
	}
	switch machine.State {
	case StateScheduled, StateProvisioning, StateRunning, StateStopping:
		return machine, "machine already has a durable placement", tx.Commit()
	case StateRejected:
		return machine, machine.RejectionReason, fmt.Errorf("%w: %s", ErrNoCapacity, machine.RejectionReason)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE machines SET state = ?, updated_at = ? WHERE id = ?`, StateScheduling, nowString(), machineID); err != nil {
		return Machine{}, "", err
	}

	hosts, err := listCandidateHostsTx(ctx, tx)
	if err != nil {
		return Machine{}, "", err
	}
	var candidates []placementCandidate
	for _, host := range hosts {
		usage, err := hostUsageTx(ctx, tx, host.ID)
		if err != nil {
			return Machine{}, "", err
		}
		candidate, ok := evaluateCandidate(host, usage, machine.Resources)
		if ok {
			candidates = append(candidates, candidate)
		}
	}
	if len(candidates) == 0 {
		// No-fit is a durable scheduling decision, not a transient workflow failure.
		reason := "no enabled host has enough CPU, memory, and disk capacity"
		if len(hosts) == 0 {
			reason = "no enabled hosts are registered"
		}
		if _, err := tx.ExecContext(ctx, `UPDATE machines SET state = ?, assigned_host_id = NULL, rejection_reason = ?, updated_at = ? WHERE id = ?`,
			StateRejected, reason, nowString(), machineID); err != nil {
			return Machine{}, "", err
		}
		if err := tx.Commit(); err != nil {
			return Machine{}, "", err
		}
		machine, _ = s.GetMachine(ctx, machineID)
		return machine, reason, fmt.Errorf("%w: %s", ErrNoCapacity, reason)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].score == candidates[j].score {
			return candidates[i].host.ID < candidates[j].host.ID
		}
		return candidates[i].score < candidates[j].score
	})
	chosen := candidates[0]
	reason := fmt.Sprintf("best-fit selected %s; dominant remaining ratio %.4f; tie-break host id", chosen.host.ID, chosen.score)
	if _, err := tx.ExecContext(ctx, `UPDATE machines SET state = ?, assigned_host_id = ?, rejection_reason = '', updated_at = ? WHERE id = ?`,
		StateScheduled, chosen.host.ID, nowString(), machineID); err != nil {
		return Machine{}, "", err
	}
	if err := tx.Commit(); err != nil {
		return Machine{}, "", err
	}
	machine, err = s.GetMachine(ctx, machineID)
	return machine, reason, err
}

func (s *Store) MarkProvisioning(ctx context.Context, machineID string) error {
	return s.transitionState(ctx, machineID, StateProvisioning, []MachineState{StateScheduled})
}

func (s *Store) MarkRunning(ctx context.Context, machineID string) error {
	return s.transitionState(ctx, machineID, StateRunning, []MachineState{StateProvisioning})
}

func (s *Store) PrepareStop(ctx context.Context, machineID string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	machine, err := getMachineTx(ctx, tx, machineID)
	if err != nil {
		return err
	}
	switch machine.State {
	case StateRejected, StateTerminated:
		return fmt.Errorf("%w: %s is %s", ErrMachineTerminal, machineID, machine.State)
	case StateStopping, StateReleasing:
		return tx.Commit()
	case StateScheduled, StateProvisioning, StateRunning:
	default:
		return fmt.Errorf("%w: machine %s is %s, expected one of %s", ErrInvalidState, machineID, machine.State,
			formatStates([]MachineState{StateScheduled, StateProvisioning, StateRunning}))
	}
	_, err = tx.ExecContext(ctx, `UPDATE machines SET state = ?, updated_at = ? WHERE id = ?`,
		StateStopping, nowString(), machineID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) MarkReleasing(ctx context.Context, machineID string) error {
	return s.transitionState(ctx, machineID, StateReleasing, []MachineState{StateStopping})
}

func (s *Store) MarkTerminated(ctx context.Context, machineID string) error {
	return s.transitionState(ctx, machineID, StateTerminated, []MachineState{StateReleasing})
}

func (s *Store) GetMachine(ctx context.Context, id string) (Machine, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Machine{}, err
	}
	defer tx.Rollback()
	return getMachineTx(ctx, tx, id)
}

func (s *Store) ListMachines(ctx context.Context) ([]Machine, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, state, cpu_millis, memory_mib, disk_gib,
		COALESCE(assigned_host_id, ''), rejection_reason, created_at, updated_at
		FROM machines ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var machines []Machine
	for rows.Next() {
		machine, err := scanMachine(rows)
		if err != nil {
			return nil, err
		}
		machines = append(machines, machine)
	}
	return machines, rows.Err()
}

func (s *Store) transitionState(ctx context.Context, machineID string, state MachineState, allowed []MachineState) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	machine, err := getMachineTx(ctx, tx, machineID)
	if err != nil {
		return err
	}
	if machine.State != state && !containsState(allowed, machine.State) {
		return fmt.Errorf("%w: machine %s is %s, expected one of %s", ErrInvalidState, machineID, machine.State, formatStates(allowed))
	}
	_, err = tx.ExecContext(ctx, `UPDATE machines SET state = ?, updated_at = ? WHERE id = ?`, state, nowString(), machineID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func validateHostCapacity(host Host, used Resources) error {
	if used.CPUMillis > host.EffectiveCPU() {
		return fmt.Errorf("%w: host %s has %s CPU assigned but new effective CPU is %s",
			ErrHostCapacity, host.ID, CPUCoresString(used.CPUMillis), CPUCoresString(host.EffectiveCPU()))
	}
	if used.MemoryMiB > host.MemoryMiB {
		return fmt.Errorf("%w: host %s has %d MiB memory assigned but new memory is %d MiB",
			ErrHostCapacity, host.ID, used.MemoryMiB, host.MemoryMiB)
	}
	if used.DiskGiB > host.DiskGiB {
		return fmt.Errorf("%w: host %s has %d GiB disk assigned but new disk is %d GiB",
			ErrHostCapacity, host.ID, used.DiskGiB, host.DiskGiB)
	}
	return nil
}

func containsState(states []MachineState, state MachineState) bool {
	for _, candidate := range states {
		if candidate == state {
			return true
		}
	}
	return false
}

func formatStates(states []MachineState) string {
	if len(states) == 0 {
		return "none"
	}
	parts := make([]string, 0, len(states))
	for _, state := range states {
		parts = append(parts, string(state))
	}
	return strings.Join(parts, ", ")
}

func getMachineTx(ctx context.Context, tx *sql.Tx, id string) (Machine, error) {
	row := tx.QueryRowContext(ctx, `SELECT id, state, cpu_millis, memory_mib, disk_gib,
		COALESCE(assigned_host_id, ''), rejection_reason, created_at, updated_at
		FROM machines WHERE id = ?`, id)
	machine, err := scanMachine(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Machine{}, ErrMachineNotFound
	}
	return machine, err
}

type machineScanner interface {
	Scan(dest ...any) error
}

func scanMachine(scanner machineScanner) (Machine, error) {
	var machine Machine
	var created, updated string
	err := scanner.Scan(&machine.ID, &machine.State, &machine.CPUMillis, &machine.MemoryMiB, &machine.DiskGiB,
		&machine.AssignedHostID, &machine.RejectionReason, &created, &updated)
	if err != nil {
		return Machine{}, err
	}
	machine.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	machine.UpdatedAt, _ = time.Parse(time.RFC3339Nano, updated)
	return machine, nil
}

func listCandidateHostsTx(ctx context.Context, tx *sql.Tx) ([]Host, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id, cpu_millis, memory_mib, disk_gib, cpu_overcommit_milli, enabled
		FROM hosts WHERE enabled = 1 ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hosts []Host
	for rows.Next() {
		var host Host
		var enabled int
		if err := rows.Scan(&host.ID, &host.CPUMillis, &host.MemoryMiB, &host.DiskGiB, &host.CPUOvercommitMilli, &enabled); err != nil {
			return nil, err
		}
		host.Enabled = enabled == 1
		hosts = append(hosts, host)
	}
	return hosts, rows.Err()
}

func (s *Store) hostUsage(ctx context.Context, hostID string) (Resources, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Resources{}, err
	}
	defer tx.Rollback()
	return hostUsageTx(ctx, tx, hostID)
}

func hostUsageTx(ctx context.Context, tx *sql.Tx, hostID string) (Resources, error) {
	row := tx.QueryRowContext(ctx, `SELECT
		COALESCE(SUM(cpu_millis), 0),
		COALESCE(SUM(memory_mib), 0),
		COALESCE(SUM(disk_gib), 0)
		FROM machines
		WHERE assigned_host_id = ?
		AND state IN (?, ?, ?, ?)`,
		hostID, StateScheduled, StateProvisioning, StateRunning, StateStopping)
	var used Resources
	if err := row.Scan(&used.CPUMillis, &used.MemoryMiB, &used.DiskGiB); err != nil {
		return Resources{}, err
	}
	return used, nil
}

type placementCandidate struct {
	host  Host
	score float64
}

func evaluateCandidate(host Host, used Resources, request Resources) (placementCandidate, bool) {
	effectiveCPU := host.EffectiveCPU()
	remainingCPU := effectiveCPU - used.CPUMillis - request.CPUMillis
	remainingMemory := host.MemoryMiB - used.MemoryMiB - request.MemoryMiB
	remainingDisk := host.DiskGiB - used.DiskGiB - request.DiskGiB
	if remainingCPU < 0 || remainingMemory < 0 || remainingDisk < 0 {
		return placementCandidate{}, false
	}
	// Score is the dominant remaining resource ratio after placement; lower is a tighter fit.
	score := maxFloat(
		ratio(remainingCPU, effectiveCPU),
		ratio(remainingMemory, host.MemoryMiB),
		ratio(remainingDisk, host.DiskGiB),
	)
	return placementCandidate{host: host, score: score}, true
}

func ratio(numerator, denominator int64) float64 {
	if denominator <= 0 {
		return 1
	}
	return float64(numerator) / float64(denominator)
}

func maxFloat(values ...float64) float64 {
	var max float64
	for i, value := range values {
		if i == 0 || value > max {
			max = value
		}
	}
	return max
}

func nowString() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}
