# LLM Prompts

I used Codex as a planning, implementation, and review assistant for this work sample. The exact transcript was not exported, so the prompts below are reconstructed from notes and from the work I asked the agent to perform. I treated the agent as a pair programmer: I asked it to inspect the code and assignment, propose options, implement scoped changes, and then challenge the result for unnecessary complexity.

## Planning

> Read the assignment carefully and inspect `github.com/superfly/fsm`. Explain the FSMv2 execution model, persistence model, retry behavior, and resume behavior. Do not write code yet; first identify what the assignment explicitly requires and where a minimal implementation would probably be too shallow.

> Propose a small Go orchestrator design for this assignment. The core must be Go. Use FSMv2 for the VM lifecycle in a meaningful way, not just as a wrapper. Placement must be a visible FSM state or transition. Persist enough state to reconstruct hosts, machine assignments, utilization, and rejected requests after restart.

> Help me choose a placement strategy that is simple, deterministic, and defensible in a work sample. Compare best-fit, least-loaded, and round-robin. I want something small enough to explain, but real enough to demonstrate capacity checks and deterministic multi-host behavior.

> Review the scheduler cases I need to demonstrate before coding: no hosts, no fit, exact fit, single candidate, multiple candidates, CPU overcommit, memory/disk hard limits, restart reconstruction, and stop/release behavior.

## Implementation

> Implement the prototype with a SQLite-backed store, FSM workflows for start and stop, deterministic placement, a simulated VM driver, and a small CLI. Keep the implementation focused on the assignment rather than trying to build a production control plane.

> Add tests that exercise the assignment requirements rather than chasing coverage for its own sake. Include placement success and rejection cases, overcommit behavior, persistence/reconstruction, and stop capacity release.

> Tighten the README so a reviewer can quickly understand how to run the CLI, what state is persisted, what the lifecycle states mean, what the placement policy is, and what assumptions the prototype makes.

## Review

> Review this as if you were evaluating the work sample. Check whether the solution satisfies the assignment instructions: FSMv2 lifecycle, visible placement step, durable scheduling decisions, multiple hosts, capacity checks, no-fit rejection, deterministic multi-candidate behavior, and documentation of how to run it.

> Review for overengineered code and YAGNI. Keep in mind this is still an assignment meant to demonstrate coding skill, so do not remove structure that explains lifecycle, persistence, or recovery decisions. Fix issues that are materially useful, and leave cosmetic churn alone.

> Do a final pass for small correctness gaps: ambiguous host config behavior, invalid resource input, unused abstractions, and README statements that do not match the code exactly. Run `go test ./...` and `go vet ./...` after changes.
