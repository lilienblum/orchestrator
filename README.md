# 2026 Machines Work Sample

This is the only programming challenge we're going to give you for this role. It's intentionally challenging and the bar for it is high.

At [github.com/superfly/fsm](https://github.com/superfly/fsm) you'll find the FSMv2 library that's at the heart of `flyd`, our orchestrator. You'll need to figure out what it is, how it works, and how to use it.

### Your task

Using the FSMv2 library in at least some capacity, we want you to prototype a virtual machine orchestrator.

Your orchestrator should start and stop multiple VMs on a single host. The lifecycle of a VM (from “starting” to “terminated”) can be complicated and we will evaluate the decisions you make about how to model that lifecycle.

Your orchestration code should implement scheduling/placement, across multiple hosts. It’s up to you how to structure that (you might or might not want to use FSMv2 for it).

**You do not actually need to deploy across real hosts.**
How you implement scheduling/placement is up to you. Keep in mind that it's a deceptively hard problem. You'll need to demonstrate that your placement is resilient.

**Persist your decisions.** It should be possible to reconstruct the state of the orchestrator across multiple runs.

### Tips

### Fleet and resource model
- If you’re modeling hosts in a fleet: each has a finite total capacity for CPU, memory, and storage.
- Track how much of each resource is in use so placement respects capacity.
- Handle over-commit.
- Use consistent units and document your choice (for example: CPU in cores, memory in MiB, disk in GiB). Consistency and clarity matter more than the exact units.
- Hosts may be supplied at startup (for example via config/JSON). Placement requests can come from a CLI or a programmatic API—document how to run and interact with your solution.

### FSM workflow and placement
- The FSM may represent a single “start machine” request or the scheduler as a whole, but placement must be a distinct state or transition, not a helper function called “from the side”.
- The placement step must decide which host runs the machine or that the request cannot be placed (e.g. no hosts, or no host has enough capacity).
- That decision should be visible as a clear state or transition—e.g. “scheduling” → “scheduled (host chosen)” or “rejected (no fit)”.

### Persistence and determinism
- Persist host capacity, utilization, and machine assignments (for example in BoltDB, which the FSM library already uses, or in SQLite). You may use the same BoltDB instance as FSM or a separate store; just document what you chose.
- When multiple hosts can satisfy a request, your strategy (for example best‑fit, least‑loaded, round‑robin) should be well‑defined and documented.

### Demonstrating behavior
- You do not need to simulate the entire Fly.io control plane.
- A small CLI or a set of tests that drive this FSM (including the scheduling transition) is enough, as long as placement is real and:
  - Respects capacity
  - Handles no‑fit (reject the request)
  - Handles exact‑fit / single‑candidate
  - Handles multiple candidates (with your documented strategy)

We intentionally have very little advice or documentation beyond this. Several of us have run through the challenge; there isn't just one “right” shape for a successful solution.

**We expect you to use coding agents to help you solve this.** You don't have to, of course. Just be aware that we’ve all solved this with coding agents ourselves, and the most basic “vanilla” Claude Code spits out for this challenge is unlikely to clear our bar. We need to see human thinking, not just agentic coding.

---

### Requirements and constraints

- Time: We're not timing you (but this should take a couple of hours of interactive effort, not days, and then however long your agent takes if you're using one).
- Language: The core tool should be written in Go. You can write and call out to shell scripts, but the main logic belongs in Go.
- Demonstration: We will not evaluate your tests for coverage or style, but a CLI or tests are a fine way to demonstrate the FSM and placement.
- Dependencies: Use whichever libraries you like.
- Help and questions: We can't offer much help or answer many questions. A successful solution:
  - Uses the FSM library for the machine lifecycle, including a clear placement step.
  - Persists host and machine state.
  - Uses a placement strategy that you document.
  - Handles no‑fit and multi‑candidate cases.
- We want to see your thinking.

**We expect most of you to use coding agents to help you solve this.** If you do, please record your prompts in `LLM_PROMPTS.md`. If you don't use coding agents, please let us know that too.

---

### Submitting your work

Do all of your work here in this private repo, push your code to the `main` branch, and then tell us when you're done.

Please be sure to preserve the initial commit history. It's helpful to us when viewing the diff of changes.
