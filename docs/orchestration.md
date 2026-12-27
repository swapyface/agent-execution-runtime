# Multi-agent orchestration (v0.6)

WorkflowScheduler is an opt-in, durable local supervisor. An application
supplies a static directed acyclic graph (DAG), an explicit worker allowlist,
and versioned Worker objects that each bind an existing DurableRuntime and
policy. The scheduler uses a bounded thread pool, dispatches ready nodes, and
passes only direct dependency answers to the assigned worker. Each child retains
its existing runtime budgets, tool registration, optional security/approval
policy, state and event history.

```mermaid
flowchart TD
    S[Trusted supervisor: validated DAG and worker allowlist]
    S --> A[Worker A: prepare]
    A --> B[Worker B: analyze]
    A --> C[Worker C: verify]
    B --> D[Worker A: synthesize]
    C --> D
    S -. checkpoint .-> W[(Workflow SQLite)]
    B -. child run .-> X[(Worker SQLite)]
    C -. child run .-> Y[(Worker SQLite)]
    D --> R[Workflow result]
```

## Example

```python
import json
from agent_runtime import DurableRuntime, Finish, NodeSpec, Worker, WorkflowScheduler

def decide(view):
    task = json.loads(view.task)
    return Finish("|".join(d["answer"] for d in task["dependency_outputs"])
                  or task["task"])

workers = [
    Worker(name, DurableRuntime(f"{name}.sqlite", [], deployment_id=name),
           decide, "policy-v1")
    for name in ("research", "verify", "synthesize")
]
scheduler = WorkflowScheduler(
    "workflow.sqlite", workers,
    allowed_workers=frozenset({"research", "verify", "synthesize"}), max_workers=3)
wid = scheduler.start([
    NodeSpec("research", "research", "Collect evidence"),
    NodeSpec("verify", "verify", "Check evidence"),
    NodeSpec("merge", "synthesize", "Combine", ("research", "verify")),
])
print(wid, flush=True)
result = scheduler.resume(wid)
assert result.status == "succeeded"
```

The worker receives a JSON task envelope containing the operator task and
only direct dependency outputs, marked untrusted. A worker cannot add nodes,
change its assignment or grant itself tools via its returned answer. The
trusted application is responsible for choosing permissible edges and data
flow, including within one tenant.

## Scheduling and recovery

- Reject duplicate nodes/workers/dependencies, missing dependencies, cycles,
  unallowlisted worker names, and workflows over configured limits.
- Schedule only when all dependencies succeeded; independent branches continue
  when another branch fails. Downstream nodes with failed/skipped dependencies
  are skipped without starting child runs.
- At most max_workers active child calls per coordinator, and one active call
  per worker ID **within that workflow**. Different workflows have separate
  pools. There is no global queue or global worker quota.
- Persist node scheduling intent before submitting work. Deterministic child
  run ID derives from the workflow UUID and node ID; idempotent
  DurableRuntime.start binds it to the original task, runtime config, and
  policy ID. Restart after intent or after child completion reuses the same
  child, including its completed/ambiguous effect records.
- One POSIX advisory file lock per workflow excludes simultaneous local
  coordinators and is released on process exit. Use a local filesystem; this
  is not a distributed lease or network-filesystem coordination protocol.
- Infrastructure exceptions produce an interrupted node and can be explicitly
  resumed on the same child ID; a failed terminal child is not automatically
  retried. The scheduler does not undo committed effects. Child-local external
  ambiguity remains failed closed under the v0.2 contract.
- A waiting-approval child returns its existing run ID; independent nodes
  continue. The caller reviews via the child runtime's trusted review API
  and resumes the workflow. The scheduler tries waiting/interrupted nodes
  at most once per resume call; no busy polling or automatic approval.
- Expanded task envelopes and forwarded answers have byte limits. A too-large
  answer fails the node after child execution, so prior effects are not undone.
- Config hash binds allowlisted runtime configurations, absolute database paths,
  policy IDs, and scheduler limits. Guarded workers must share a tenant and
  cannot be mixed with unguarded workers in one catalog. It is the application's
  responsibility to authorize within-tenant data sharing, bind identities,
  and keep code/DB paths stable across restarts.

Threads overlap independent I/O-like policy calls; SQLite write transactions
serialize work sharing a database. Separate worker databases can run
concurrently. There is no preemption, per-node wall-clock limit, cross-worker
transaction, distributed scheduling, dynamic LLM supervisor, model-generated
DAG, or execution isolation beyond existing runtime contracts. Policies are
trusted synchronous callables and can block. Workflow snapshots contain cleartext
tasks and answers; use appropriately protected directories. The workflow lock
does not restrict direct access to child runtime objects, or enforce global
limits across workflows.

## Benchmark

```bash
python -m pip install -e .
python benchmarks/orchestration_bench.py --iterations 20
```

[Reference JSON](../benchmarks/orchestration-reference.json) records 20 measured
workflows in each mode after two warmups, with eight independent leaves and one
join. Each node waits 20 ms in a trusted deterministic policy, simulating an
I/O-bound workload without a model or network call. Workers have separate
SQLite databases. The benchmark verifies successful nodes and observed
concurrency caps. This demonstrates local overlap, not CPU parallelism,
provider throughput, or production latency.
