# Durable execution (v0.2)

The original in-memory runtime remains available. The opt-in DurableRuntime
persists task, policy/deployment identity, budgets, observations, terminal
status, ordered events and an effect ledger in an on-disk SQLite database.
SQLite uses WAL, FULL synchronous mode and immediate write transactions.

## API example

```python
from agent_runtime import DurableRuntime, Finish, ToolCall, TransactionalTool

def credit(conn, key, amount):
    conn.execute("CREATE TABLE IF NOT EXISTS credits (key TEXT PRIMARY KEY, amount INTEGER)")
    conn.execute("INSERT INTO credits VALUES (?, ?)", (key, amount))
    return amount

def policy(view):
    if not view.observations:
        return ToolCall("credit", {"amount": 5})
    return Finish("done" if view.observations[-1].ok else "failed")

tools = [TransactionalTool("credit", {"amount": int}, credit)]
runtime = DurableRuntime("runtime.sqlite", tools, deployment_id="credit-v1")
run_id = runtime.start("Add a local credit", policy_id="policy-v1")
print(run_id, flush=True)  # persist the run ID outside the process
result = runtime.resume(run_id, policy, policy_id="policy-v1")

# After a crash, reconstruct with the same configuration and resume by ID.
reopened = DurableRuntime("runtime.sqlite", tools, deployment_id="credit-v1")
assert reopened.resume(run_id, policy, policy_id="policy-v1") == result
print(reopened.ledger(run_id))
```

## Commit boundaries

```mermaid
flowchart TD
    A[Persist run] --> B[Policy proposes action]
    B --> C[Commit checkpoint and pending intent]
    C --> D{Tool type}
    D -->|Transactional| E[Execute in SQLite transaction]
    E --> F[Commit effect, result and checkpoint atomically]
    D -->|External, fresh intent| G[Invoke once]
    G --> H[Commit result and checkpoint]
    D -->|External, recovered pending intent| I[Fail closed: ambiguous effect]
    F --> B
    H --> B
    B --> J[Commit terminal result]
```

| Crash location | Transactional handler | Ordinary external handler |
|---|---|---|
| Before intent commit | Re-evaluate policy | Re-evaluate policy |
| After intent commit, before execution | Execute pending action | Mark ambiguous; no dispatch |
| After execution, before result commit | Roll back and execute again | Mark ambiguous; no redispatch |
| After result commit | Resume next step | Resume next step |

Operation keys are stable per run and step, not business-level deduplication
keys. A unique ledger entry and immediate transaction serialize attempts.
Transactional effects are only atomic if the trusted handler uses the supplied
connection and does not commit, roll back, or perform independent effects.
A local handler exception or invalid result rolls back its savepoint.
For external handlers, even an exception or invalid output may mean a write
already occurred: the ledger becomes ambiguous and the run terminates.
External tools are not automatically reconciled. Distinct newly proposed
actions or runs may repeat the same business operation; the runtime does
not claim exactly-once delivery to an external system.

## State and operational limits

- Resume validates the policy ID and a hash of the deployment ID, registered
  tool schemas and limits. IDs are operator-supplied semantic versions,
  not hashes of executable code. Policy callables must reconstruct their
  decisions from the persisted view; hidden mutable state is not restored.
- The policy runs inside the write transaction. An interrupted uncommitted
  decision may invoke the policy again; persisted decision budgets do not
  bound lost, uncommitted invocations or model cost.
- Writers are serialized globally; concurrent resumes of the same local
  operation cannot commit two effects. A competing external resume may
  conservatively mark a fresh pending call ambiguous before it executes.
- Each checkpoint rewrites a JSON snapshot, so longer histories cost more
  than compact append-only logs. No distributed lease, worker queue, or
  cross-database atomicity is claimed.
- The SQLite database contains task, arguments and observations in plain
  text. Keep it in an access-controlled directory. Do not treat it as a
  sandbox, secret store or tamper-proof audit log. Back up using SQLite
  backup facilities, not an isolated copy of a live WAL database.
- Tests exercise process exit and software rollback, not power loss,
  storage corruption, network filesystems, or external service recovery.

## Reproduce the benchmark

```bash
python -m pip install -e .
python benchmarks/durable_bench.py --iterations 100
```

The committed [reference JSON](../benchmarks/durable-reference.json) records
100 measured iterations and five warmups for each path. The reference
measures a deterministic one-tool run, a local committed effect, and reopening
the runtime after injected failure before the effect commit. Recovery timing
excludes time spent before the injected crash and process startup. The
baseline has no persistent write, so the difference includes storage and
transactional effect overhead; this is not a like-for-like throughput
comparison. Timings depend on the filesystem and CPU, and the reference
does not demonstrate production scalability. The test suite separately
kills an actual subprocess mid-transaction.
