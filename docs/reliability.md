# Load, backpressure and reliability (v0.8)

## Admission boundary

```mermaid
flowchart LR
    A[Trusted application] --> B{Capacity available?}
    B -->|Yes| C[Bounded FIFO pending work]
    B -->|No| D[OverloadedError]
    C --> E[Fixed worker threads]
    E --> F[Runtime or scheduler]
    F --> G[Future outcome]
    E --> H[Admission metrics]
```

```python
from agent_runtime import AgentRuntime, BoundedExecutor, Finish, OverloadedError

runtime = AgentRuntime([])
def policy(view):
    return Finish("done")

with BoundedExecutor(max_workers=4, max_queue=8) as executor:
    try:
        future = executor.submit(runtime.run, "task", policy)
    except OverloadedError:
        # Caller can reject, or retry later with bounded backoff.
        # Never silently bypass admission or automatically retry an effect.
        raise
    print(future.result())
    print(executor.metrics())
```

Submission is immediate: no unbounded waitlist and no implicit retry. Capacity
is **accepted outstanding jobs** = max_workers + max_queue, not the number of
bytes retained or the transient queue depth (idle-worker reservations may be
waiting to start). When all workers are active, at most max_queue jobs wait.
Pending work is FIFO by actual submission order. Cancellation removes the
job from the queue rather than leaving unbounded cancelled placeholders;
running jobs cannot be cancelled. Shutdown rejects new work and drains or
cancels queued work. Use the context manager or explicit shutdown. A caller
must not block a worker on a nested submission to the same saturated pool.
Callables and Future callbacks are trusted Python; a hung function can
occupy a slot indefinitely. No forced thread interruption is attempted.

Admission snapshots track accepted, rejected (overload and closed separately),
started, completed, failed (callable exception), cancelled, active, pending,
peak activity/outstanding and total/max queue wait. The conservation laws are:

- accepted = completed + failed + cancelled + active + pending
- started = completed + failed + active
- peak active <= max_workers; peak outstanding <= capacity

A returned failed RunResult is a completed callable, not an admission failure:
use runtime telemetry for domain status. The counters are process-local,
not a durable queue or a cross-process quota. Applications must enforce
request size, deadlines, tenant fairness and external-resource limits separately.

## Load experiment

The [reference results](../benchmarks/load-reference.json) use five cases,
200 measured runs each, worker counts 1/4/8, shared vs sharded SQLite files,
one transactional tool call and two deterministic policy calls. Each case
warms each database once. A closed-loop driver maintains at most twice the
worker count outstanding, measuring latency from submission to task completion
(including queue wait). Throughput is completed runs divided by measured
wall time. There is no model, simulated sleep, network, or open-loop arrival
rate. Every effect is verified in the database by count and sum; keys are
unique. Separate files are not a distributed database and change locality.

Controlled burst: 100 immediate offers behind a held gate, four workers plus
four extra slots. Exactly eight are admitted and 92 rejected. Releasing
the gate drains work; a post-overload probe verifies renewed admission.

A separate synchronous profile captures cProfile top cumulative function
times. A distinct tracemalloc run captures Python-traced heap peak; Linux
resource.getrusage reports process-wide high-water RSS, including earlier
load tests, not per-case memory. CPU seconds are measured per load case.
Main database file size excludes WAL and temporary files. These measurements
are diagnostic, not proofs of memory bounds.

The reference demonstrates that concurrency is not automatically a speedup:
for this tiny SQLite workload, lock contention, storage serialization and
Python scheduling affect tail latency and throughput. Do not infer production
SLOs, percentile stability or optimal worker counts from one host/run.

For reproducible local regression gates, run on comparable hardware with
operator-selected thresholds:

```bash
python benchmarks/load_bench.py --jobs 200 --workers 1 4 8 --profile-runs 30
python benchmarks/load_bench.py --jobs 200 --workers 4 --min-throughput 50 --max-p99-ms 500
```

Thresholds are illustrative, applied to every requested case, and produce a
nonzero exit on a breach. CI verifies conservation, effect counts, overload
recovery, and completion using small workloads; it does not enforce arbitrary
wall-clock baselines on variable hosted runners.

## Fault experiment

The [fault matrix](../benchmarks/fault-reference.json) runs separate child
processes, deliberately exiting via os._exit(73) at the existing durable
fault hooks. Each case uses a new temporary database. The transactional
tool uses a SQLite insert with a unique operation key; the simulated external
tool appends to a local file and fsyncs outside the runtime transaction.
The parent reopens the database, resumes, verifies ledger and effect counts,
repeats resume to check stable outcome, checks replay equality and runs
SQLite integrity_check.

| Crash boundary | Transactional | External |
|---|---|---|
| Before checkpoint commit | Retry safely | No committed intent; retry |
| After intent commit | Retry safely | Fail closed; no dispatch |
| After tool, before commit | Roll back and retry | Fail closed; effect may exist |
| After effect commit | Resume without redispatch | Resume without redispatch |

The 40 reference crashes (5 per case) verify no duplicate observed effects;
ambiguous external intents are explicitly failed, not automatically retried.
Recovery latency includes reopening and resuming to terminal state, excluding
the initial process launch and interruption. This tests abrupt application
process failure, not machine power loss, disk corruption, network partitions,
or failures of a real external API. It does not establish exactly-once
delivery for external effects.

No paid services, credentials, public releases or external collectors are
used. The upcoming serving API must apply the admission boundary and define
a client overload response; v0.8 does not yet implement an HTTP server.
