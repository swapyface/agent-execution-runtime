# Observability and replay (v0.7)

## Quick start

```python
from agent_runtime import (
    DurableRuntime, Finish, Tool, ToolCall,
    run_report, replay_run, verify_policy,
)

def policy(view):
    if view.observations:
        return Finish(view.observations[-1].payload_json)
    return ToolCall("double", {"x": 21})

rt = DurableRuntime("observe.sqlite", [Tool("double", {"x": int}, lambda x: x * 2)],
                    deployment_id="demo-v1", record_replay=True)
rid = rt.start("double", policy_id="demo-policy")
result = rt.resume(rid, policy, policy_id="demo-policy")

report = run_report(result)
print(report.metrics_json())
print(report.otlp_json())
tape = rt.export_replay(rid)  # trusted caller only; sensitive
assert replay_run(tape) == result
assert verify_policy(tape, policy) == ()
```

For a DAG run, call `workflow_report(scheduler, workflow_id)`. It loads
the scheduler snapshot and reads child runs from their configured worker
databases; no policy or tool is called. Workflow -> node -> run -> policy/tool
spans use stable hash-derived IDs. Node names and raw run IDs are not used as
span names or metrics labels. This correlates work across local worker
runtimes, not across remote hosts or external services.

## Telemetry contract

- Event sequence remains the authoritative order. New events record UNIX
  nanoseconds; policy call elapsed duration uses a monotonic clock. Existing
  checkpoints without timestamps remain readable (no schema migration).
- Run, workflow, queue, tool and node durations use persisted wall-clock
  endpoints; queue duration includes dependency waiting. Node duration includes
  pauses and recovery from the first scheduling intent to final disposition.
  Invalid/reversed endpoints are excluded. A clock jump can still distort timing.
- Counts include run status, policy calls, committed tool starts/outcomes
  (success, failure, rejection and ambiguity), node state and workflow state.
  Absent count keys mean zero. Duration summaries include count, sum, min, max,
  nearest-rank p95 in milliseconds. These are per-report snapshots, not
  monotonic process-wide counters, and should not be blindly summed across
  overlapping reports.
- Trace JSON follows the OTLP resourceSpans/scopeSpans/spans envelope, with
  hex trace/span IDs and nanosecond timestamps serialized as decimal strings.
  Use the returned JSON for offline ingestion with an appropriate collector
  adapter. No HTTP exporter, SDK, collector, network transmission, W3C
  propagation or live collector conformance test is included.
  [OTLP specification](https://opentelemetry.io/docs/specs/otlp/).
- Open/legacy runs contribute counts but incomplete span trees are omitted.
  The omitted_spans counter records skipped exports, not all possible
  unobserved work. An aborted transaction removes its uncommitted telemetry;
  external ambiguity is recorded as a count, not an invented execution span.
- The workflow snapshot and child checkpoints are read separately, so live
  reports are best-effort. Export terminal workflows for stable correlations.

## Replay and trust boundary

Replay recording is disabled by default. Enabling it changes the durable
configuration fingerprint; start new runs in that configuration rather than
trying to resume old runs with a mismatched configuration. Decisions are
captured in the same SQLite transaction as their checkpoint. A tape includes
the task, tool list, step budget, normalized policy decisions, observations,
events and outcome. Non-JSON arguments/invalid actions are normalized to
markers, not serialized as arbitrary Python objects. Only terminal run tapes
can be exported through the matching runtime configuration.

`replay_run` validates schema, content digest and basic structural consistency
and reconstructs the committed result without executing anything.
`verify_policy` optionally executes a supplied trusted **pure** policy with
recorded views and returns divergent step numbers. This is not deterministic
model generation, side-effect replay, scheduler replay or a proof of
correctness. The SHA-256 digest detects accidental corruption, not a malicious
author who can recompute it. Never treat a tape as authorization.

Telemetry excludes task, answer, arguments, results, principal identities,
tool names, approval IDs, raw event details and exception content; hashed
identifiers are correlation identifiers, not anonymization. Replay tapes and
database snapshots can contain secrets and personal information. Keep them
private under application-controlled access, retention and encryption; do not
upload them to telemetry collectors. No retention/rotation or tape encryption
is implemented here.

## Benchmark

```sh
python benchmarks/telemetry_bench.py --iterations 100
```

Paired local SQLite runs with one deterministic tool and two policy calls;
the baseline already includes event timestamps. The recording comparison
isolates additional replay recording, not total instrumentation overhead.
Two warmup iterations; alternated order; perf-counter measurements.
The telemetry measure includes both JSON serializations, while replay
includes database read, tape encoding/decoding and reconstruction. The
[reference JSON](../benchmarks/telemetry-reference.json) records the
actual environment, medians, p95, byte sizes and verified replay count.
This microbenchmark is not a production throughput or distributed load test.
