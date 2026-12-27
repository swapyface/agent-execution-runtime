# Agent Execution Runtime

[![CI](https://github.com/swapyface/agent-execution-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/swapyface/agent-execution-runtime/actions/workflows/ci.yml)

A dependency-free, CPU-friendly reference runtime for bounded AI-agent execution, durable workflows, tool policy enforcement, observability and authenticated local serving.
The policy proposes typed decisions; the runtime validates tool arguments,
enforces invocation budgets, records ordered events, and returns a terminal
outcome. The core is synchronous and in-memory; v0.2 adds an opt-in durable SQLite runtime.
The reference implementation is not a hardened production runtime.

## v1.0 at a glance

- Typed, budgeted agent execution and local durable recovery.
- Tool registry and MCP stdio adapter, scoped context/memory, authorization and approvals.
- Local DAG scheduling, correlated traces, offline replay, bounded admission and fault testing.
- Authenticated HTTP submission/status/resume, SSE, approval review, JSON/Prometheus monitoring, Docker.

See the [serving guide](docs/serving.md), [architecture](docs/architecture.md), [reliability guide](docs/reliability.md) and [benchmark index](#benchmark-index).

## Quick start

Requires Python 3.11+.

```bash
python -m pip install -e .
agent-runtime-demo
python -m unittest discover -s tests -v
```

The demo uses a deterministic policy and a local arithmetic tool; it does not
invoke a model API or make network requests.

## Architecture

![Agent execution runtime — system overview](docs/architecture.svg)

The serving reference exposes deterministic local operations. BoundedExecutor limits admitted work. The durable loop owns state, typed policy choices, effect bookkeeping and reauthorization before dispatch; approval waits pause execution. The DAG scheduler is a separate optional caller. Subprocess and MCP stdio boundaries are not hardened sandboxes; telemetry omits payloads while opt-in replay tapes are sensitive.

```mermaid
flowchart TD
    A[Task] --> B[Runtime initializes state]
    B --> C[Policy sees immutable observations]
    C --> D{Decision}
    D -->|Finish| E[Succeeded]
    D -->|ToolCall| F[Validate name, shape, budget]
    F -->|Valid| G[Invoke registered handler]
    F -->|Rejected| H[Typed error observation]
    G --> I[Validate result]
    I --> H
    H --> C
    C -->|Budget exceeded| J[Exhausted]
    D -->|Invalid or policy error| K[Failed]
```

## v0.1 scope

- Typed tool calls and final answers.
- Explicit terminal states and independent run IDs.
- Exact argument shape/type checks with no implicit coercion.
- Bounded policy steps, tool attempts, and retained tool result size.
- Recoverable tool errors; generic exception codes.
- Ordered event log with no tool arguments or raw exception text.
- Deterministic offline demo and Python 3.11/3.12 CI configuration.

See [architecture and constraints](docs/architecture.md) and [roadmap](docs/roadmap.md).

**Limitations:** policy and tool handlers are trusted in-process Python code;
they can block, consume resources or produce side effects before a result is
validated. Budgets are invocation-count and retained-output limits, not
wall-clock, memory, cost, or security limits. The original AgentRuntime has no persistence; DurableRuntime adds local SQLite
checkpoints. No adversarial sandbox, identity provider, distributed execution or live
model integration exists yet. v0.3 adds a bounded POSIX subprocess boundary;
v0.5 adds opt-in tool authorization using application-supplied identities.
A successful terminal state means the policy supplied a nonempty final answer,
not that its factual correctness or task completion was independently evaluated.

## v0.2 — Durable execution

The optional SQLite runtime persists execution checkpoints and a per-action
effect ledger. Transactional tools can commit local database effects and
their results atomically. Ordinary external tools with uncertain outcomes
fail closed and are never automatically redelivered. This is local durability,
not a distributed exactly-once guarantee.

Read the [durability design and runnable example](docs/durability.md).
Run the measured recovery benchmark:

```bash
python benchmarks/durable_bench.py --iterations 100
```

The [reference results](benchmarks/durable-reference.json) report latency,
recovery count and committed effect verification. No paid API or model
download is required.


## v0.3 — Registry, MCP and process execution

Versioned explicit tool selections, bounded POSIX subprocess execution, and a
limited MCP 2025-03-26 stdio adapter with allowlisted tools and schema pinning.
Commands are provisioned by the operator; the subprocess boundary does not
protect the host from malicious executable code. See [tool execution and
interoperability](docs/tools.md) and [measured reference results](benchmarks/tools-reference.json).

```bash
python benchmarks/tools_bench.py --iterations 50
```


## v0.4 — Context engineering and scoped memory

ContextAssembler packs mandatory instructions and execution metadata, recent
observations and scoped SQLite BM25 memory into a bounded JSON prompt. It
supports caller-supplied token counters, output/framing reserves, deterministic
lossy clipping with provenance, and an explicit ContextPolicy adapter. The
default benchmark counts UTF-8 bytes rather than model tokens.

See [context architecture and constraints](docs/context.md) and
[measured reference results](benchmarks/context-reference.json).

```bash
python benchmarks/context_bench.py --iterations 100
```


## v0.5 — Authorization and durable approvals

The opt-in guarded DurableRuntime binds an application-supplied principal to
deny-by-default tool rules, argument constraints and durable one-time approval
requests. Reauthorization occurs before dispatch. It is an application
authorization reference, not an identity provider, sandbox or general
prompt-injection detector. Unguarded paths remain available for trusted examples.

See [policy enforcement, trust model and approval example](docs/security.md)
and [reference benchmark](benchmarks/security-reference.json).


## v0.6 — Multi-agent orchestration

The local durable DAG scheduler validates operator-defined worker assignments,
executes independent nodes concurrently and joins dependency outputs. Stable
child IDs support restart without creating replacement child executions;
failure propagation, approval waiting and per-workflow worker limits are
explicit. This is local threaded orchestration, not distributed execution.

See [orchestration architecture and recovery](docs/orchestration.md) and
[reference benchmark](benchmarks/orchestration-reference.json).

## v0.7 — Observability and deterministic replay

Timestamped runtime events, policy latency, metadata-only execution metrics,
correlated workflow/node/child-run spans, and offline OTLP/JSON trace export.
Opt-in durable replay records committed policy decisions and observations,
reconstructs terminal results without invoking tools, and can compare a trusted
pure policy against recorded inputs. Replay tapes are sensitive; telemetry
exports deliberately omit payloads.

See [observability and replay](docs/observability.md) for examples, schema,
privacy boundaries and limitations. Run the offline benchmark:

```bash
python benchmarks/telemetry_bench.py --iterations 100
```

[Measured benchmark results](benchmarks/telemetry-reference.json) include
recording overhead, export latency, serialized sizes and replay verification.
No network collector, paid API or model is required.

## v0.8 — Load, backpressure and reliability

BoundedExecutor provides process-local nonblocking admission with a fixed
worker count, bounded outstanding work, explicit overload rejection,
cancellable queued work, graceful shutdown and accounting metrics. Wrap
trusted runtime/scheduler calls at an application admission boundary.

The load benchmark compares shared and separate SQLite databases across worker
counts, records throughput and P50/P95/P99 end-to-end latency, measures CPU/heap
and profiles synchronous execution. A crash matrix terminates child processes
at four durable commit boundaries for both transactional and external effects.

See [reliability architecture and benchmark interpretation](docs/reliability.md),
[load reference results](benchmarks/load-reference.json) and
[fault reference results](benchmarks/fault-reference.json).

```bash
python benchmarks/load_bench.py --jobs 200 --workers 1 4 8 --profile-runs 30
python benchmarks/fault_bench.py --iterations 5
```


## v1.0 — Serving and deployment

Start the local API with fresh operator credentials (see the [serving guide](docs/serving.md)
for generation, roles, endpoint contract, examples and limitations).

```bash
agent-runtime-serve --database runtime.sqlite
```

The API uses the same durable runtime, security rules, bounded admission and
telemetry components as the library. It exposes only deterministic reference
operations, not a live LLM, arbitrary tool execution, remote workflow service
or hardened internet-facing multi-tenant server. The Docker image runs as
a non-root user and persists SQLite in a volume.

## Benchmark index

| Area | Reproducible reference |
|---|---|
| Durability | [durable](benchmarks/durable-reference.json) |
| Tools | [tools](benchmarks/tools-reference.json) |
| Context | [context](benchmarks/context-reference.json) |
| Security | [security](benchmarks/security-reference.json) |
| Orchestration | [orchestration](benchmarks/orchestration-reference.json) |
| Telemetry and replay | [telemetry](benchmarks/telemetry-reference.json) |
| Load and profiling | [load](benchmarks/load-reference.json) |
| Process fault matrix | [fault](benchmarks/fault-reference.json) |
| HTTP serving | [serving](benchmarks/serving-reference.json) |

All workloads are offline or loopback, with no paid model APIs. Machine-specific
reference results are not performance guarantees. CI runs tests and benchmark
smokes on Python 3.11 and 3.12 and builds/smoke-tests the Docker image.

## Benchmark visualization and demonstration

![Measured benchmark chart](docs/benchmark-chart.svg)

Source: [benchmarks/serving-reference.json](benchmarks/serving-reference.json). 100 runs per case; loopback SQLite workload, lower is better.

[Watch the short demonstration / benchmark walkthrough](docs/demo.mp4). See [demonstration notes](docs/demo.md) for reproduction and scope.

[Security policy](SECURITY.md) · [Contributing](CONTRIBUTING.md)
