# Agent Execution Runtime

A dependency-free, CPU-friendly foundation for bounded AI-agent execution.
The policy proposes typed decisions; the runtime validates tool arguments,
enforces invocation budgets, records ordered events, and returns a terminal
outcome. The first milestone is a synchronous, in-memory reference implementation,
not a durable or secure production runtime.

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
wall-clock, memory, cost, or security limits. No persistence, sandbox, identity,
authorization, distributed execution or live model integration exists yet.
A successful terminal state means the policy supplied a nonempty final answer,
not that its factual correctness or task completion was independently evaluated.
