# Execution model

![System overview](architecture.svg)

The serving reference exposes deterministic local operations. BoundedExecutor limits admitted work. The durable loop owns state, typed policy choices, effect bookkeeping and reauthorization before dispatch; approval waits pause execution. The DAG scheduler is a separate optional caller. Subprocess and MCP stdio boundaries are not hardened sandboxes; telemetry omits payloads while opt-in replay tapes are sensitive.

The runtime accepts a task and a policy callable. A policy receives a frozen
view of the current step, remaining steps, registered tool names, and prior
tool observations. It returns either a ToolCall or Finish. The runtime owns
the transition from running to one terminal state.

## Invariants

- Each run has its own ID, event sequence and observations.
- At most max_steps policy invocations and max_tool_calls proposed tool attempts.
- Unknown tools and malformed arguments consume the same attempt budget as
  valid tools; a valid Finish can still occur after the last allowed attempt.
- Only named, registered handlers are invoked by the runtime dispatcher.
- Exact types distinguish integers from booleans; arguments are copied via JSON.
- Exceptions from policies become terminal failures; handler exceptions are
  recoverable observations. No automatic side-effect retries occur.
- Results are serialized to JSON and checked against a retained byte limit.

## Trust boundary and trade-offs

This reference implementation trusts the policy and handlers as local Python
code. Registration controls dispatch, not process privileges. Handlers can
mutate external state or hang; resource isolation and deadlines are future
milestones. Invalid results are reported after execution, not rolled back.
The event stream excludes task, arguments, results and exception messages;
registered tool names remain visible, and observations contain raw result data.
The task, policy output, and serialized results are not encrypted. The v0.1 in-memory path has no durable checkpoint or replay guarantee.
The opt-in v0.2 path is described in [durability](durability.md).

Pure synchronous execution makes the state transitions easy to test before
introducing crash recovery or concurrency. A subsequent milestone must define
idempotency keys, transaction boundaries, and recovery of ambiguous tool outcomes.

The v0.3 [process and MCP layer](tools.md) provides an explicit registry,
bounded subprocess IPC and schema-pinned protocol calls, not an OS sandbox.

The v0.4 [context and memory layer](context.md) adds bounded JSON assembly,
explicit scoped retrieval and a policy adapter without changing tool dispatch.

The opt-in v0.5 [authorization layer](security.md) evaluates explicit roles and
argument rules before planning and dispatch, with durable approval pauses.

The v0.6 [orchestration layer](orchestration.md) schedules validated local DAGs
with stable durable child run IDs and bounded per-workflow thread concurrency.
