# Tool registry and execution boundaries (v0.3)

ToolRegistry freezes named registrations with operator-controlled origin/version
metadata. It exposes only an explicit selection of names and rejects duplicates
or unknown names. Its stable metadata fingerprint can be used as part of a
DurableRuntime deployment ID; it is **not** a hash of executable code, command
arguments, or environment. Change deployment IDs when executable behavior
changes. The in-memory runtime accepts ordinary Tool instances; transactional
tools require DurableRuntime.

## Isolated local process

```python
import sys
from agent_runtime import AgentRuntime, Finish, ProcessSpec, ToolCall, isolated_tool
tool = isolated_tool("inc", {"x": int}, ProcessSpec((
    sys.executable, "-c",
    "import json,sys; print(json.dumps(json.load(sys.stdin)['x']+1))"
)))
runtime = AgentRuntime([tool])
result = runtime.run("increment", lambda v:
    ToolCall("inc", {"x": 41}) if not v.observations else Finish(v.observations[-1].payload_json))
assert result.answer == "42"
```

The command is operator-configured, starts with an absolute executable, and
never incorporates model arguments into command-line text. Each call receives
one JSON line on stdin, then EOF, and returns its first newline-terminated JSON
value. The parent enforces a byte limit, read/write deadline, and closes the
process group after success or failure. The command gets a new temporary working
directory and an explicitly constructed environment rather than inheriting
the parent's credentials. Stderr is dropped. The runtime's tool result byte
limit also applies. Errors become generic tool observations.

**Trust model:** this POSIX subprocess boundary is not a sandbox for malicious
code. A child can use its OS account's filesystem and network privileges,
allocate memory, fork, escape its process group, and perform external side
effects. The timeout bounds IPC waits, not launch or cleanup; the implementation
does not impose cgroups, namespaces, syscall filters, filesystem policy, or
network egress controls. Trusted command provisioning is required.

## MCP stdio adapter

The narrow client pins MCP 2025-03-26 and uses newline-delimited JSON-RPC,
initialization and capability negotiation, paginated tool discovery and
synchronous tool calls. The selected tools must have required scalar object
properties only: strings, integers, booleans and floating-point numbers (a
restricted subset of JSON Schema number). Extra arguments are rejected even
when a schema omits additionalProperties. Unsupported constraints, optional
arguments, nested schemas, refs and non-text results are rejected rather than
silently misinterpreted. Server annotations/descriptions do not grant authority.
The operator must name each allowed tool explicitly. Each invocation reopens
the server and checks the selected input schema before dispatch; dynamic
list-change notifications fail closed. No tool call is retried automatically.

```mermaid
flowchart LR
    P[Agent policy] --> R[Selected registry]
    R --> V[Validate typed arguments]
    V --> C[Bounded subprocess channel]
    C --> M[MCP initialize and list]
    M --> S{Pinned schema matches}
    S -->|Yes| T[Call selected tool]
    S -->|No| E[Fail closed]
    T --> O[Bounded text result]
```

A single request has a shared write/read deadline, bounded individual messages,
at most 32 received messages and eight discovery pages (128 descriptors).
Server requests are answered with method-not-supported; no roots, sampling,
resources, or client credentials are supplied. The adapter is not a complete
MCP implementation: no HTTP, batches, streaming, server-initiated capabilities,
media, full schema validation, modern protocol negotiation, or persistent
sessions. A compatible server must be explicitly provisioned locally.

Official sources for the **pinned** protocol:
- [Stdio transport](https://modelcontextprotocol.io/specification/2025-03-26/basic/transports)
- [Lifecycle](https://modelcontextprotocol.io/specification/2025-03-26/basic/lifecycle)
- [Tools](https://modelcontextprotocol.io/specification/2025-03-26/server/tools)

## Interoperability and benchmarks

The default tests use an independent local protocol fixture: initialize,
pagination, calls, invalid version/ID, schema drift, remote errors, changed
catalog, process timeout, output/input bounds, environment filtering and
process-group cleanup. The durable integration classifies MCP/isolated tools as
external effects, preserving the v0.2 conservative ambiguity behavior.

An optional official Python SDK smoke test was run with MCP SDK 1.29.0 in the
development environment. It discovered and invoked an increment tool via
FastMCP. Reproduce with an environment containing that SDK:

```bash
python -m pip install -e .
python examples/mcp_sdk_demo.py
python benchmarks/tools_bench.py --iterations 50
```

The dependency-free CI uses the protocol fixture, not the optional SDK.
The [reference timings](../benchmarks/tools-reference.json) compare direct
in-process invocation, a new subprocess per call, and a fresh MCP session
including initialization, paginated rediscovery and invocation. Each path
returns the same result. This small synthetic benchmark highlights process
startup costs, not remote server performance or a production SLO.
