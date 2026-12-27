# v1.0 — Authenticated serving reference

This is a dependency-free, single-host HTTP reference server over the durable
runtime, not a hardened Internet-facing service. The included policy supports
two deterministic operations without an LLM or network calls. It exercises
the same execution, authorization, approval, telemetry and backpressure
components used in the library.

## Local quick start

Install Python 3.11+ and the package, then generate **fresh** disposable
credentials. Keep them out of source control and terminal logs.

```bash
python -m pip install -e .
export AGENT_RUNTIME_AUTH="$(python -c 'import json,secrets; print(json.dumps([{"tenant":"demo","subject":s,"roles":[r],"token":secrets.token_urlsafe(32)} for s,r in [("client","submitter"),("reviewer","reviewer"),("ops","monitor")]]))')"
agent-runtime-serve --database runtime.sqlite
```

The default bind is loopback port 8080. In another terminal with the **same**
credential environment run:

```bash
python examples/api_smoke.py --url http://127.0.0.1:8080
```

Use a secret manager or protected environment configuration in an actual
deployment. The server refuses missing or malformed credentials. Tokens
must be unique URL-safe strings of 32–256 characters; format validation
does not guarantee entropy, so generate random tokens. In-memory SHA-256
digests are compared with hmac.compare_digest. No tokens are written to
the runtime database or request logs. The process environment still contains
the configured tokens; protect it. Rotation requires restarting the server.

## Architecture

```mermaid
flowchart TD
  C[HTTP client] --> H[Bounded HTTP connections]
  H --> A[Bearer authentication and role checks]
  A --> O[Durable owner binding]
  O --> Q[Bounded executor]
  Q --> R[Durable agent runtime]
  R --> P{Tool permission}
  P -->|Allowed| T[Transactional tool]
  P -->|Approval required| W[Checkpoint waits]
  V[Authenticated independent reviewer] --> W
  W -->|Owner resumes| R
  R --> D[(SQLite WAL)]
  T --> D
  D --> S[Metadata SSE and run status]
  D --> E[OTLP JSON and execution metrics]
  Q --> M[Process monitoring]
```

The owner is bound by the security configuration fingerprint, atomically
persisted in the durable run record. The server maps it to configured
principals and checks ownership on each request. A POSIX advisory lock
prevents two API coordinators from opening the same database. Application
code must not bypass this server and run another coordinator against its
database. Credential rotation with the same tenant, subject and roles
preserves ownership. Removing a principal or changing its roles can make
old runs inaccessible until the matching configuration is restored.

## API contract

All paths except health/readiness require `Authorization: Bearer TOKEN`.
No identity, policy, tool name or reviewer principal is accepted from the client.

| Method | Path | Role / access | Response |
|---|---|---|---|
| GET | /healthz | Public | 200 liveness |
| GET | /readyz | Public | 200/503 database-read readiness |
| POST | /v1/runs | Submitter | 202 with run_id and Location |
| GET | /v1/runs/{id} | Run owner | State, answer, error code, event count, active flag |
| POST | /v1/runs/{id}/resume | Run owner | 202, no body required |
| GET | /v1/runs/{id}/events | Run owner | text/event-stream |
| GET | /v1/runs/{id}/telemetry | Run owner | Metadata-only metrics and OTLP trace JSON |
| GET | /v1/runs/{id}/approval | Owner or authorized reviewer | Pending request, exact arguments, digest, expiry, state |
| POST | /v1/runs/{id}/approval | Independent authorized reviewer | 200 reviewed |
| GET | /metrics | Monitor | JSON process-level counters and admission metrics |
| GET | /metrics/prometheus | Monitor | Prometheus text exposition |

A monitor sees global aggregate metrics without per-run identifiers. The
service deliberately exposes no arbitrary tool execution, raw replay tapes,
database access, credential management, or workflow/DAG endpoints.

Submit with JSON `{"operation":"double","value":21}` or
`{"operation":"credit","value":21}` (integer 0–1000). Double returns
the stringified result; credit writes a local transactional ledger entry
only after approval. Accepted status means a durable checkpoint was
created, not that the operation succeeded. A job is admitted before creating
that checkpoint; overload does not create an orphan. Optional
`Idempotency-Key` (1–128 URL-safe letters/digits or ._:-) binds the same
principal, key and exact task to one durable run. Reusing the key with a
different task returns 409. Repeating the same key fetches the existing ID;
it does not resume an interrupted run. Keys are scoped to identity and
persist for the life of the database. Without a key, retrying a lost response
can create a new run. Keep the key private if sensitive; never use tokens as keys.

An approval request contains `approval_id`, `digest`, `arguments`,
`expires`, `tool` and `state`. The reviewer posts only
`{"approval_id":"...","digest":"...","approve":true}` (or false).
An independent reviewer in the same tenant must approve exactly those
arguments, before expiry. Review does not implicitly resume. The owner must
POST resume, which can return overload; retry resume with bounded backoff.
Denied or expired approval fails closed. Duplicate review or digest mismatch
returns 409. Self-review, cross-tenant access and unauthorized run lookup
return 404; missing/invalid token returns 401. Wrong role for submission
or monitoring returns 403. Invalid requests return 400/413/415.
Overload returns 503 and Retry-After: 1; HTTP connection saturation may
return an empty 503 response. Unexpected internal failures are returned
as generic 500 without exception details.

A run can remain in running status after an interruption. If active=false,
the owner can resume it explicitly; durable transactional recovery semantics
apply. The queue is process-local and not automatically reconstructed after
restart. Review and resume are separate durable transitions.

## Server-sent events

SSE returns committed execution metadata only, excluding event details,
task, arguments, tool outputs and answers. Example:

```text
id: 0
event: execution
data: {"sequence":0,"kind":"run_started","step":0,"timestamp_ns":123,"duration_ns":null}
```

Each connection sends current events and periodic status events, polls until
terminal/approval waiting or a 10-second connection lifetime, then closes.
Resume with Last-Event-ID or ?after=SEQUENCE (not both). Reconnect using an
authenticated HTTP streaming client; deduplicate by sequence. A paused
run's stream closes, and the client can reconnect after review/resume.
The stream emits committed snapshots, not model token deltas or uncommitted
tool progress. No cross-host propagation or remote collector is configured.

## Docker

```bash
docker build -t agent-execution-runtime:1.0 .
docker volume create agent-runtime-data
docker run --rm -p 127.0.0.1:8080:8080 \
  -e AGENT_RUNTIME_AUTH -v agent-runtime-data:/data \
  agent-execution-runtime:1.0
```

The image runs as UID/GID 10001, persists the SQLite database in /data, and
includes a readiness healthcheck. For bind mounts, provision directory
ownership for that UID. A named volume first initialized from this image
inherits the directory ownership. Stop the container gracefully to drain
active API execution; forced termination relies on durable recovery.
CI builds the image and runs the authenticated credit/approval, status,
streaming and monitoring smoke client.

## Monitoring and benchmark

Admission counters and bounded HTTP thread counts are process-local.
HTTP response counts include rejected requests; execution outcomes count
resume completions (including approval pauses), not unique terminal runs.
Each run telemetry report aggregates persisted events. Prometheus exposition
uses low-cardinality status labels and no tenant/user IDs. No metrics backend
or dashboard is bundled.

```bash
python benchmarks/serving_bench.py --iterations 100 --clients 1 4 8
```

The [reference benchmark](../benchmarks/serving-reference.json) uses
loopback HTTP, four execution worker slots, 100 runs per client concurrency
case plus three warmups, and status polling every 10 ms. It measures POST
acknowledgement and observed completion latency including polling, not LLM
latency. It verifies each result. The SQLite writer and HTTP polling contend;
adding clients can decrease throughput/increase tail latency. The measured
numbers are not production SLOs.

## Deployment boundaries and threat model

- Static operator-issued bearer credentials and role/tenant checks are not
  an IdP, OAuth/OIDC integration, MFA, or a general multi-tenant isolation
  guarantee. The reviewer token represents an authenticated reviewer
  identity, not cryptographic proof that a human physically clicked.
- No TLS in the reference HTTP server. Bind to loopback or place behind a
  trusted authenticated TLS reverse proxy with rate, header, request-size,
  total deadline and connection limits. The stdlib HTTP server is not
  intended as a hardened edge server. It bounds request bodies, connection
  threads, concurrent SSE streams and execution admission, but socket
  inactivity limits alone do not mitigate sustained slow requests.
- The demo accepts only typed operator-defined operations; no arbitrary
  model-generated code, external APIs, MCP server deployment or user-defined
  policy code is served. The library supports trusted application extension.
- All state is in local SQLite with application file permissions. No
  encryption-at-rest, automated retention, cross-host coordination, durable
  queue, distributed high availability, global quotas, or automated key
  rotation is provided. Reviewers must receive run IDs from the application;
  there is no queue of all pending approvals. Monitor credentials are
  intentionally global. Do not use real customer or secret data in the demo.
- The HTTP API intentionally does not expose the library's replay tapes or
  workflow scheduling surface. The underlying library features remain
  independently tested and documented.
