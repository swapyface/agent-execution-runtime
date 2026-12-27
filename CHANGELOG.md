# Changelog

## 1.0.0

- Authenticated local HTTP reference server: submit, inspect and resume
  durable runs with idempotency keys and server-side identity binding.
- Independent reviewer approval endpoints, metadata SSE with reconnect
  cursors, per-run telemetry and authenticated JSON/Prometheus metrics.
- Bounded HTTP threads, SSE slots and execution admission, health/readiness
  endpoints, explicit overload responses and exclusive local coordinator lock.
- Non-root Docker image with SQLite volume and CI container smoke.
- End-to-end HTTP tests, loopback performance benchmark and deployment guide.

## 0.8.0

Bounded admission, explicit overload handling, cancellation, load and CPU/heap
profiling, configurable regression thresholds and real subprocess crash matrix.

## 0.7.0

Timestamped execution events, metadata-only traces and metrics, workflow/worker
correlation, offline OTLP trace JSON and opt-in durable replay.

## 0.6.0

Durable local DAG scheduling, worker selection and controlled concurrency.

## 0.5.0

Application identity bindings, deny-by-default authorization, scoped tool
permissions and durable independent approvals.

## 0.4.0

Context budgeting, scoped memory, retrieval and deterministic lossy compression.

## 0.3.0

Typed tool registry, bounded POSIX subprocess adapter and MCP stdio integration.

## 0.2.0

SQLite checkpoints, effect ledger, transactional recovery and conservative
external-effect ambiguity handling.

## 0.1.0

Typed bounded agent loop, state transitions, events, tool argument validation
and deterministic offline demo.
