"""Dependency-free, metadata-only telemetry and offline OTLP/JSON trace export."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import hashlib
import json

from .core import RunResult, RunStatus, _json

_OUTCOMES = {"tool_finished", "tool_failed", "tool_rejected", "tool_ambiguous"}
_TERMINAL = {"succeeded", "failed", "exhausted", "skipped"}


def _id(*parts, size=16):
    value = hashlib.sha256(_json(parts).encode()).hexdigest()[:size]
    return value if int(value, 16) else "1" + value[1:]


def _valid(start, end):
    return type(start) is int and type(end) is int and 0 < start <= end


def _attribute(key, value):
    return {"key": key, "value": {"stringValue": value}}


@dataclass(frozen=True)
class TelemetryReport:
    metrics: dict
    traces: dict

    def metrics_json(self):
        return json.dumps(self.metrics, sort_keys=True, allow_nan=False)

    def otlp_json(self):
        return json.dumps(self.traces, sort_keys=True, allow_nan=False)


class _Builder:
    def __init__(self, trace_id):
        self.trace_id = trace_id
        self.spans = []
        self.counts = Counter()
        self.durations = {}
        self.omitted = 0

    def duration(self, name, start, end):
        if _valid(start, end):
            self.durations.setdefault(name, []).append(end - start)

    def span(self, name, sid, parent, start, end, status):
        if not _valid(start, end):
            self.omitted += 1
            return False
        span = {"traceId": self.trace_id, "spanId": sid, "name": name,
                "kind": 1, "startTimeUnixNano": str(start), "endTimeUnixNano": str(end),
                "status": {"code": 2 if status in {"failed", "exhausted", "error"} else
                           1 if status == "succeeded" else 0},
                "attributes": [_attribute("agent.status", status)]}
        if parent:
            span["parentSpanId"] = parent
        self.spans.append(span)
        self.duration(name, start, end)
        return True

    def run(self, result: RunResult, parent=None):
        sid = _id("run", result.run_id)
        status = result.status.value
        self.counts["runs"] += 1
        self.counts["run." + status] += 1
        self.counts["policy.calls"] += sum(e.kind == "policy_called" for e in result.events)
        self.counts["events"] += len(result.events)
        start = next((e.timestamp_ns for e in result.events if e.kind == "run_started"), None)
        end = next((e.timestamp_ns for e in reversed(result.events) if e.kind == "run_closed"), None)
        rooted = self.span("agent.run", sid, parent, start, end, status)
        # Open or legacy runs contribute counts but no dangling child spans.
        tool_starts = {}
        for event in result.events:
            if event.kind == "policy_called":
                duration = event.duration_ns
                if type(duration) is int and duration >= 0 and type(event.timestamp_ns) is int:
                    if rooted:
                        self.span("agent.policy", _id(sid, event.sequence), sid, event.timestamp_ns,
                                  event.timestamp_ns + duration, "recorded")
                    else:
                        self.durations.setdefault("agent.policy", []).append(duration)
            elif event.kind == "tool_started":
                self.counts["tool.started"] += 1
                tool_starts[event.step] = event
            elif event.kind in _OUTCOMES:
                self.counts["tool." + event.kind.removeprefix("tool_")] += 1
                begun = tool_starts.pop(event.step, None)
                if begun is not None:
                    if rooted:
                        self.span("agent.tool", _id(sid, begun.sequence), sid, begun.timestamp_ns,
                                  event.timestamp_ns,
                                  "succeeded" if event.kind == "tool_finished" else "error")
                    else:
                        self.duration("agent.tool", begun.timestamp_ns, event.timestamp_ns)
        return rooted

    def report(self):
        # Snapshot aggregates (not cumulative process counters). Nanosecond
        # samples are summarized in milliseconds, with nearest-rank p95.
        durations = {}
        for name, values in self.durations.items():
            ordered = sorted(values)
            durations[name] = {"count": len(values), "sum_ms": sum(values)/1e6,
                               "min_ms": ordered[0]/1e6, "max_ms": ordered[-1]/1e6,
                               "p95_ms": ordered[(95*len(ordered)+99)//100-1]/1e6}
        metrics = {"schema": 1, "counts": dict(sorted(self.counts.items())),
                   "durations": durations, "omitted_spans": self.omitted}
        traces = {"resourceSpans": [{"resource": {"attributes": [
            _attribute("service.name", "agent-execution-runtime")]},
            "scopeSpans": [{"scope": {"name": "agent_runtime", "version": "0.7.0"},
                            "spans": self.spans}]}]}
        return TelemetryReport(metrics, traces)


def run_report(result: RunResult) -> TelemetryReport:
    """Isolated run trace; no task, arguments, answers, names or output content."""
    builder = _Builder(_id("run", result.run_id, size=32))
    builder.run(result)
    return builder.report()


def workflow_report(scheduler, workflow_id: str) -> TelemetryReport:
    """Correlate locally scheduled children in one trace across worker runtimes."""
    status, nodes = scheduler.telemetry_inputs(workflow_id)
    builder = _Builder(_id("workflow", workflow_id, size=32))
    builder.counts["workflows"] = 1
    builder.counts["workflow." + status] = 1
    wid = _id("workflow", workflow_id)
    created = [t["created_ns"] for _, _, t, _ in nodes]
    finished = [t["finished_ns"] for _, _, t, _ in nodes]
    start = min(created) if created and all(type(x) is int for x in created) else None
    end = max(finished) if status in _TERMINAL and all(type(x) is int for x in finished) else None
    rooted = builder.span("agent.workflow", wid, None, start, end, status)
    for key, node_status, times, child in nodes:
        builder.counts["nodes"] += 1
        builder.counts["node." + node_status] += 1
        sid = _id(wid, key)
        if node_status in _TERMINAL:
            builder.duration("agent.queue", times["created_ns"], times["scheduled_ns"])
        node_rooted = rooted and builder.span("agent.node", sid, wid, times["scheduled_ns"] or
                                              times["finished_ns"], times["finished_ns"], node_status)
        if child is not None:
            # Don't emit dangling spans if scheduler timestamps are unavailable.
            if node_rooted:
                builder.run(child, sid)
            else:
                before = len(builder.spans)
                builder.run(child)
                builder.omitted += len(builder.spans) - before
                del builder.spans[before:]
    return builder.report()
