"""Offline playback of committed decisions and observations (not re-execution)."""
from dataclasses import asdict
from collections.abc import Mapping
import hashlib
import hmac
import json

from .core import Event, Finish, RunResult, RunStatus, ToolCall, ToolResult, View, _json

_TERMINAL = {RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.EXHAUSTED}
_OUTCOMES = {"tool_finished", "tool_failed", "tool_rejected", "tool_ambiguous"}


def decision_record(action):
    """Normalize a policy decision without changing invalid-action handling."""
    if isinstance(action, Finish):
        if isinstance(action.answer, str):
            return {"kind": "finish", "answer": action.answer}
        return {"kind": "invalid_finish"}
    if isinstance(action, ToolCall) and isinstance(action.name, str):
        if not isinstance(action.arguments, Mapping):
            return {"kind": "invalid_arguments", "name": action.name}
        try:
            args = json.loads(_json(dict(action.arguments)))
        except (TypeError, ValueError, OverflowError, RecursionError):
            return {"kind": "invalid_arguments", "name": action.name}
        return {"kind": "tool", "name": action.name, "arguments": args}
    return {"kind": "invalid_action"}


def _digest(payload):
    return hashlib.sha256(_json(payload).encode()).hexdigest()


def create_tape(result, task, max_steps, tools, decisions):
    if result.status not in _TERMINAL:
        raise ValueError("only terminal runs can be exported")
    payload = json.loads(_json({"schema": 1, "task": task, "max_steps": max_steps,
                                "tools": tools, "decisions": decisions,
                                "result": asdict(result)}))
    return {"payload": payload, "sha256": _digest(payload)}


def _decode(tape):
    try:
        p = tape["payload"]
        if not hmac.compare_digest(tape["sha256"], _digest(p)) or p["schema"] != 1:
            raise ValueError("invalid replay digest or schema")
        r = p["result"]
        events = tuple(Event(**e) for e in r["events"])
        obs = tuple(ToolResult(**o) for o in r["observations"])
        status = RunStatus(r["status"])
        if (status not in _TERMINAL or not events or events[0].kind != "run_started"
                or events[-1].kind != "run_closed" or events[-1].detail != status.value
                or [e.sequence for e in events] != list(range(len(events)))
                or [e.step for e in events] != sorted(e.step for e in events)
                or events[-1].step != r["steps"]
                or sum(e.kind in _OUTCOMES for e in events) != len(obs)
                or [e.step for e in events if e.kind == "policy_called"] != list(range(1, r["steps"]+1))
                or [d["step"] for d in p["decisions"]] != list(range(1, r["steps"]+1))
                or not 0 <= r["steps"] <= p["max_steps"]):
            raise ValueError("inconsistent replay")
        return p, RunResult(r["run_id"], status, r["steps"], r["answer"], r["error_code"], events, obs)
    except (KeyError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        raise ValueError("malformed replay tape") from exc


def replay_run(tape):
    """Return the committed outcome; no tool, policy or network calls."""
    return _decode(tape)[1]


def verify_policy(tape, policy):
    """Compare a trusted pure policy against recorded inputs; return divergent steps."""
    p, r = _decode(tape)
    observed, mismatches = [], []
    for e in r.events:
        if e.kind in _OUTCOMES:
            observed.append(r.observations[len(observed)])
        elif e.kind == "policy_called":
            view = View(p["task"], e.step, p["max_steps"] - e.step,
                        tuple(p["tools"]), tuple(observed))
            try:
                actual = decision_record(policy(view))
            except Exception:
                actual = {"kind": "policy_error"}
            if {"step": e.step, **actual} != p["decisions"][e.step - 1]:
                mismatches.append(e.step)
    return tuple(mismatches)
