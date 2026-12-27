"""Execution boundaries: the policy proposes; the runtime validates and executes."""
from __future__ import annotations
import json
import time
from dataclasses import dataclass, replace
from enum import Enum
from types import MappingProxyType
from typing import Callable, Mapping, Protocol, TypeAlias
from uuid import uuid4

JsonScalar: TypeAlias = str | int | float | bool | None
JsonValue: TypeAlias = JsonScalar | list["JsonValue"] | dict[str, "JsonValue"]


def _json(value: object) -> str:
    return json.dumps(value, allow_nan=False, sort_keys=True, separators=(",", ":"))


class RunStatus(str, Enum):
    RUNNING = "running"
    WAITING_APPROVAL = "waiting_approval"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    EXHAUSTED = "exhausted"


@dataclass(frozen=True)
class ToolCall:
    name: str
    arguments: Mapping[str, JsonValue]


@dataclass(frozen=True)
class Finish:
    answer: str


Action: TypeAlias = ToolCall | Finish


@dataclass(frozen=True)
class ToolResult:
    name: str
    ok: bool
    payload_json: str
    error_code: str | None = None


@dataclass(frozen=True)
class View:
    task: str
    step: int
    remaining_steps: int
    tools: tuple[str, ...]
    observations: tuple[ToolResult, ...]


class Policy(Protocol):
    def __call__(self, view: View) -> Action: ...


@dataclass(frozen=True)
class Tool:
    """Exactly typed required arguments, with no implicit coercion."""
    name: str
    parameters: Mapping[str, type]
    handler: Callable[..., JsonValue]

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.isidentifier():
            raise ValueError("tool name must be an identifier")
        params = dict(self.parameters)
        if any(not isinstance(k, str) or not k.isidentifier() for k in params):
            raise ValueError("invalid argument name")
        if any(t not in (str, int, float, bool, list, dict) for t in params.values()):
            raise ValueError("unsupported argument type")
        if not callable(self.handler):
            raise ValueError("tool handler must be callable")
        object.__setattr__(self, "parameters", MappingProxyType(params))

    def validate(self, args: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
        if not isinstance(args, Mapping):
            raise ValueError("arguments must be a mapping")
        if set(args) != set(self.parameters):
            raise ValueError("unexpected or missing arguments")
        if any(type(args[k]) is not t for k, t in self.parameters.items()):
            raise ValueError("argument type mismatch")
        # Canonical JSON round trip prevents sharing caller-owned mutable objects.
        return json.loads(_json(dict(args)))


@dataclass(frozen=True)
class Event:
    sequence: int
    kind: str
    step: int
    detail: str
    timestamp_ns: int | None = None
    duration_ns: int | None = None


@dataclass(frozen=True)
class RunResult:
    run_id: str
    status: RunStatus
    steps: int
    answer: str | None
    error_code: str | None
    events: tuple[Event, ...]
    observations: tuple[ToolResult, ...]


class AgentRuntime:
    """Single-process synchronous tool runner, with bounded policy/tool invocations.

    This is not a sandbox: policy and handlers are trusted Python callables.
    Exceptions are converted into safe generic errors; no secrets or payloads
    enter the event log by default. Tool results are visible to the policy.
    """
    def __init__(self, tools: list[Tool], *, max_steps: int = 8,
                 max_tool_calls: int = 4, max_result_bytes: int = 8192) -> None:
        for name, value in (("max_steps", max_steps),
                            ("max_tool_calls", max_tool_calls),
                            ("max_result_bytes", max_result_bytes)):
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        if len({t.name for t in tools}) != len(tools):
            raise ValueError("duplicate tool names")
        self._tools = MappingProxyType({t.name: t for t in tools})
        self.max_steps = max_steps
        self.max_tool_calls = max_tool_calls
        self.max_result_bytes = max_result_bytes

    def run(self, task: str, policy: Policy) -> RunResult:
        if not isinstance(task, str) or not task.strip():
            raise ValueError("task must be nonempty text")
        run_id = str(uuid4())
        events: list[Event] = []
        observations: list[ToolResult] = []
        attempts = 0
        status = RunStatus.RUNNING
        steps = 0

        def emit(kind: str, detail: str = "") -> None:
            events.append(Event(len(events), kind, steps, detail, time.time_ns()))

        def close(target: RunStatus, *, answer: str | None = None,
                  error: str | None = None) -> RunResult:
            nonlocal status
            if status is not RunStatus.RUNNING or target is RunStatus.RUNNING:
                raise RuntimeError("invalid terminal transition")
            status = target
            emit("run_closed", target.value)
            return RunResult(run_id, status, steps, answer, error,
                             tuple(events), tuple(observations))

        def reject(name: str, code: str) -> None:
            observations.append(ToolResult(name, False, "null", code))
            emit("tool_rejected", code)

        emit("run_started")
        for steps in range(1, self.max_steps + 1):
            emit("policy_called")
            view = View(task, steps, self.max_steps - steps,
                        tuple(sorted(self._tools)), tuple(observations))
            started = time.monotonic_ns()
            try:
                action = policy(view)
            except Exception:
                events[-1] = replace(events[-1], duration_ns=time.monotonic_ns() - started)
                return close(RunStatus.FAILED, error="POLICY_ERROR")
            events[-1] = replace(events[-1], duration_ns=time.monotonic_ns() - started)
            if isinstance(action, Finish):
                if not isinstance(action.answer, str) or not action.answer.strip():
                    return close(RunStatus.FAILED, error="INVALID_FINISH")
                return close(RunStatus.SUCCEEDED, answer=action.answer)
            if not isinstance(action, ToolCall) or not isinstance(action.name, str):
                return close(RunStatus.FAILED, error="INVALID_ACTION")
            if attempts >= self.max_tool_calls:
                return close(RunStatus.EXHAUSTED, error="TOOL_BUDGET")
            attempts += 1
            tool = self._tools.get(action.name)
            if tool is None:
                reject(action.name, "UNKNOWN_TOOL")
                continue
            try:
                args = tool.validate(action.arguments)
            except (TypeError, ValueError, OverflowError, RecursionError):
                reject(tool.name, "INVALID_ARGUMENTS")
                continue
            emit("tool_started", tool.name)
            try:
                raw = tool.handler(**args)
            except Exception:
                observations.append(ToolResult(tool.name, False, "null", "TOOL_ERROR"))
                emit("tool_failed", "TOOL_ERROR")
                continue
            try:
                payload = _json(raw)
                if len(payload.encode("utf-8")) > self.max_result_bytes:
                    raise OverflowError
            except (TypeError, ValueError, OverflowError, RecursionError):
                observations.append(ToolResult(tool.name, False, "null", "INVALID_RESULT"))
                emit("tool_failed", "INVALID_RESULT")
                continue
            observations.append(ToolResult(tool.name, True, payload))
            emit("tool_finished", tool.name)
        return close(RunStatus.EXHAUSTED, error="STEP_BUDGET")
