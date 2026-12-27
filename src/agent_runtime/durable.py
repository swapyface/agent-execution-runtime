"""SQLite checkpoints with atomic local effects and conservative external recovery."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from typing import Callable, Mapping
from uuid import uuid4

from .replay import decision_record, create_tape
from .security import Decision, SecurityPolicy, Principal, argument_digest

from .core import (AgentRuntime, Event, Finish, JsonValue, Policy, RunResult,
                   RunStatus, Tool, ToolCall, ToolResult, View, _json)


@dataclass(frozen=True)
class TransactionalTool:
    """Handler receives the runtime transaction and stable operation key.

    Trusted handlers must not commit, roll back, or perform external effects.
    Only writes through the supplied SQLite connection are atomic with the ledger.
    """
    name: str
    parameters: Mapping[str, type]
    handler: Callable[..., JsonValue]

    def __post_init__(self) -> None:
        validated = Tool(self.name, self.parameters, self.handler)
        object.__setattr__(self, "parameters", validated.parameters)

    def validate(self, args):
        return Tool(self.name, self.parameters, self.handler).validate(args)


class DurableRuntime:
    """A synchronous, single-database reference runtime.

    All state changes take BEGIN IMMEDIATE transactions. A pending external
    call is never redelivered after an ambiguous interruption; local transactional
    work is retried safely. The supplied deployment/policy IDs are compatibility
    labels, not code hashes; operators must update them on semantic changes.
    """
    def __init__(self, database: str | Path, tools: list[Tool | TransactionalTool],
                 *, deployment_id: str, max_steps: int = 8,
                 max_tool_calls: int = 4, max_result_bytes: int = 8192,
                 fault_hook: Callable[[str], None] | None = None,
                 security: SecurityPolicy | None = None, record_replay: bool = False):
        if not isinstance(deployment_id, str) or not deployment_id.strip():
            raise ValueError("deployment_id must be nonempty")
        if str(database) in ("", ":memory:"):
            raise ValueError("durable runtime requires an on-disk database")
        # Reuse the core runtime's validation.
        AgentRuntime([Tool(t.name, t.parameters, t.handler) for t in tools],
                     max_steps=max_steps, max_tool_calls=max_tool_calls,
                     max_result_bytes=max_result_bytes)
        self.database = str(Path(database).resolve())
        self.tools = {t.name: t for t in tools}
        self.max_steps = max_steps
        self.max_tool_calls = max_tool_calls
        self.max_result_bytes = max_result_bytes
        self.fault_hook = fault_hook or (lambda stage: None)
        if security is not None and not isinstance(security, SecurityPolicy):
            raise ValueError("invalid security policy")
        self._security = security
        if type(record_replay) is not bool:
            raise ValueError("record_replay must be boolean")
        self.record_replay = record_replay
        config_data = {
            "deployment": deployment_id, "max_steps": max_steps,
            "max_tool_calls": max_tool_calls, "max_result_bytes": max_result_bytes,
            "tools": {t.name: {"mode": self._mode(t),
                     "parameters": {k: v.__name__ for k, v in t.parameters.items()}}
                      for t in tools}
        }
        if security is not None:
            config_data["security"] = security.fingerprint()
        if record_replay:
            config_data["record_replay"] = True
        self.config = hashlib.sha256(_json(config_data).encode()).hexdigest()
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, 1):
                raise ValueError("unsupported database schema")
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY, config TEXT NOT NULL,
                    policy_id TEXT NOT NULL, snapshot TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS effects (
                    run_id TEXT NOT NULL REFERENCES runs(run_id),
                    step INTEGER NOT NULL, operation_key TEXT NOT NULL UNIQUE,
                    tool TEXT NOT NULL, mode TEXT NOT NULL,
                    arguments_json TEXT NOT NULL, state TEXT NOT NULL
                        CHECK(state IN ('pending','completed','ambiguous')),
                    result_json TEXT,
                    PRIMARY KEY(run_id, step)
                );
                CREATE TABLE IF NOT EXISTS approvals (
                    approval_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id),
                    step INTEGER NOT NULL, tool TEXT NOT NULL, arguments_json TEXT NOT NULL,
                    digest TEXT NOT NULL, expires REAL NOT NULL,
                    state TEXT NOT NULL CHECK(state IN ('pending','approved','denied','expired','consumed')),
                    reviewer TEXT, UNIQUE(run_id, step)
                );
                PRAGMA user_version=1;
            """)
        finally:
            conn.close()

    @property
    def security(self):
        return self._security

    @staticmethod
    def _mode(tool):
        return "transactional" if isinstance(tool, TransactionalTool) else "external"

    def _connect(self):
        conn = sqlite3.connect(self.database, timeout=10, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=FULL")
        return conn

    @contextmanager
    def _transaction(self):
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _emit(state, kind, detail=""):
        state["events"].append(asdict(Event(len(state["events"]), kind,
                                             state["steps"], detail, time.time_ns())))

    @classmethod
    def _close(cls, state, status, *, answer=None, error=None):
        if state["status"] != RunStatus.RUNNING.value:
            raise RuntimeError("invalid terminal transition")
        state.update(status=status.value, answer=answer, error_code=error)
        cls._emit(state, "run_closed", status.value)

    @staticmethod
    def _result(run_id, state):
        return RunResult(run_id, RunStatus(state["status"]), state["steps"],
                         state["answer"], state["error_code"],
                         tuple(Event(**e) for e in state["events"]),
                         tuple(ToolResult(**o) for o in state["observations"]))

    @staticmethod
    def _load(conn, run_id):
        row = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise KeyError(run_id)
        return row, json.loads(row["snapshot"])

    @staticmethod
    def _save(conn, run_id, state):
        conn.execute("UPDATE runs SET snapshot=? WHERE run_id=?", (_json(state), run_id))

    def start(self, task: str, *, policy_id: str, run_id: str | None = None) -> str:
        if not isinstance(task, str) or not task.strip():
            raise ValueError("task must be nonempty")
        if not isinstance(policy_id, str) or not policy_id.strip():
            raise ValueError("policy_id must be nonempty")
        run_id = str(uuid4()) if run_id is None else run_id
        if not isinstance(run_id, str) or not run_id.strip() or len(run_id) > 128:
            raise ValueError("invalid run id")
        state = dict(task=task, status="running", steps=0, attempts=0, answer=None,
                     error_code=None, events=[], observations=[], pending=None)
        if self.record_replay:
            state["decisions"] = []
        if self.security is not None:
            state["security_fingerprint"] = self.security.fingerprint()
        self._emit(state, "run_started")
        with self._transaction() as conn:
            existing = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if existing is not None:
                self._check(existing, policy_id)
                if json.loads(existing["snapshot"])["task"] != task:
                    raise ValueError("run id already bound to another task")
                return run_id
            conn.execute("INSERT INTO runs VALUES (?,?,?,?)",
                         (run_id, self.config, policy_id, _json(state)))
        return run_id

    def approval_request(self, run_id: str) -> dict | None:
        """Trusted application review surface; includes exact arguments for review."""
        conn = self._connect()
        try:
            row, state = self._load(conn, run_id)
            if self.security is None or row["config"] != self.config:
                raise PermissionError("security configuration mismatch")
            if state["status"] != "waiting_approval":
                return None
            request = conn.execute("SELECT * FROM approvals WHERE approval_id=? AND run_id=?",
                                   (state["approval_id"], run_id)).fetchone()
            return dict(request)
        finally:
            conn.close()

    def review(self, run_id: str, approval_id: str, *, reviewer: Principal,
               digest: str, approve: bool) -> None:
        """Only called by trusted application code after an authenticated human decision."""
        if type(approve) is not bool:
            raise ValueError("explicit boolean approval required")
        with self._transaction() as conn:
            row, state = self._load(conn, run_id)
            if self.security is None or row["config"] != self.config:
                raise PermissionError("security configuration mismatch")
            req = conn.execute("SELECT * FROM approvals WHERE approval_id=? AND run_id=?",
                               (approval_id, run_id)).fetchone()
            if (state["status"] != "waiting_approval" or state.get("approval_id") != approval_id
                    or req is None or req["state"] != "pending" or req["digest"] != digest
                    or argument_digest(json.loads(req["arguments_json"])) != digest):
                raise PermissionError("approval not pending or digest mismatch")
            if not self.security.can_review(req["tool"], reviewer):
                raise PermissionError("reviewer not authorized")
            if time.time() >= req["expires"]:
                raise PermissionError("approval expired")
            conn.execute("UPDATE approvals SET state=?, reviewer=? WHERE approval_id=?",
                         ("approved" if approve else "denied", reviewer.subject, approval_id))
            self._emit(state, "approval_reviewed", "approved" if approve else "denied")
            self._save(conn, run_id, state)

    def _advance_approval(self, run_id, policy_id):
        with self._transaction() as conn:
            row, state = self._load(conn, run_id)
            self._check(row, policy_id)
            if state["status"] != "waiting_approval":
                return False, None
            req = conn.execute("SELECT * FROM approvals WHERE approval_id=? AND run_id=?",
                               (state["approval_id"], run_id)).fetchone()
            if req is None:
                raise RuntimeError("missing approval")
            if req["state"] == "pending" and time.time() < req["expires"]:
                return True, None
            state["status"] = "running"
            state.pop("approval_id")
            args = json.loads(req["arguments_json"])
            allowed = (self.security is not None
                       and argument_digest(args) == req["digest"]
                       and req["step"] == state["steps"]
                       and self.security.authorize(req["tool"], args).decision is Decision.APPROVAL)
            if req["state"] == "approved" and time.time() < req["expires"] and allowed:
                key = f"{run_id}:{state['steps']}"
                tool = self.tools[req["tool"]]
                state["pending"] = key
                conn.execute("INSERT INTO effects VALUES (?,?,?,?,?,?,?,NULL)",
                             (run_id, state["steps"], key, tool.name,
                              self._mode(tool), req["arguments_json"], "pending"))
                conn.execute("UPDATE approvals SET state='consumed' WHERE approval_id=?",
                             (req["approval_id"],))
                self._emit(state, "approval_consumed", req["digest"])
                self._emit(state, "tool_planned", tool.name)
                self._save(conn, run_id, state)
                return False, key
            code = "APPROVAL_DENIED" if req["state"] == "denied" else (
                "APPROVAL_EXPIRED" if time.time() >= req["expires"] else "APPROVAL_INVALID")
            if code == "APPROVAL_EXPIRED":
                conn.execute("UPDATE approvals SET state='expired' WHERE approval_id=?",
                             (req["approval_id"],))
            self._observe(state, ToolResult(req["tool"], False, "null", code),
                          "tool_rejected", code)
            self._close(state, RunStatus.FAILED, error=code)
            self._save(conn, run_id, state)
            return False, None

    def _check_read(self, row, state):
        if "security_fingerprint" in state or self.security is not None:
            if self.security is None or row["config"] != self.config:
                raise PermissionError("security configuration mismatch")

    def inspect(self, run_id: str) -> RunResult:
        conn = self._connect()
        try:
            row, state = self._load(conn, run_id)
            self._check_read(row, state)
            return self._result(run_id, state)
        finally:
            conn.close()

    def export_replay(self, run_id: str) -> dict:
        """Trusted, opt-in export of sensitive recorded decisions; terminal only."""
        conn = self._connect()
        try:
            row, state = self._load(conn, run_id)
            if not self.record_replay or row["config"] != self.config or "decisions" not in state:
                raise PermissionError("replay recording not authorized")
            return create_tape(self._result(run_id, state), state["task"],
                               self.max_steps, tuple(sorted(self.tools)), state["decisions"])
        finally:
            conn.close()

    def ledger(self, run_id: str) -> list[dict]:
        """Metadata only; persisted arguments and outputs are intentionally omitted."""
        conn = self._connect()
        try:
            row, state = self._load(conn, run_id)
            self._check_read(row, state)
            return [dict(x) for x in conn.execute(
                "SELECT step, operation_key, tool, mode, state FROM effects "
                "WHERE run_id=? ORDER BY step", (run_id,))]
        finally:
            conn.close()

    def _check(self, row, policy_id):
        if row["config"] != self.config or row["policy_id"] != policy_id:
            raise ValueError("runtime configuration or policy identity mismatch")

    def _observe(self, state, result, kind, detail):
        state["observations"].append(asdict(result))
        self._emit(state, kind, detail)

    def _plan(self, run_id, policy, policy_id):
        """Persist a decision before dispatch. Return a fresh operation key, if any."""
        key = None
        with self._transaction() as conn:
            row, state = self._load(conn, run_id)
            self._check(row, policy_id)
            if state["status"] != "running" or state["pending"] is not None:
                return None
            if state["steps"] >= self.max_steps:
                self._close(state, RunStatus.EXHAUSTED, error="STEP_BUDGET")
            else:
                state["steps"] += 1
                self._emit(state, "policy_called")
                view = View(state["task"], state["steps"],
                            self.max_steps - state["steps"], tuple(sorted(self.tools)),
                            tuple(ToolResult(**o) for o in state["observations"]))
                started = time.monotonic_ns()
                try:
                    action = policy(view)
                except Exception:
                    state["events"][-1]["duration_ns"] = time.monotonic_ns() - started
                    if self.record_replay:
                        state["decisions"].append({"step": state["steps"], "kind": "policy_error"})
                    self._close(state, RunStatus.FAILED, error="POLICY_ERROR")
                else:
                    state["events"][-1]["duration_ns"] = time.monotonic_ns() - started
                    if self.record_replay:
                        state["decisions"].append({"step": state["steps"], **decision_record(action)})
                    if isinstance(action, Finish):
                        if isinstance(action.answer, str) and action.answer.strip():
                            self._close(state, RunStatus.SUCCEEDED, answer=action.answer)
                        else:
                            self._close(state, RunStatus.FAILED, error="INVALID_FINISH")
                    elif not isinstance(action, ToolCall) or not isinstance(action.name, str):
                        self._close(state, RunStatus.FAILED, error="INVALID_ACTION")
                    elif state["attempts"] >= self.max_tool_calls:
                        self._close(state, RunStatus.EXHAUSTED, error="TOOL_BUDGET")
                    else:
                        state["attempts"] += 1
                        tool = self.tools.get(action.name)
                        code = "UNKNOWN_TOOL" if tool is None else None
                        if tool is not None:
                            try:
                                args = tool.validate(action.arguments)
                            except (TypeError, ValueError, OverflowError, RecursionError):
                                code = "INVALID_ARGUMENTS"
                        if code:
                            self._observe(state, ToolResult(action.name, False, "null", code),
                                          "tool_rejected", code)
                        elif self.security is not None:
                            auth = self.security.authorize(tool.name, args)
                            self._emit(state, "policy_decision", _json({
                                "tool": tool.name, "decision": auth.decision.value,
                                "reason": auth.reason, "digest": argument_digest(args)}))
                            if auth.decision is Decision.DENY:
                                self._observe(state, ToolResult(tool.name, False, "null", auth.reason),
                                              "tool_rejected", auth.reason)
                            elif auth.decision is Decision.APPROVAL:
                                approval_id = str(uuid4())
                                state["approval_id"] = approval_id
                                state["status"] = "waiting_approval"
                                conn.execute("INSERT INTO approvals VALUES (?,?,?,?,?,?,?,'pending',NULL)",
                                             (approval_id, run_id, state["steps"], tool.name,
                                              _json(args), argument_digest(args),
                                              time.time() + self.security.approval_ttl_seconds))
                                self._emit(state, "approval_requested", approval_id)
                            else:
                                key = f"{run_id}:{state['steps']}"
                                state["pending"] = key
                                conn.execute("INSERT INTO effects VALUES (?,?,?,?,?,?,?,NULL)",
                                             (run_id, state["steps"], key, tool.name,
                                              self._mode(tool), _json(args), "pending"))
                                self._emit(state, "tool_planned", tool.name)
                        else:
                            key = f"{run_id}:{state['steps']}"
                            state["pending"] = key
                            conn.execute("INSERT INTO effects VALUES (?,?,?,?,?,?,?,NULL)",
                                         (run_id, state["steps"], key, tool.name,
                                          self._mode(tool), _json(args), "pending"))
                            self._emit(state, "tool_planned", tool.name)
            self._save(conn, run_id, state)
            self.fault_hook("before_checkpoint_commit")
        return key

    def _payload(self, raw):
        payload = _json(raw)
        if len(payload.encode("utf-8")) > self.max_result_bytes:
            raise OverflowError("result too large")
        return payload

    def _dispatch(self, run_id, fresh_key, policy_id):
        with self._transaction() as conn:
            row, state = self._load(conn, run_id)
            self._check(row, policy_id)
            key = state["pending"]
            if state["status"] != "running" or key is None:
                return
            effect = conn.execute("SELECT * FROM effects WHERE operation_key=? AND run_id=?",
                                  (key, run_id)).fetchone()
            if effect is None or effect["state"] != "pending":
                raise RuntimeError("inconsistent effect ledger")
            if fresh_key is not None and fresh_key != key:
                return
            if effect["mode"] == "external" and fresh_key != key:
                conn.execute("UPDATE effects SET state='ambiguous' WHERE operation_key=?", (key,))
                state["pending"] = None
                self._observe(state, ToolResult(effect["tool"], False, "null", "AMBIGUOUS_EFFECT"),
                              "tool_ambiguous", effect["tool"])
                self._close(state, RunStatus.FAILED, error="AMBIGUOUS_EFFECT")
                self._save(conn, run_id, state)
                return
            # A freshly planned operation is dispatched once. A competing resume
            # may conservatively fail it before dispatch; never resend it.
            tool = self.tools[effect["tool"]]
            args = json.loads(effect["arguments_json"])
            if self.security is not None:
                auth = self.security.authorize(tool.name, args)
                approved = False
                if auth.decision is Decision.APPROVAL:
                    grant = conn.execute("SELECT * FROM approvals WHERE run_id=? AND step=?",
                                         (run_id, effect["step"])).fetchone()
                    approved = (grant is not None and grant["state"] == "consumed"
                                and grant["tool"] == tool.name
                                and grant["digest"] == argument_digest(args)
                                and time.time() < grant["expires"])
                permit = auth.decision is Decision.ALLOW or approved
                self._emit(state, "dispatch_authorization", _json({
                    "tool": tool.name, "allowed": permit, "digest": argument_digest(args)}))
                if not permit:
                    result = ToolResult(tool.name, False, "null", "DISPATCH_DENIED")
                    conn.execute("UPDATE effects SET state='completed',result_json=? WHERE operation_key=?",
                                 (_json(asdict(result)), key))
                    state["pending"] = None
                    self._observe(state, result, "tool_rejected", "DISPATCH_DENIED")
                    self._close(state, RunStatus.FAILED, error="DISPATCH_DENIED")
                    self._save(conn, run_id, state)
                    return
            self._emit(state, "tool_started", tool.name)
            transactional = isinstance(tool, TransactionalTool)
            if transactional:
                conn.execute("SAVEPOINT tool_effect")
            error = None
            payload = "null"
            try:
                if transactional:
                    raw = tool.handler(conn, key, **args)
                else:
                    raw = tool.handler(**args)
            except Exception:
                error = "TOOL_ERROR"
            else:
                try:
                    payload = self._payload(raw)
                except (TypeError, ValueError, OverflowError, RecursionError):
                    error = "INVALID_RESULT"
            if transactional:
                if error:
                    conn.execute("ROLLBACK TO tool_effect")
                conn.execute("RELEASE tool_effect")
            self.fault_hook("after_tool_before_commit")
            result = ToolResult(tool.name, error is None, payload, error)
            conn.execute("UPDATE effects SET state=?, result_json=? WHERE operation_key=?",
                         ("ambiguous" if error and not transactional else "completed",
                          _json(asdict(result)), key))
            state["pending"] = None
            self._observe(state, result, "tool_failed" if error else "tool_finished",
                          error or tool.name)
            # An external exception/invalid output can hide a committed side effect.
            if error and not transactional:
                self._close(state, RunStatus.FAILED, error="EXTERNAL_OUTCOME_UNKNOWN")
            self._save(conn, run_id, state)
        self.fault_hook("after_effect_commit")

    def resume(self, run_id: str, policy: Policy, *, policy_id: str) -> RunResult:
        while True:
            with self._transaction() as conn:
                row, state = self._load(conn, run_id)
                self._check(row, policy_id)
                waiting = state["status"] == "waiting_approval"
                if state["status"] != "running" and not waiting:
                    return self._result(run_id, state)
                pending = state["pending"]
            if waiting:
                paused, key = self._advance_approval(run_id, policy_id)
                if paused:
                    return self.inspect(run_id)
                if key is not None:
                    self.fault_hook("after_intent_commit")
                    self._dispatch(run_id, key, policy_id)
                continue
            if pending is not None:
                self._dispatch(run_id, None, policy_id)
                continue
            key = self._plan(run_id, policy, policy_id)
            if key is not None:
                self.fault_hook("after_intent_commit")
                self._dispatch(run_id, key, policy_id)
