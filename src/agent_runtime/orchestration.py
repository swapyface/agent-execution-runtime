"""Local durable DAG orchestration with controlled worker delegation."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from graphlib import TopologicalSorter, CycleError
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from types import MappingProxyType
from typing import Callable
from uuid import UUID, uuid4, uuid5

from .core import Policy, RunStatus, _json
from .durable import DurableRuntime


def _id(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 128:
        raise ValueError("invalid identifier")
    return value


@dataclass(frozen=True)
class NodeSpec:
    node_id: str
    worker: str
    task: str
    depends_on: tuple[str, ...] = ()

    def __post_init__(self):
        _id(self.node_id)
        _id(self.worker)
        if not isinstance(self.task, str) or not self.task.strip():
            raise ValueError("nonempty task required")
        if not isinstance(self.depends_on, tuple):
            raise ValueError("dependencies must be a tuple")
        for dep in self.depends_on:
            _id(dep)
        if len(set(self.depends_on)) != len(self.depends_on):
            raise ValueError("duplicate dependencies")


@dataclass(frozen=True)
class Worker:
    worker_id: str
    runtime: DurableRuntime
    policy: Policy
    policy_id: str

    def __post_init__(self):
        _id(self.worker_id)
        _id(self.policy_id)
        if not isinstance(self.runtime, DurableRuntime) or not callable(self.policy):
            raise ValueError("durable runtime and policy required")


@dataclass(frozen=True)
class NodeResult:
    node_id: str
    worker: str
    run_id: str
    status: str
    answer: str | None
    error_code: str | None


@dataclass(frozen=True)
class WorkflowResult:
    workflow_id: str
    status: str
    nodes: tuple[NodeResult, ...]


_TERMINAL = {"succeeded", "failed", "skipped"}


class WorkflowScheduler:
    """POSIX single-coordinator-per-workflow scheduler.

    Operator-assigned workers have their own runtime and policy; the model's
    output cannot alter the DAG, select another worker or expand tool access.
    One active task per worker per workflow, bounded thread pool overall.
    """
    def __init__(self, database: str | Path, workers: list[Worker], *,
                 allowed_workers: frozenset[str], max_workers: int = 4,
                 max_nodes: int = 100, max_task_bytes: int = 32768,
                 max_answer_bytes: int = 8192,
                 fault_hook: Callable[[str, str], None] | None = None):
        if str(database) in ("", ":memory:"):
            raise ValueError("on-disk workflow database required")
        for x in (max_workers, max_nodes, max_task_bytes, max_answer_bytes):
            if type(x) is not int or x < 1:
                raise ValueError("positive limits required")
        catalog = {w.worker_id: w for w in workers}
        if len(catalog) != len(workers):
            raise ValueError("duplicate worker")
        if (not isinstance(allowed_workers, frozenset) or not allowed_workers
                or not allowed_workers.issubset(catalog)):
            raise ValueError("explicit worker allowlist required")
        selected = [catalog[name] for name in sorted(allowed_workers)]
        guarded = [w.runtime.security for w in selected]
        if any(x is not None for x in guarded):
            if any(x is None for x in guarded) or len({x.principal.tenant for x in guarded}) != 1:
                raise ValueError("guarded workers must share a tenant; no unguarded mixing")
        self.database = str(Path(database).resolve())
        self.workers = MappingProxyType({w.worker_id: w for w in selected})
        self.max_workers = max_workers
        self.max_nodes = max_nodes
        self.max_task_bytes = max_task_bytes
        self.max_answer_bytes = max_answer_bytes
        self.fault_hook = fault_hook or (lambda stage, node_id: None)
        self.config = hashlib.sha256(_json({
            "workers": {w.worker_id: {"database": w.runtime.database,
                                       "runtime": w.runtime.config, "policy": w.policy_id}
                        for w in selected},
            "limits": [max_workers, max_nodes, max_task_bytes, max_answer_bytes]
        }).encode()).hexdigest()
        with self._tx() as conn:
            conn.execute("""CREATE TABLE IF NOT EXISTS workflows_v1 (
                workflow_id TEXT PRIMARY KEY, config TEXT NOT NULL,
                snapshot TEXT NOT NULL)""")

    @contextmanager
    def _tx(self):
        conn = sqlite3.connect(self.database, timeout=10, isolation_level=None)
        try:
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    @contextmanager
    def _lock(self, workflow_id):
        # An advisory local filesystem lock; never remove the lock file while
        # another process may hold it. Workflow IDs are generated UUIDs.
        import fcntl
        canonical = str(UUID(workflow_id))
        lock_dir = Path(self.database + ".locks")
        lock_dir.mkdir(mode=0o700, exist_ok=True)
        with (lock_dir / canonical).open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError("workflow already has an active coordinator") from None
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def _load(self, conn, workflow_id):
        row = conn.execute("SELECT config,snapshot FROM workflows_v1 WHERE workflow_id=?",
                           (workflow_id,)).fetchone()
        if row is None:
            raise KeyError(workflow_id)
        if row[0] != self.config:
            raise PermissionError("workflow configuration mismatch")
        return json.loads(row[1])

    @staticmethod
    def _save(conn, workflow_id, state):
        conn.execute("UPDATE workflows_v1 SET snapshot=? WHERE workflow_id=?",
                     (_json(state), workflow_id))

    def start(self, nodes: list[NodeSpec]) -> str:
        if not 1 <= len(nodes) <= self.max_nodes:
            raise ValueError("workflow size outside bounds")
        index = {n.node_id: n for n in nodes}
        if len(index) != len(nodes):
            raise ValueError("duplicate node")
        for n in nodes:
            if n.worker not in self.workers or any(dep not in index for dep in n.depends_on):
                raise ValueError("worker not allowed or missing dependency")
            if len(n.task.encode("utf-8")) > self.max_task_bytes:
                raise ValueError("task exceeds byte limit")
        try:
            tuple(TopologicalSorter({n.node_id: n.depends_on for n in nodes}).static_order())
        except CycleError:
            raise ValueError("workflow must be acyclic") from None
        wid = str(uuid4())
        created = time.time_ns()
        snapshot = {n.node_id: {"spec": asdict(n), "run_id": str(uuid5(UUID(wid), n.node_id)),
                                "status": "pending", "answer": None, "error_code": None, "created_ns": created}
                    for n in nodes}
        with self._tx() as conn:
            conn.execute("INSERT INTO workflows_v1 VALUES (?,?,?)",
                         (wid, self.config, _json(snapshot)))
        return wid

    @staticmethod
    def _result(wid, state):
        nodes = tuple(NodeResult(key, val["spec"]["worker"], val["run_id"],
                                 val["status"], val["answer"], val["error_code"])
                      for key, val in sorted(state.items()))
        statuses = {n.status for n in nodes}
        if statuses <= _TERMINAL:
            status = "succeeded" if statuses == {"succeeded"} else "failed"
        elif "interrupted" in statuses:
            status = "interrupted"
        elif "waiting_approval" in statuses and "running" not in statuses:
            status = "waiting_approval"
        else:
            status = "running"
        return WorkflowResult(wid, status, nodes)

    def inspect(self, wid):
        with self._tx() as conn:
            return self._result(wid, self._load(conn, wid))

    def telemetry_inputs(self, wid: str):
        """Metadata and child snapshots for a best-effort read-only trace."""
        with self._tx() as conn:
            state = self._load(conn, wid)
        result = self._result(wid, state)
        nodes = []
        for key, node in sorted(state.items()):
            child = None
            if "scheduled_ns" in node or node["status"] not in {"pending", "skipped"}:
                try:
                    child = self.workers[node["spec"]["worker"]].runtime.inspect(node["run_id"])
                except KeyError:
                    pass
            timings = {k: node.get(k) for k in ("created_ns", "scheduled_ns", "finished_ns")}
            nodes.append((key, node["status"], timings, child))
        return result.status, nodes

    def _execute(self, node, task):
        worker = self.workers[node["spec"]["worker"]]
        # A stable child ID closes the crash window between scheduling and
        # creating the child. start() verifies task and configuration on replay.
        rid = worker.runtime.start(task, policy_id=worker.policy_id, run_id=node["run_id"])
        return worker.runtime.resume(rid, worker.policy, policy_id=worker.policy_id)

    def resume(self, wid: str) -> WorkflowResult:
        with self._lock(wid):
            with self._tx() as conn:
                state = self._load(conn, wid)
            attempted = set()
            active = {}
            busy_workers = set()
            with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
                while True:
                    changed = True
                    while changed:
                        changed = False
                        for key, node in sorted(state.items()):
                            if node["status"] == "pending" and any(
                                state[dep]["status"] in {"failed", "skipped"}
                                for dep in node["spec"]["depends_on"]
                            ):
                                node.update(status="skipped", error_code="DEPENDENCY_FAILED", finished_ns=time.time_ns())
                                changed = True
                    # Persist skips and each intent before submitting work.
                    with self._tx() as conn:
                        self._save(conn, wid, state)
                    for key, node in sorted(state.items()):
                        name = node["spec"]["worker"]
                        if (len(active) >= self.max_workers or name in busy_workers
                                or key in attempted or node["status"] in _TERMINAL):
                            continue
                        deps = node["spec"]["depends_on"]
                        if any(state[dep]["status"] != "succeeded" for dep in deps):
                            continue
                        task = _json({"task": node["spec"]["task"], "dependency_outputs":
                                      [{"node_id": dep, "trust": "untrusted", "answer": state[dep]["answer"]}
                                       for dep in deps]})
                        if len(task.encode("utf-8")) > self.max_task_bytes:
                            node.update(status="failed", error_code="TASK_BUDGET", finished_ns=time.time_ns())
                            with self._tx() as conn:
                                self._save(conn, wid, state)
                            continue
                        node.setdefault("scheduled_ns", time.time_ns())
                        node.pop("finished_ns", None)
                        node.update(status="running", error_code=None)
                        with self._tx() as conn:
                            self._save(conn, wid, state)
                        self.fault_hook("after_schedule_commit", key)
                        attempted.add(key)
                        busy_workers.add(name)
                        active[pool.submit(self._execute, dict(node), task)] = key
                    if not active:
                        # A task budget failure may have newly blocked descendants.
                        if any(node["status"] == "pending" and any(
                               state[d]["status"] in {"failed", "skipped"} for d in node["spec"]["depends_on"])
                               for node in state.values()):
                            continue
                        return self._result(wid, state)
                    done, _ = wait(active, return_when=FIRST_COMPLETED)
                    for future in sorted(done, key=lambda f: active[f]):
                        key = active.pop(future)
                        node = state[key]
                        busy_workers.remove(node["spec"]["worker"])
                        try:
                            result = future.result()
                        except Exception:
                            # Infrastructure/identity errors may be recoverable.
                            # Do not invent a new child or retry it in this pass.
                            node.update(status="interrupted", error_code="WORKER_ERROR")
                        else:
                            self.fault_hook("after_child_return", key)
                            if result.status is RunStatus.SUCCEEDED:
                                if len(result.answer.encode("utf-8")) > self.max_answer_bytes:
                                    node.update(status="failed", error_code="ANSWER_BUDGET")
                                else:
                                    node.update(status="succeeded", answer=result.answer)
                            elif result.status is RunStatus.WAITING_APPROVAL:
                                node.update(status="waiting_approval")
                            else:
                                node.update(status="failed", error_code=result.error_code or result.status.value)
                        node["finished_ns"] = time.time_ns()
                        with self._tx() as conn:
                            self._save(conn, wid, state)
