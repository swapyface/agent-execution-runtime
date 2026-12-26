"""CPU/disk microbenchmark, no network or external model calls."""
import argparse
import json
import platform
import sqlite3
import statistics
import tempfile
import time
from pathlib import Path

from agent_runtime import AgentRuntime, DurableRuntime, Finish, Tool, ToolCall, TransactionalTool


class InjectedCrash(BaseException):
    pass


def policy(view):
    return Finish("done") if view.observations else ToolCall("credit", {"amount": 5})


def credit(conn, key, amount):
    conn.execute("INSERT INTO credits VALUES (?,?)", (key, amount))
    return amount


def stats(samples):
    ordered = sorted(samples)
    return {"count": len(ordered), "median_ms": round(statistics.median(ordered), 6),
            "p95_ms": round(ordered[(95 * len(ordered) + 99) // 100 - 1], 6)}


def run(n):
    baseline, durable, recovery = [], [], []
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "bench.sqlite"
        tools = [TransactionalTool("credit", {"amount": int}, credit)]
        runtime = DurableRuntime(db, tools, deployment_id="benchmark-v1")
        with sqlite3.connect(db) as conn:
            conn.execute("CREATE TABLE credits (key TEXT PRIMARY KEY, amount INTEGER)")
        memory = AgentRuntime([Tool("credit", {"amount": int}, lambda amount: amount)])
        def hook(stage):
            if stage == "after_tool_before_commit":
                raise InjectedCrash
        failing = DurableRuntime(db, tools, deployment_id="benchmark-v1", fault_hook=hook)
        for i in range(n + 5):
            begin = time.perf_counter_ns()
            assert memory.run("credit", policy).status.value == "succeeded"
            elapsed = (time.perf_counter_ns() - begin) / 1e6
            begin = time.perf_counter_ns()
            rid = runtime.start("credit", policy_id="deterministic")
            result = runtime.resume(rid, policy, policy_id="deterministic")
            assert result.status.value == "succeeded" and result.observations[0].ok
            persisted = (time.perf_counter_ns() - begin) / 1e6
            broken = failing.start("credit", policy_id="deterministic")
            try:
                failing.resume(broken, policy, policy_id="deterministic")
            except InjectedCrash:
                pass
            else:
                raise AssertionError("fault not injected")
            begin = time.perf_counter_ns()
            # Includes reopening the runtime plus recovery to terminal state.
            recovered = DurableRuntime(db, tools, deployment_id="benchmark-v1")
            result = recovered.resume(broken, policy, policy_id="deterministic")
            assert result.status.value == "succeeded" and result.observations[0].ok
            recovered_ms = (time.perf_counter_ns() - begin) / 1e6
            if i >= 5:
                baseline.append(elapsed)
                durable.append(persisted)
                recovery.append(recovered_ms)
        with sqlite3.connect(db) as conn:
            rows, total = conn.execute("SELECT COUNT(*), SUM(amount) FROM credits").fetchone()
        expected = 2 * (n + 5)
        assert rows == expected and total == expected * 5
        return {
            "environment": {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
                            "platform": platform.platform()},
            "workload": {"measured_iterations": n, "warmup_iterations": 5,
                         "tool_calls_per_run": 1, "journal": "WAL", "synchronous": "FULL"},
            "in_memory_no_effect": stats(baseline),
            "durable_with_local_effect": stats(durable),
            "reopen_and_recover_after_rollback": stats(recovery),
            "committed_effects_including_warmup": rows,
            "expected_effects_including_warmup": expected,
            "duplicate_effects": rows - expected,
            "fault_recoveries_including_warmup": n + 5
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=100)
    options = parser.parse_args()
    if options.iterations < 1:
        parser.error("iterations must be positive")
    print(json.dumps(run(options.iterations), indent=2))
