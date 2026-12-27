"""Synthetic authorization and approval benchmark; no network or human wait time."""
import argparse
import json
from pathlib import Path
import platform
import sqlite3
import statistics
import tempfile
import time

from agent_runtime import (DurableRuntime, Finish, Principal, RunStatus, SecurityPolicy,
                           ToolCall, ToolRule, TransactionalTool)


def stats(samples):
    ordered = sorted(samples)
    return {"count": len(samples), "median_ms": round(statistics.median(samples), 6),
            "p95_ms": round(ordered[(95 * len(samples) + 99) // 100 - 1], 6)}


def run(n):
    principal = Principal("tenant", "agent", frozenset({"operator"}))
    reviewer = Principal("tenant", "reviewer", frozenset({"reviewer"}))
    direct = ToolRule("credit", frozenset({"operator"}), "tenant", ("amount", 100))
    approve = ToolRule("credit", frozenset({"operator"}), "tenant", ("amount", 100),
                       frozenset({"reviewer"}))
    def handler(conn, key, tenant, amount):
        conn.execute("INSERT INTO credits VALUES (?,?)", (key, amount))
        return amount
    def decide(args):
        return lambda view: ToolCall("credit", args) if not view.observations else Finish("done")
    with tempfile.TemporaryDirectory() as d:
        path = Path(d) / "db"
        tool = TransactionalTool("credit", {"tenant": str, "amount": int}, handler)
        ordinary = DurableRuntime(path, [tool], deployment_id="bench")
        guarded = DurableRuntime(path, [tool], deployment_id="bench",
                                 security=SecurityPolicy(principal, [direct]))
        gated = DurableRuntime(path, [tool], deployment_id="bench",
                               security=SecurityPolicy(principal, [approve]))
        with sqlite3.connect(path) as conn:
            conn.execute("CREATE TABLE credits (key TEXT PRIMARY KEY, amount INTEGER)")
        samples = {k: [] for k in ("unguarded", "allowed", "denied", "approval_workflow")}
        unauthorized = 0
        for i in range(n + 5):
            for label, rt, args in (
                ("unguarded", ordinary, {"tenant": "tenant", "amount": 5}),
                ("allowed", guarded, {"tenant": "tenant", "amount": 5}),
                ("denied", guarded, {"tenant": "other", "amount": 5}),
                ("approval_workflow", gated, {"tenant": "tenant", "amount": 5}),
            ):
                start = time.perf_counter_ns()
                rid = rt.start("synthetic credit", policy_id="p")
                policy = decide(args)
                result = rt.resume(rid, policy, policy_id="p")
                if label == "approval_workflow":
                    assert result.status is RunStatus.WAITING_APPROVAL and not rt.ledger(rid)
                    request = rt.approval_request(rid)
                    rt.review(rid, request["approval_id"], reviewer=reviewer,
                              digest=request["digest"], approve=True)
                    result = rt.resume(rid, policy, policy_id="p")
                elapsed = (time.perf_counter_ns() - start) / 1e6
                if label == "denied":
                    assert result.observations[0].error_code == "TENANT_DENIED"
                    unauthorized += len(rt.ledger(rid))
                else:
                    assert result.status is RunStatus.SUCCEEDED and result.observations[0].ok
                if i >= 5:
                    samples[label].append(elapsed)
        with sqlite3.connect(path) as conn:
            effects = conn.execute("SELECT COUNT(*) FROM credits").fetchone()[0]
        assert effects == 3 * (n + 5) and unauthorized == 0
        return {"environment": {"python": platform.python_version(), "platform": platform.platform()},
                "workload": {"iterations": n, "warmup": 5, "synthetic_human_decision": True},
                "latency": {key: stats(values) for key, values in samples.items()},
                "denied_attempts_including_warmup": n+5, "unauthorized_dispatched_effects": unauthorized,
                "committed_effects_including_warmup": effects,
                "approved_operations_including_warmup": n+5}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=100)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("iterations must be positive")
    print(json.dumps(run(args.iterations), indent=2))
