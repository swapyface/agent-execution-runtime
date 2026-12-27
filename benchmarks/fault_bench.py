"""Real child-process termination across all durable effect commit boundaries."""
import argparse
import json
import os
from pathlib import Path
import platform
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

from agent_runtime import DurableRuntime, Finish, Tool, ToolCall, TransactionalTool

STAGES = ("before_checkpoint_commit", "after_intent_commit",
          "after_tool_before_commit", "after_effect_commit")
MODES = ("transactional", "external")


def policy(view):
    return Finish("ok") if view.observations else ToolCall("effect", {"amount": 1})


def make_runtime(db, mode, hook=None):
    if mode == "transactional":
        def effect(conn, key, amount):
            conn.execute("INSERT INTO committed VALUES (?,?)", (key, amount))
            return amount
        tool = TransactionalTool("effect", {"amount": int}, effect)
    else:
        def effect(amount):
            # Deliberately external to the runtime transaction, local and fsynced.
            with open(str(db)+".effects", "ab") as f:
                f.write(b"1\n")
                f.flush()
                os.fsync(f.fileno())
            return amount
        tool = Tool("effect", {"amount": int}, effect)
    return DurableRuntime(db, [tool], deployment_id="fault-v1", fault_hook=hook, record_replay=True)


def child(db, mode, stage, rid):
    def hook(actual):
        if actual == stage:
            os._exit(73)
    make_runtime(db, mode, hook).resume(rid, policy, policy_id="p")
    raise RuntimeError("fault did not fire")


def effects(db, mode):
    if mode == "transactional":
        with sqlite3.connect(db) as conn:
            return conn.execute("SELECT COUNT(*) FROM committed").fetchone()[0]
    path = Path(str(db)+".effects")
    return len(path.read_bytes().splitlines()) if path.exists() else 0


def case(root, mode, stage):
    db = root/"run.sqlite"
    rt = make_runtime(db, mode)
    if mode == "transactional":
        with sqlite3.connect(db) as conn:
            conn.execute("CREATE TABLE committed (key TEXT PRIMARY KEY, amount INTEGER)")
    rid = rt.start("fault-test", policy_id="p")
    process = subprocess.run([sys.executable, __file__, "--child", str(db), mode, stage, rid],
                             capture_output=True, timeout=20)
    assert process.returncode == 73, process.stderr.decode(errors="replace")
    before = effects(db, mode)
    expected_before = int(stage == "after_effect_commit" or
                          (mode == "external" and stage == "after_tool_before_commit"))
    assert before == expected_before
    begin = time.perf_counter_ns()
    recovered = make_runtime(db, mode)
    result = recovered.resume(rid, policy, policy_id="p")
    recovery_ms = (time.perf_counter_ns()-begin)/1e6
    ambiguous = mode == "external" and stage in ("after_intent_commit", "after_tool_before_commit")
    expected = 0 if mode == "external" and stage == "after_intent_commit" else 1
    assert result.status.value == ("failed" if ambiguous else "succeeded")
    assert result.error_code == ("AMBIGUOUS_EFFECT" if ambiguous else None)
    assert recovered.ledger(rid)[0]["state"] == ("ambiguous" if ambiguous else "completed")
    assert effects(db, mode) == expected
    assert recovered.resume(rid, policy, policy_id="p") == result
    assert effects(db, mode) == expected
    from agent_runtime import replay_run
    assert replay_run(recovered.export_replay(rid)) == result
    with sqlite3.connect(db) as conn:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    return {"recovery_ms": recovery_ms, "status": result.status.value,
            "error_code": result.error_code, "effects_before_recovery": before,
            "effects_after_recovery": expected}


def run(n):
    matrix = []
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        for mode in MODES:
            for stage in STAGES:
                samples = []
                for i in range(n):
                    folder = root/f"{mode}-{stage}-{i}"
                    folder.mkdir()
                    samples.append(case(folder, mode, stage))
                matrix.append({"mode": mode, "stage": stage, "verified": n,
                               **{k:v for k,v in samples[0].items() if k!="recovery_ms"},
                               "median_recovery_ms": statistics.median(s["recovery_ms"] for s in samples)})
    return {"environment": {"python": platform.python_version(), "platform": platform.platform()},
            "iterations_per_case": n, "process_crashes_verified": len(matrix)*n,
            "duplicate_effects_observed": 0, "cases": matrix}


if __name__ == "__main__":
    if len(sys.argv)>1 and sys.argv[1]=="--child":
        child(*sys.argv[2:])
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--iterations", type=int, default=5)
        args = parser.parse_args()
        if args.iterations < 1:
            parser.error("positive iterations required")
        print(json.dumps(run(args.iterations), indent=2, allow_nan=False))
