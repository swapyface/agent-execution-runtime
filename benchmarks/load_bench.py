"""Bounded closed-loop load, controlled overload, and local resource profiling."""
import argparse
from concurrent.futures import wait, FIRST_COMPLETED
import cProfile
from dataclasses import asdict
import json
import math
from pathlib import Path
import platform
import pstats
import resource
import sqlite3
import statistics
import tempfile
import threading
import time
import tracemalloc

from agent_runtime import BoundedExecutor, DurableRuntime, Finish, OverloadedError, ToolCall, TransactionalTool


def policy(view):
    return Finish("ok") if view.observations else ToolCall("credit", {"amount": 1})


def credit(conn, key, amount):
    conn.execute("INSERT INTO credits VALUES (?,?)", (key, amount))
    return amount


def runtime(path):
    rt = DurableRuntime(path, [TransactionalTool("credit", {"amount": int}, credit)],
                        deployment_id="load-v1")
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE credits (key TEXT PRIMARY KEY, amount INTEGER)")
    return rt


def execute(rt):
    result = rt.resume(rt.start("credit", policy_id="p"), policy, policy_id="p")
    assert result.status.value == "succeeded" and result.observations[0].ok
    return result


def count(path):
    with sqlite3.connect(path) as conn:
        return conn.execute("SELECT COUNT(*), COALESCE(SUM(amount),0) FROM credits").fetchone()


def latency(samples):
    ordered = sorted(samples)
    return {"p50_ms": statistics.median(ordered),
            **{f"p{p}_ms": ordered[math.ceil(p*len(ordered)/100)-1] for p in (95,99)}}


def load_case(root, jobs, workers, sharded):
    paths = [root/f"{i}.sqlite" for i in range(workers if sharded else 1)]
    runtimes = [runtime(p) for p in paths]
    # One warmup per database, excluded from measurements.
    for rt in runtimes:
        execute(rt)
    pending, delays = {}, []
    offered = 0
    with BoundedExecutor(workers, workers) as pool:
        start = time.perf_counter()
        cpu_start = time.process_time()
        while offered < jobs or pending:
            while offered < jobs and len(pending) < 2*workers:
                rt = runtimes[offered % len(runtimes)]
                enqueued = time.perf_counter()
                def job(rt=rt, enqueued=enqueued):
                    execute(rt)
                    return (time.perf_counter()-enqueued)*1000
                f = pool.submit(job)
                pending[f] = True
                offered += 1
            done, _ = wait(pending, timeout=30, return_when=FIRST_COMPLETED)
            if not done:
                raise TimeoutError("load benchmark stalled")
            for f in done:
                delays.append(f.result())
                del pending[f]
        elapsed = time.perf_counter()-start
        cpu_seconds = time.process_time()-cpu_start
        metrics = pool.metrics()
    expected = jobs + len(paths)
    totals = [count(p) for p in paths]
    assert sum(x[0] for x in totals) == expected == sum(x[1] for x in totals)
    assert metrics.completed == jobs and metrics.rejected == metrics.failed == metrics.cancelled == 0
    assert metrics.outstanding == 0 and metrics.peak_active <= workers
    assert metrics.peak_outstanding <= 2*workers
    return {"workers": workers, "database_layout": "sharded" if sharded else "shared",
            "completed": jobs, "elapsed_seconds": elapsed, "runs_per_second": jobs/elapsed,
            "latency": latency(delays), "process_cpu_seconds": cpu_seconds,
            "database_bytes": sum(p.stat().st_size for p in paths),
            "admission": asdict(metrics), "verified_effects_including_warmup": expected}


def overload_case(workers=4, extra=4, offers=100):
    gate = threading.Event()
    accepted, rejected = [], 0
    with BoundedExecutor(workers, extra) as pool:
        try:
            for _ in range(offers):
                try:
                    accepted.append(pool.submit(gate.wait, 10))
                except OverloadedError:
                    rejected += 1
            assert len(accepted) == min(offers, workers+extra)
            assert rejected == offers-len(accepted)
        finally:
            gate.set()
        assert all(f.result(10) for f in accepted)
        assert pool.submit(lambda: "ready").result(10) == "ready"
        metrics = pool.metrics()
        assert metrics.outstanding == 0 and metrics.rejected == rejected
    return {"offered": offers, "accepted": len(accepted), "rejected": rejected,
            "post_overload_probe_succeeded": True, "capacity": workers+extra,
            "peak_outstanding": metrics.peak_outstanding}


def profile_case(root, n):
    rt = runtime(root/"profile.sqlite")
    execute(rt)
    prof = cProfile.Profile()
    prof.enable()
    for _ in range(n):
        execute(rt)
    prof.disable()
    stats = pstats.Stats(prof)
    rows = sorted(stats.stats.items(), key=lambda item: item[1][3], reverse=True)[:12]
    top = [{"function": f"{Path(key[0]).name}:{key[1]}:{key[2]}",
            "calls": val[1], "self_seconds": val[2], "cumulative_seconds": val[3]}
           for key,val in rows]
    # Separate heap run so tracing does not contaminate the CPU profile.
    tracemalloc.start()
    try:
        for _ in range(n):
            execute(rt)
        current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert count(root/"profile.sqlite") == (2*n+1,2*n+1)
    return {"profile_runs": n, "heap_runs": n, "top_cumulative": top,
            "python_heap_current_bytes": current, "python_heap_peak_bytes": peak,
            "process_peak_rss_kib_linux": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}


def run(jobs, worker_counts, profile_runs):
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        cases = []
        for workers in worker_counts:
            for sharded in ([False, True] if workers > 1 else [False]):
                folder = root/f"{workers}-{sharded}"
                folder.mkdir()
                cases.append(load_case(folder, jobs, workers, sharded))
        return {"environment": {"python": platform.python_version(), "sqlite": sqlite3.sqlite_version,
                                "platform": platform.platform()},
                "workload": {"jobs_per_case": jobs, "policy_calls": 2, "transactional_tool_calls": 1,
                             "closed_loop": True, "network": False},
                "load": cases, "overload": overload_case(), "profile": profile_case(root, profile_runs)}


def check_thresholds(report, min_throughput=None, max_p99=None):
    for case in report["load"]:
        if min_throughput is not None and case["runs_per_second"] < min_throughput:
            raise SystemExit("throughput regression: below configured minimum")
        if max_p99 is not None and case["latency"]["p99_ms"] > max_p99:
            raise SystemExit("latency regression: above configured maximum")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=200)
    parser.add_argument("--workers", type=int, nargs="+", default=[1,4,8])
    parser.add_argument("--profile-runs", type=int, default=30)
    parser.add_argument("--min-throughput", type=float)
    parser.add_argument("--max-p99-ms", type=float)
    args = parser.parse_args()
    if min(args.jobs, args.profile_runs, *args.workers) < 1:
        parser.error("positive workloads required")
    for threshold in (args.min_throughput, args.max_p99_ms):
        if threshold is not None and (not math.isfinite(threshold) or threshold <= 0):
            parser.error("thresholds must be finite and positive")
    result = run(args.jobs, args.workers, args.profile_runs)
    print(json.dumps(result, indent=2, allow_nan=False))
    check_thresholds(result, args.min_throughput, args.max_p99_ms)
