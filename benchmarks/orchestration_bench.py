"""Compare sequential and bounded parallel scheduling on local delayed workers."""
import argparse
import json
from pathlib import Path
import platform
import statistics
import tempfile
import threading
import time

from agent_runtime import DurableRuntime, Finish, NodeSpec, Worker, WorkflowScheduler


def stats(values):
    ordered = sorted(values)
    return {"count": len(values), "median_ms": round(statistics.median(values), 6),
            "p95_ms": round(ordered[(95 * len(values) + 99) // 100 - 1], 6)}


def run(n):
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        peak = 0
        active = 0
        lock = threading.Lock()
        def work(view):
            nonlocal peak, active
            with lock:
                active += 1
                peak = max(peak, active)
            try:
                time.sleep(.02)
                task = json.loads(view.task)
                return Finish(task["task"])
            finally:
                with lock:
                    active -= 1
        workers = [Worker(str(i), DurableRuntime(root / f"w{i}.sqlite", [],
                                                   deployment_id=f"worker{i}"), work, "p") for i in range(4)]
        allowed = frozenset(w.worker_id for w in workers)
        schedulers = {k: WorkflowScheduler(root / f"work{k}.sqlite", workers,
                                          allowed_workers=allowed, max_workers=k) for k in (1, 4)}
        plan = [NodeSpec(f"n{i}", str(i % 4), f"task-{i}") for i in range(8)]
        plan += [NodeSpec("join", "0", "join", tuple(x.node_id for x in plan))]
        samples = {k: [] for k in schedulers}
        peaks = {k: 0 for k in schedulers}
        for i in range(n + 2):
            for k, scheduler in schedulers.items():
                with lock:
                    peak = 0
                start = time.perf_counter_ns()
                result = scheduler.resume(scheduler.start(plan))
                elapsed = (time.perf_counter_ns() - start) / 1e6
                assert result.status == "succeeded" and all(x.status == "succeeded" for x in result.nodes)
                assert peak <= k
                if i >= 2:
                    samples[k].append(elapsed)
                    peaks[k] = max(peaks[k], peak)
        return {"environment": {"python": platform.python_version(), "platform": platform.platform()},
                "workload": {"iterations": n, "warmup": 2, "workers": 4, "fan_out": 8,
                             "join_nodes": 1, "simulated_wait_ms_per_node": 20,
                             "separate_worker_databases": True},
                "sequential": stats(samples[1]), "parallel": stats(samples[4]),
                "median_speedup": round(statistics.median(samples[1]) / statistics.median(samples[4]), 4),
                "observed_peak_sequential": peaks[1], "observed_peak_parallel": peaks[4],
                "successful_measured_nodes": 2 * n * len(plan)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=20)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("iterations must be positive")
    print(json.dumps(run(args.iterations), indent=2))
