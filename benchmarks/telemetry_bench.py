"""Paired offline measurements for replay recording and snapshot telemetry."""
import argparse
import json
import platform
import statistics
import tempfile
import time
from pathlib import Path

from agent_runtime import DurableRuntime, Finish, Tool, ToolCall, replay_run, run_report


def stats(samples):
    ordered = sorted(samples)
    return {"median_ms": round(statistics.median(samples), 6),
            "p95_ms": round(ordered[(95*len(samples)+99)//100-1], 6)}


def run(n):
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        tool = Tool("double", {"x": int}, lambda x: x*2)
        plain = DurableRuntime(root/"plain.db", [tool], deployment_id="bench")
        record = DurableRuntime(root/"record.db", [tool], deployment_id="bench", record_replay=True)
        samples = {k: [] for k in ("baseline", "recording", "telemetry", "replay_export_and_playback")}
        sizes = []
        for i in range(n+2):
            def policy(v):
                return Finish(v.observations[0].payload_json) if v.observations else ToolCall("double", {"x": i})
            timings = {}
            for name, runtime in (("baseline", plain), ("recording", record)) if i%2==0 else (("recording", record), ("baseline", plain)):
                start = time.perf_counter_ns()
                result = runtime.resume(runtime.start("double", policy_id="p"), policy, policy_id="p")
                timings[name] = (time.perf_counter_ns()-start)/1e6
                assert result.answer == str(i*2)
                if runtime is record:
                    captured = result
            start = time.perf_counter_ns()
            report = run_report(captured)
            out = report.otlp_json().encode()
            metrics = report.metrics_json().encode()
            timings["telemetry"] = (time.perf_counter_ns()-start)/1e6
            start = time.perf_counter_ns()
            tape = record.export_replay(captured.run_id)
            encoded = json.dumps(tape).encode()
            assert replay_run(json.loads(encoded)) == captured
            timings["replay_export_and_playback"] = (time.perf_counter_ns()-start)/1e6
            if i >= 2:
                for k,v in timings.items():
                    samples[k].append(v)
                sizes.append((len(out),len(metrics),len(encoded)))
        return {"environment": {"python": platform.python_version(), "platform": platform.platform()},
                "workload": {"iterations": n, "warmup": 2, "policy_calls_per_run": 2,
                             "tool_calls_per_run": 1, "network": False},
                **{k:stats(v) for k,v in samples.items()},
                "recording_median_delta_percent": round((statistics.median(samples["recording"])/
                    statistics.median(samples["baseline"])-1)*100, 3),
                "median_bytes": dict(zip(("otlp_trace","metrics","replay_tape"),
                    [statistics.median(v) for v in zip(*sizes)])),
                "verified_replays": n}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=100)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("iterations must be positive")
    print(json.dumps(run(args.iterations), indent=2))
