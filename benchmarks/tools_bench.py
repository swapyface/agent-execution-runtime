"""Measure individual trusted tool calls, process startup and MCP handshakes."""
import argparse
import json
from pathlib import Path
import platform
import statistics
import sys
import time

from agent_runtime import ProcessSpec, Tool, discover_tools, isolated_tool

SERVER = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "mcp_server.py"


def measure(fn, n):
    values = []
    for i in range(n + 3):
        start = time.perf_counter_ns()
        assert fn() == 42
        duration = (time.perf_counter_ns() - start) / 1e6
        if i >= 3:
            values.append(duration)
    ordered = sorted(values)
    return {"count": n, "median_ms": round(statistics.median(ordered), 6),
            "p95_ms": round(ordered[(95 * n + 99) // 100 - 1], 6)}


def run(n):
    local = Tool("inc", {"x": int}, lambda x: x + 1)
    process = isolated_tool("inc", {"x": int}, ProcessSpec((sys.executable, "-c",
        "import json,sys; print(json.dumps(json.load(sys.stdin)['x']+1))")))
    server = ProcessSpec((sys.executable, str(SERVER)))
    remote = discover_tools(server, server_id="bench", allowlist={"inc": "increment"})[0].tool
    return {"environment": {"python": platform.python_version(), "platform": platform.platform()},
            "workload": {"iterations": n, "warmup": 3, "argument": 41,
                         "mcp_session": "fresh initialize, paginated rediscovery, call"},
            "in_process": measure(lambda: local.handler(x=41), n),
            "subprocess": measure(lambda: process.handler(x=41), n),
            "mcp_stdio": measure(lambda: int(remote.handler(x=41)["content"][0]["text"]), n)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=50)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("iterations must be positive")
    print(json.dumps(run(args.iterations), indent=2))
