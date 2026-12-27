"""Verify configurable performance gates without relying on CI machine speed."""
import importlib.util
from pathlib import Path
import unittest

path = Path(__file__).resolve().parents[1] / "benchmarks" / "load_bench.py"
spec = importlib.util.spec_from_file_location("load_bench", path)
load_bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(load_bench)


class PerformanceGateTests(unittest.TestCase):
    def test_gate_pass_and_fail(self):
        report = {"load": [{"runs_per_second": 100, "latency": {"p99_ms": 10}},
                           {"runs_per_second": 50, "latency": {"p99_ms": 20}}]}
        load_bench.check_thresholds(report, 50, 20)
        with self.assertRaisesRegex(SystemExit, "throughput regression"):
            load_bench.check_thresholds(report, 51, None)
        with self.assertRaisesRegex(SystemExit, "latency regression"):
            load_bench.check_thresholds(report, None, 19)
