import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

path = Path(__file__).resolve().parents[1] / "examples" / "api_smoke.py"
spec = importlib.util.spec_from_file_location("api_smoke", path)
smoke = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke)


class SmokeReadinessTests(unittest.TestCase):
    def test_transient_container_startup_reset(self):
        with patch.object(smoke, "request", side_effect=[ConnectionResetError(), b"ok"]) as request:
            with patch.object(smoke.time, "sleep"):
                smoke.wait_ready("http://localhost")
        self.assertEqual(request.call_count, 2)
