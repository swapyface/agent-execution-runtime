import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest

from agent_runtime import (AgentRuntime, DurableRuntime, Finish, MCPError, ProcessError,
                           ProcessSpec, RegisteredTool, RunStatus, Tool, ToolCall,
                           ToolRegistry, discover_tools, isolated_tool)


SERVER = Path(__file__).parent / "fixtures" / "mcp_server.py"


def spec(code, **kwargs):
    return ProcessSpec((sys.executable, "-c", code), **kwargs)


def mcp_spec(mode="normal", *args):
    return ProcessSpec((sys.executable, str(SERVER.resolve()), mode, *args))


def select_mcp(mode="normal", *args):
    return discover_tools(mcp_spec(mode, *args), server_id="test",
                          allowlist={"inc": "increment"})


class RegistryTests(unittest.TestCase):
    def test_explicit_selection_and_stable_fingerprint(self):
        a = RegisteredTool(Tool("a", {}, lambda: 1), "local", "1")
        b = RegisteredTool(Tool("b", {}, lambda: 2), "local", "1")
        r = ToolRegistry([a, b])
        self.assertEqual(r.fingerprint(), ToolRegistry([b, a]).fingerprint())
        self.assertEqual([t.name for t in r.select(["b"])], ["b"])
        self.assertEqual(r.describe()[0]["origin"], "local")
        for names in [["missing"], ["a", "a"]]:
            with self.assertRaises(ValueError):
                r.select(names)
        with self.assertRaises(ValueError):
            ToolRegistry([a, a])


@unittest.skipUnless(os.name == "posix", "POSIX process boundary")
class ProcessTests(unittest.TestCase):
    def test_environment_and_workdir(self):
        tool = isolated_tool("inspect", {}, spec(
            "import json, os, sys; json.load(sys.stdin); "
            "print(json.dumps({'secret':os.getenv('AGENT_TEST_SECRET'), 'cwd':os.getcwd(), 'home':os.getenv('HOME')}))"))
        os.environ["AGENT_TEST_SECRET"] = "hidden"
        try:
            result = tool.handler()
        finally:
            del os.environ["AGENT_TEST_SECRET"]
        self.assertIsNone(result["secret"])
        self.assertEqual(result["cwd"], result["home"])
        self.assertFalse(Path(result["cwd"]).exists())

    def test_json_roundtrip_and_no_argument_shell_expansion(self):
        t = isolated_tool("echo", {"value": str}, spec(
            "import json,sys; print(json.dumps(json.load(sys.stdin)))"))
        literal = "$(echo not-executed); |"
        self.assertEqual(t.handler(value=literal), {"value": literal})

    def test_timeout_and_output_limit(self):
        cases = [
            spec("import time; time.sleep(10)", timeout=.15),
            spec("print('x' * 100000, flush=True)", max_message_bytes=512),
            spec("print('not json', flush=True)"),
            spec("print('{\\\"x\\\":1,\\\"x\\\":2}', flush=True)"),
            spec("print('1e999', flush=True)"),
            spec("raise SystemExit(7)")
        ]
        for config in cases:
            with self.subTest(config=config), self.assertRaises(ProcessError):
                isolated_tool("t", {}, config).handler()

    def test_input_limit_and_invalid_spec(self):
        t = isolated_tool("t", {"x": str}, spec("import time; time.sleep(10)",
                                                  max_message_bytes=128))
        with self.assertRaises(ProcessError):
            t.handler(x="x" * 200)
        with self.assertRaises(ValueError):
            ProcessSpec(("python",))
        with self.assertRaises(ValueError):
            ProcessSpec((sys.executable,), timeout=float("nan"))

    def test_write_deadline(self):
        t = isolated_tool("t", {"x": str}, spec("import time; time.sleep(10)",
                                                  timeout=.15, max_message_bytes=65536))
        with self.assertRaisesRegex(ProcessError, "deadline"):
            t.handler(x="x" * 60000)

    def test_group_cleanup(self):
        with tempfile.TemporaryDirectory() as d:
            marker = str(Path(d) / "marker")
            worker = ("import subprocess,sys,time;"
                      "subprocess.Popen([sys.executable,'-c',"
                      "'import time,sys; from pathlib import Path; time.sleep(.6); Path(sys.argv[1]).touch()',"
                      "sys.argv[1]]); time.sleep(10)")
            tool = isolated_tool("t", {}, ProcessSpec((sys.executable, "-c", worker, marker), timeout=.2))
            with self.assertRaises(ProcessError):
                tool.handler()
            time.sleep(.7)
            self.assertFalse(Path(marker).exists())

    def test_runtime_error_observation(self):
        t = isolated_tool("t", {}, spec("raise SystemExit(7)"))
        result = AgentRuntime([t]).run("test", lambda v:
            ToolCall("t", {}) if not v.observations else Finish("handled"))
        self.assertEqual(result.observations[0].error_code, "TOOL_ERROR")


@unittest.skipUnless(os.name == "posix", "POSIX MCP stdio")
class MCPTests(unittest.TestCase):
    def test_paginated_discovery_and_call(self):
        entries = select_mcp()
        registry = ToolRegistry(entries)
        self.assertEqual([x["name"] for x in registry.describe()], ["inc"])
        tool = registry.select(["inc"])[0]
        self.assertEqual(tool.handler(x=2), {"content": [{"type": "text", "text": "3"}]})
        with self.assertRaises(ValueError):
            registry.select(["hidden"])
        with self.assertRaises(ValueError):
            tool.validate({"x": True})

    def test_missing_tool_and_protocol_failures(self):
        for mode in ("version", "wrongid", "cursor", "unsupported"):
            with self.subTest(mode=mode), self.assertRaises(MCPError):
                select_mcp(mode)
        with self.assertRaises(MCPError):
            discover_tools(mcp_spec(), server_id="test", allowlist={"other": "absent"})

    def test_tool_errors_and_list_change(self):
        for mode in ("error", "changed"):
            with self.subTest(mode=mode), self.assertRaises(MCPError):
                select_mcp(mode)[0].tool.handler(x=2)

    def test_schema_drift_fails_before_call(self):
        with tempfile.TemporaryDirectory() as d:
            marker = Path(d) / "flag"
            tool = select_mcp("drift", str(marker))[0].tool
            marker.touch()
            with self.assertRaisesRegex(MCPError, "schema changed"):
                tool.handler(x=2)

    def test_durable_runtime_external_mode(self):
        with tempfile.TemporaryDirectory() as d:
            registry = ToolRegistry(select_mcp())
            runtime = DurableRuntime(Path(d) / "db", registry.select(["inc"]),
                                     deployment_id=registry.fingerprint())
            rid = runtime.start("increment", policy_id="p")
            r = runtime.resume(rid, lambda v:
                ToolCall("inc", {"x": 2}) if not v.observations else Finish("done"), policy_id="p")
            self.assertEqual(r.status, RunStatus.SUCCEEDED)
            self.assertTrue(r.observations[0].ok)
            self.assertEqual(runtime.ledger(rid)[0]["mode"], "external")
