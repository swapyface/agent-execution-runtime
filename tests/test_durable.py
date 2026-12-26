import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor

from agent_runtime import DurableRuntime, Finish, RunStatus, Tool, ToolCall, TransactionalTool


class Crash(BaseException):
    pass


def policy(view):
    if not view.observations:
        return ToolCall("credit", {"amount": 5})
    return Finish("done")


def credit(conn, key, amount):
    conn.execute("CREATE TABLE IF NOT EXISTS credits (key TEXT PRIMARY KEY, amount INTEGER)")
    conn.execute("INSERT INTO credits VALUES (?,?)", (key, amount))
    return amount


def crash_at(stage):
    def hook(actual):
        if actual == stage:
            raise Crash(stage)
    return hook


class DurableTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "runtime.sqlite"

    def runtime(self, *, hook=None, tools=None, **kwargs):
        return DurableRuntime(self.db, tools if tools is not None else
                              [TransactionalTool("credit", {"amount": int}, credit)],
                              deployment_id="test-v1", fault_hook=hook, **kwargs)

    def count(self):
        with sqlite3.connect(self.db) as conn:
            try:
                return conn.execute("SELECT COUNT(*) FROM credits").fetchone()[0]
            except sqlite3.OperationalError:
                return 0

    def test_transactional_crash_boundaries(self):
        for stage in ["before_checkpoint_commit", "after_intent_commit",
                      "after_tool_before_commit", "after_effect_commit"]:
            with self.subTest(stage=stage):
                self.db = Path(self.tmp.name) / f"{stage}.sqlite"
                runtime = self.runtime(hook=crash_at(stage))
                rid = runtime.start("task", policy_id="p")
                with self.assertRaises(Crash):
                    runtime.resume(rid, policy, policy_id="p")
                self.assertEqual(self.count(), int(stage == "after_effect_commit"))
                recovered = self.runtime()
                result = recovered.resume(rid, policy, policy_id="p")
                self.assertEqual((result.status, result.steps, self.count()),
                                 (RunStatus.SUCCEEDED, 2, 1))
                self.assertEqual(recovered.ledger(rid)[0]["state"], "completed")
                self.assertEqual(result, recovered.resume(rid, policy, policy_id="p"))
                self.assertEqual([e.sequence for e in result.events], list(range(len(result.events))))

    def test_real_process_exit_mid_transaction(self):
        code = """
import os, sys
from agent_runtime import DurableRuntime, TransactionalTool, ToolCall
def handler(conn, key, amount):
    conn.execute('CREATE TABLE IF NOT EXISTS credits (key TEXT PRIMARY KEY, amount INTEGER)')
    conn.execute('INSERT INTO credits VALUES (?,?)', (key,amount))
    return amount
def hook(stage):
    if stage == 'after_tool_before_commit':
        os._exit(73)
r=DurableRuntime(sys.argv[1],[TransactionalTool('credit',{'amount':int},handler)],
                 deployment_id='test-v1',fault_hook=hook)
r.resume(sys.argv[2],lambda v: ToolCall('credit',{'amount':5}),policy_id='p')
"""
        runtime = self.runtime()
        rid = runtime.start("task", policy_id="p")
        child = subprocess.run([sys.executable, "-c", code, str(self.db), rid],
                               timeout=15, capture_output=True)
        self.assertEqual(child.returncode, 73, child.stderr.decode())
        self.assertEqual(self.count(), 0)
        self.assertEqual(self.runtime().resume(rid, policy, policy_id="p").status,
                         RunStatus.SUCCEEDED)
        self.assertEqual(self.count(), 1)

    def test_external_crash_never_redelivered(self):
        calls = []
        tool = Tool("credit", {"amount": int}, lambda amount: calls.append(amount) or amount)
        r = self.runtime(tools=[tool], hook=crash_at("after_tool_before_commit"))
        rid = r.start("task", policy_id="p")
        with self.assertRaises(Crash):
            r.resume(rid, policy, policy_id="p")
        other = self.runtime(tools=[tool])
        result = other.resume(rid, policy, policy_id="p")
        self.assertEqual((result.status, result.error_code, calls),
                         (RunStatus.FAILED, "AMBIGUOUS_EFFECT", [5]))
        self.assertEqual(other.ledger(rid)[0]["state"], "ambiguous")
        self.assertEqual(result, other.resume(rid, policy, policy_id="p"))

    def test_external_intent_only_conservatively_fails(self):
        calls = []
        tool = Tool("credit", {"amount": int}, lambda amount: calls.append(amount) or amount)
        r = self.runtime(tools=[tool], hook=crash_at("after_intent_commit"))
        rid = r.start("task", policy_id="p")
        with self.assertRaises(Crash):
            r.resume(rid, policy, policy_id="p")
        result = self.runtime(tools=[tool]).resume(rid, policy, policy_id="p")
        self.assertEqual(result.error_code, "AMBIGUOUS_EFFECT")
        self.assertEqual(calls, [])

    def test_external_success(self):
        calls = []
        tool = Tool("credit", {"amount": int}, lambda amount: calls.append(amount) or amount)
        r = self.runtime(tools=[tool])
        rid = r.start("task", policy_id="p")
        result = r.resume(rid, policy, policy_id="p")
        self.assertEqual(result.status, RunStatus.SUCCEEDED)
        self.assertEqual(calls, [5])
        self.assertEqual(result, r.resume(rid, policy, policy_id="p"))
        self.assertEqual(calls, [5])

    def test_external_error_fails_closed(self):
        def fail(amount):
            raise RuntimeError("secret")
        r = self.runtime(tools=[Tool("credit", {"amount": int}, fail)])
        rid = r.start("task", policy_id="p")
        result = r.resume(rid, policy, policy_id="p")
        self.assertEqual(result.error_code, "EXTERNAL_OUTCOME_UNKNOWN")
        self.assertNotIn("secret", repr(result))
        self.assertEqual(r.ledger(rid)[0]["state"], "ambiguous")

    def test_transactional_invalid_result_rolls_back(self):
        def invalid(conn, key, amount):
            credit(conn, key, amount)
            return object()
        r = self.runtime(tools=[TransactionalTool("credit", {"amount": int}, invalid)])
        rid = r.start("task", policy_id="p")
        result = r.resume(rid, policy, policy_id="p")
        self.assertEqual(result.observations[0].error_code, "INVALID_RESULT")
        self.assertEqual(self.count(), 0)

    def test_transactional_handler_error_rolls_back(self):
        def fail(conn, key, amount):
            credit(conn, key, amount)
            raise ValueError("secret")
        r = self.runtime(tools=[TransactionalTool("credit", {"amount": int}, fail)])
        rid = r.start("task", policy_id="p")
        result = r.resume(rid, policy, policy_id="p")
        self.assertEqual(result.observations[0].error_code, "TOOL_ERROR")
        self.assertEqual(self.count(), 0)

    def test_budget_persists_and_invalid_tool_not_dispatched(self):
        r = self.runtime(max_tool_calls=1)
        rid = r.start("task", policy_id="p")
        result = r.resume(rid, lambda v: ToolCall("unknown", {}), policy_id="p")
        self.assertEqual((result.status, result.error_code, result.steps),
                         (RunStatus.EXHAUSTED, "TOOL_BUDGET", 2))
        self.assertEqual(r.ledger(rid), [])

    def test_budget_after_recovery(self):
        r = self.runtime(hook=crash_at("after_effect_commit"), max_tool_calls=1)
        rid = r.start("task", policy_id="p")
        with self.assertRaises(Crash):
            r.resume(rid, policy, policy_id="p")
        recovered = self.runtime(max_tool_calls=1)
        result = recovered.resume(rid, lambda v: ToolCall("credit", {"amount": 2}), policy_id="p")
        self.assertEqual(result.error_code, "TOOL_BUDGET")
        self.assertEqual(self.count(), 1)

    def test_configuration_mismatch(self):
        r = self.runtime()
        rid = r.start("task", policy_id="p")
        with self.assertRaises(ValueError):
            r.resume(rid, policy, policy_id="other")
        with self.assertRaises(ValueError):
            self.runtime(max_steps=9).resume(rid, policy, policy_id="p")
        self.assertEqual(r.inspect(rid).steps, 0)

    def test_two_resume_workers_same_effect(self):
        r = self.runtime()
        rid = r.start("task", policy_id="p")
        runtimes = [self.runtime(), self.runtime()]
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda rt: rt.resume(rid, policy, policy_id="p"), runtimes))
        self.assertEqual(results[0], results[1])
        self.assertEqual(self.count(), 1)

    def test_step_budget_and_no_ledger_for_bad_args(self):
        r = self.runtime(max_steps=1)
        rid = r.start("task", policy_id="p")
        result = r.resume(rid, lambda v: ToolCall("credit", {"amount": True}), policy_id="p")
        self.assertEqual(result.error_code, "STEP_BUDGET")
        self.assertEqual(result.observations[0].error_code, "INVALID_ARGUMENTS")
        self.assertEqual(r.ledger(rid), [])

    def test_unknown_run_and_schema(self):
        r = self.runtime()
        with self.assertRaises(KeyError):
            r.inspect("missing")
        with sqlite3.connect(self.db) as conn:
            conn.execute("PRAGMA user_version=99")
        with self.assertRaises(ValueError):
            self.runtime()
