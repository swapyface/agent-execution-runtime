import json
from pathlib import Path
import tempfile
import threading
import time
import unittest

from agent_runtime import (DurableRuntime, Finish, NodeSpec, Principal, SecurityPolicy,
                           Tool, ToolCall, ToolRule, TransactionalTool, Worker, WorkflowScheduler)


class Crash(BaseException):
    pass


class OrchestrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "workflow.sqlite"

    def worker(self, name, policy=lambda v: Finish("ok"), tools=None, security=None):
        return Worker(name, DurableRuntime(self.root / (name + ".sqlite"), tools or [],
                                           deployment_id=name, security=security), policy, "p")

    def scheduler(self, workers, **kwargs):
        return WorkflowScheduler(self.db, workers,
                                 allowed_workers=frozenset(w.worker_id for w in workers), **kwargs)

    def test_diamond_dependency_and_data_flow(self):
        def gather(v):
            data = json.loads(v.task)
            return Finish("|".join(x["answer"] for x in data["dependency_outputs"]) or data["task"])
        workers = [self.worker(x, gather) for x in ("a", "b", "c")]
        s = self.scheduler(workers)
        wid = s.start([NodeSpec("root", "a", "start"),
                       NodeSpec("left", "b", "left", ("root",)),
                       NodeSpec("right", "c", "right", ("root",)),
                       NodeSpec("join", "a", "merge", ("left", "right"))])
        result = s.resume(wid)
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(next(n.answer for n in result.nodes if n.node_id == "join"), "start|start")
        self.assertEqual(result, s.resume(wid))
        self.assertEqual(len({n.run_id for n in result.nodes}), 4)

    def test_reject_invalid_dags_and_worker_allowlist(self):
        w = self.worker("a")
        s = self.scheduler([w], max_nodes=2)
        for nodes in ([NodeSpec("x", "a", "task", ("x",))],
                      [NodeSpec("x", "a", "task", ("missing",))],
                      [NodeSpec("x", "other", "task")],
                      [NodeSpec("x", "a", "task"), NodeSpec("x", "a", "task")],
                      [NodeSpec("x", "a", "x", ("y",)), NodeSpec("y", "a", "y", ("x",))],
                      []):
            with self.subTest(nodes=nodes), self.assertRaises(ValueError):
                s.start(nodes)

    def test_concurrency_and_worker_slot_cap(self):
        guard = threading.Lock()
        active = 0
        peak = 0
        per_worker = {}
        def make_policy(name):
            def policy(v):
                nonlocal active, peak
                with guard:
                    active += 1
                    peak = max(peak, active)
                    per_worker[name] = per_worker.get(name, 0) + 1
                    if per_worker[name] != 1:
                        raise AssertionError("worker ran two tasks")
                time.sleep(.04)
                with guard:
                    active -= 1
                    per_worker[name] -= 1
                return Finish("ok")
            return policy
        workers = [self.worker(n, make_policy(n)) for n in ("a", "b", "c")]
        s = self.scheduler(workers, max_workers=2)
        result = s.resume(s.start([NodeSpec(str(i), "abc"[i % 3], "task") for i in range(9)]))
        self.assertEqual(result.status, "succeeded")
        self.assertEqual(peak, 2)

    def test_failure_propagates_only_to_descendants(self):
        def fail(v):
            raise RuntimeError("private exception")
        s = self.scheduler([self.worker("bad", fail), self.worker("good")])
        result = s.resume(s.start([NodeSpec("a", "bad", "bad"),
                                   NodeSpec("b", "good", "child", ("a",)),
                                   NodeSpec("c", "good", "independent"),
                                   NodeSpec("d", "good", "grandchild", ("b",))]))
        self.assertEqual(result.status, "failed")
        self.assertEqual({n.node_id: n.status for n in result.nodes},
                         {"a":"failed","b":"skipped","c":"succeeded","d":"skipped"})
        self.assertNotIn("private exception", repr(result))

    def test_restart_after_child_return_does_not_repeat_effect(self):
        calls = []
        tool = Tool("effect", {}, lambda: calls.append("effect") or 1)
        w = self.worker("a", lambda v: Finish("done") if v.observations else ToolCall("effect", {}), [tool])
        def fault(stage, key):
            if stage == "after_child_return":
                raise Crash
        s = self.scheduler([w], fault_hook=fault)
        wid = s.start([NodeSpec("a", "a", "task")])
        with self.assertRaises(Crash):
            s.resume(wid)
        self.assertEqual(calls, ["effect"])
        reopened = self.scheduler([w])
        self.assertEqual(reopened.resume(wid).status, "succeeded")
        self.assertEqual(calls, ["effect"])

    def test_restart_after_schedule_before_child_start(self):
        calls = []
        w = self.worker("a", lambda v: calls.append(1) or Finish("ok"))
        def fault(stage, key):
            if stage == "after_schedule_commit":
                raise Crash
        s = self.scheduler([w], fault_hook=fault)
        wid = s.start([NodeSpec("a", "a", "task")])
        with self.assertRaises(Crash):
            s.resume(wid)
        self.assertFalse(calls)
        self.assertEqual(self.scheduler([w]).resume(wid).status, "succeeded")
        self.assertEqual(calls, [1])

    def test_approval_pauses_and_independent_nodes_continue(self):
        agent = Principal("t", "agent", frozenset({"operator"}))
        reviewer = Principal("t", "reviewer", frozenset({"reviewer"}))
        rule = ToolRule("effect", frozenset({"operator"}), approver_roles=frozenset({"reviewer"}))
        sec = SecurityPolicy(agent, [rule])
        effects = []
        a = self.worker("a", lambda v: Finish("done") if v.observations else ToolCall("effect", {}),
                        [Tool("effect", {}, lambda: effects.append(1) or 1)], sec)
        b = self.worker("b", security=SecurityPolicy(Principal("t", "b", frozenset()), []))
        s = self.scheduler([a,b])
        wid = s.start([NodeSpec("a", "a", "task"), NodeSpec("b", "b", "independent"),
                       NodeSpec("c", "b", "dependent", ("a",))])
        result = s.resume(wid)
        self.assertEqual(result.status, "waiting_approval")
        self.assertEqual({n.node_id: n.status for n in result.nodes},
                         {"a":"waiting_approval","b":"succeeded","c":"pending"})
        self.assertFalse(effects)
        rid = next(n.run_id for n in result.nodes if n.node_id == "a")
        req = a.runtime.approval_request(rid)
        a.runtime.review(rid, req["approval_id"], reviewer=reviewer, digest=req["digest"], approve=True)
        self.assertEqual(self.scheduler([a,b]).resume(wid).status, "succeeded")
        self.assertEqual(effects, [1])

    def test_no_cross_tenant_or_unguarded_delegation(self):
        a = self.worker("a", security=SecurityPolicy(Principal("a", "agent", frozenset()), []))
        b = self.worker("b", security=SecurityPolicy(Principal("b", "agent", frozenset()), []))
        with self.assertRaises(ValueError):
            self.scheduler([a,b])
        with self.assertRaises(ValueError):
            self.scheduler([a,self.worker("c")])

    def test_budget_and_configuration_mismatch(self):
        w = self.worker("a", lambda v: Finish("x" * 100))
        s = self.scheduler([w], max_answer_bytes=20)
        wid = s.start([NodeSpec("a", "a", "task"), NodeSpec("b", "a", "next", ("a",))])
        result = s.resume(wid)
        self.assertEqual(result.nodes[0].error_code, "ANSWER_BUDGET")
        self.assertEqual(result.nodes[1].status, "skipped")
        with self.assertRaises(PermissionError):
            self.scheduler([w], max_answer_bytes=21).inspect(wid)

    def test_idempotent_child_start_binds_task_and_policy(self):
        w = self.worker("a")
        rid = w.runtime.start("task", policy_id="p", run_id="stable")
        self.assertEqual(w.runtime.start("task", policy_id="p", run_id="stable"), rid)
        with self.assertRaises(ValueError):
            w.runtime.start("other", policy_id="p", run_id="stable")
        with self.assertRaises(ValueError):
            w.runtime.start("task", policy_id="other", run_id="stable")

    def test_interrupted_worker_resumes_same_child(self):
        calls = []
        interrupted = []
        def hook(stage):
            if stage == "after_effect_commit" and not interrupted:
                interrupted.append(True)
                raise RuntimeError("transient")
        runtime = DurableRuntime(self.root / "child.sqlite",
                                 [Tool("effect", {}, lambda: calls.append(1) or 1)],
                                 deployment_id="child", fault_hook=hook)
        worker = Worker("a", runtime,
                        lambda v: Finish("done") if v.observations else ToolCall("effect", {}), "p")
        scheduler = self.scheduler([worker])
        wid = scheduler.start([NodeSpec("a", "a", "task")])
        first = scheduler.resume(wid)
        self.assertEqual(first.status, "interrupted")
        second = scheduler.resume(wid)
        self.assertEqual(second.status, "succeeded")
        self.assertEqual(first.nodes[0].run_id, second.nodes[0].run_id)
        self.assertEqual(calls, [1])

    def test_expanded_dependency_budget(self):
        w = self.worker("a", lambda v: Finish("x" * 500))
        s = self.scheduler([w], max_task_bytes=250, max_answer_bytes=1000)
        result = s.resume(s.start([NodeSpec("a", "a", "task"),
                                  NodeSpec("b", "a", "next", ("a",)),
                                  NodeSpec("c", "a", "next", ("b",))]))
        self.assertEqual(result.nodes[1].error_code, "TASK_BUDGET")
        self.assertEqual(result.nodes[2].status, "skipped")

    def test_second_coordinator_rejected(self):
        w = self.worker("a")
        s = self.scheduler([w])
        wid = s.start([NodeSpec("a", "a", "task")])
        with s._lock(wid):
            with self.assertRaises(RuntimeError):
                self.scheduler([w]).resume(wid)
        self.assertEqual(s.resume(wid).status, "succeeded")
