import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from agent_runtime import (AgentRuntime, DurableRuntime, Event, Finish, NodeSpec,
                           Tool, ToolCall, Worker, WorkflowScheduler, replay_run,
                           run_report, verify_policy, workflow_report)


class TelemetryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.calls = []
        self.tool = Tool("private_tool", {"x": str}, self.handler)

    def handler(self, x):
        self.calls.append(x)
        return "secret-output"

    def policy(self, view):
        return Finish("secret-answer") if view.observations else ToolCall("private_tool", {"x": "secret-arg"})

    def runtime(self, file="runs.db", **kwargs):
        return DurableRuntime(self.root / file, [self.tool], deployment_id="test", **kwargs)

    def test_run_metrics_and_otlp(self):
        result = AgentRuntime([self.tool]).run("secret-task", self.policy)
        report = run_report(result)
        self.assertEqual(report.metrics["counts"]["policy.calls"], 2)
        self.assertEqual(report.metrics["counts"]["tool.finished"], 1)
        self.assertEqual(report.metrics["durations"]["agent.policy"]["count"], 2)
        spans = json.loads(report.otlp_json())["resourceSpans"][0]["scopeSpans"][0]["spans"]
        self.assertEqual(len(spans), 4)
        self.assertEqual(len({s["traceId"] for s in spans}), 1)
        for span in spans:
            self.assertEqual(len(span["traceId"]), 32)
            self.assertEqual(len(span["spanId"]), 16)
            self.assertLessEqual(int(span["startTimeUnixNano"]), int(span["endTimeUnixNano"]))
        self.assertTrue(all(s["parentSpanId"] == spans[0]["spanId"] for s in spans[1:]))
        self.assertNotIn("secret", report.otlp_json()+report.metrics_json())
        self.assertNotIn("private_tool", report.otlp_json()+report.metrics_json())
        self.assertEqual(report.otlp_json(), run_report(result).otlp_json())

    def test_legacy_and_incomplete(self):
        result = AgentRuntime([]).run("x", lambda _: Finish("yes"))
        legacy = replace(result, events=tuple(Event(e.sequence,e.kind,e.step,e.detail) for e in result.events))
        report = run_report(legacy)
        self.assertEqual(report.metrics["omitted_spans"], 1)
        self.assertNotIn("agent.run", report.metrics["durations"])
        runtime = self.runtime()
        rid = runtime.start("x", policy_id="p")
        report = run_report(runtime.inspect(rid))
        self.assertEqual(report.metrics["counts"]["run.running"], 1)
        self.assertEqual(report.metrics["omitted_spans"], 1)

    def test_replay_and_policy_verification(self):
        runtime = self.runtime(record_replay=True)
        rid = runtime.start("secret-task", policy_id="p")
        result = runtime.resume(rid, self.policy, policy_id="p")
        tape = runtime.export_replay(rid)
        rebuilt = replay_run(json.loads(json.dumps(tape)))
        self.assertEqual(result, rebuilt)
        self.assertEqual(verify_policy(tape, self.policy), ())
        self.assertEqual(verify_policy(tape, lambda _: Finish("wrong")), (1,2))
        self.assertEqual(self.calls, ["secret-arg"])
        tape["payload"]["result"]["answer"] = "changed"
        with self.assertRaises(ValueError):
            replay_run(tape)

    def test_recording_opt_in_and_terminal(self):
        runtime = self.runtime()
        rid = runtime.start("x", policy_id="p")
        runtime.resume(rid, self.policy, policy_id="p")
        with self.assertRaises(PermissionError):
            runtime.export_replay(rid)
        with self.assertRaises(PermissionError):
            self.runtime(record_replay=True).export_replay(rid)
        rt = self.runtime("opt.db", record_replay=True)
        with self.assertRaises(ValueError):
            rt.export_replay(rt.start("x", policy_id="p"))

    def test_crash_replay_only_committed_actions(self):
        def stop(stage):
            if stage == "after_intent_commit":
                raise RuntimeError("crash")
        rt = self.runtime(record_replay=True, fault_hook=stop)
        rid = rt.start("x", policy_id="p")
        with self.assertRaises(RuntimeError):
            rt.resume(rid, self.policy, policy_id="p")
        rt = self.runtime(record_replay=True)
        result = rt.resume(rid, self.policy, policy_id="p")
        self.assertEqual(result.error_code, "AMBIGUOUS_EFFECT")
        self.assertEqual(replay_run(rt.export_replay(rid)), result)
        self.assertEqual(self.calls, [])
        self.assertEqual(run_report(result).metrics["counts"]["tool.ambiguous"], 1)

    def test_workflow_trace_links(self):
        a = self.runtime("a.db")
        b = self.runtime("b.db")
        scheduler = WorkflowScheduler(self.root/"workflow.db",
            [Worker("a",a,self.policy,"p"), Worker("b",b,self.policy,"p")],
            allowed_workers=frozenset({"a","b"}))
        wid = scheduler.start([NodeSpec("one","a","secret-task"),NodeSpec("two","b","secret-task",("one",))])
        scheduler.resume(wid)
        rpt = workflow_report(scheduler,wid)
        spans = rpt.traces["resourceSpans"][0]["scopeSpans"][0]["spans"]
        self.assertEqual(rpt.metrics["counts"]["node.succeeded"],2)
        self.assertEqual(rpt.metrics["counts"]["runs"],2)
        self.assertEqual(len(spans),11)
        self.assertEqual(len({s["traceId"] for s in spans}),1)
        index = {s["spanId"]:s for s in spans}
        self.assertEqual(len(index),len(spans))
        for s in spans[1:]:
            parent = index[s["parentSpanId"]]
            self.assertIn(parent["name"],{"agent.workflow","agent.node","agent.run"})
        self.assertNotIn("secret",rpt.otlp_json())
        self.assertEqual(rpt.otlp_json(),workflow_report(scheduler,wid).otlp_json())

    def test_policy_exception_and_rejected_tool_replay(self):
        rt = self.runtime(record_replay=True)
        def bad(view):
            if not view.observations:
                return ToolCall("unknown", {})
            raise RuntimeError("private exception")
        rid = rt.start("x",policy_id="p")
        result = rt.resume(rid,bad,policy_id="p")
        tape = rt.export_replay(rid)
        self.assertEqual(replay_run(tape),result)
        self.assertEqual(verify_policy(tape,bad),())
        self.assertNotIn("private exception",json.dumps(tape))
        self.assertEqual(run_report(result).metrics["counts"]["tool.rejected"],1)
