import json
import unittest
from agent_runtime import AgentRuntime, Finish, RunStatus, Tool, ToolCall


class RuntimeTests(unittest.TestCase):
    def make_runtime(self, handler=lambda x: x + 1, **kwargs):
        return AgentRuntime([Tool("inc", {"x": int}, handler)], **kwargs)

    def test_success_and_trace(self):
        r = self.make_runtime().run("increment", lambda v:
            ToolCall("inc", {"x": 2}) if not v.observations else
            Finish(str(json.loads(v.observations[0].payload_json))))
        self.assertEqual((r.status, r.steps, r.answer), (RunStatus.SUCCEEDED, 2, "3"))
        self.assertEqual([e.sequence for e in r.events], list(range(len(r.events))))
        self.assertEqual([e.kind for e in r.events], ["run_started", "policy_called",
            "tool_started", "tool_finished", "policy_called", "run_closed"])

    def test_invalid_arguments_and_unknown_tools_do_not_execute(self):
        calls = []
        actions = iter([ToolCall("missing", {}), ToolCall("inc", {"x": True}),
                        ToolCall("inc", {"x": 1, "extra": 0}), Finish("recovered")])
        r = self.make_runtime(lambda x: calls.append(x)).run("task", lambda v: next(actions))
        self.assertFalse(calls)
        self.assertEqual([o.error_code for o in r.observations],
                         ["UNKNOWN_TOOL", "INVALID_ARGUMENTS", "INVALID_ARGUMENTS"])
        self.assertEqual(r.status, RunStatus.SUCCEEDED)

    def test_step_budget(self):
        r = self.make_runtime(max_steps=2).run("task", lambda v: ToolCall("inc", {"x": 1}))
        self.assertEqual((r.status, r.steps, r.error_code),
                         (RunStatus.EXHAUSTED, 2, "STEP_BUDGET"))

    def test_tool_budget_counts_rejections(self):
        r = self.make_runtime(max_tool_calls=1).run("task", lambda v: ToolCall("missing", {}))
        self.assertEqual(r.error_code, "TOOL_BUDGET")
        self.assertEqual(len(r.observations), 1)

    def test_finish_allowed_after_tool_budget(self):
        r = self.make_runtime(max_tool_calls=1).run("task", lambda v:
            ToolCall("inc", {"x": 1}) if not v.observations else Finish("done"))
        self.assertEqual(r.status, RunStatus.SUCCEEDED)

    def test_tool_error_redacted_and_recoverable(self):
        def broken(x):
            raise RuntimeError("SECRET")
        r = self.make_runtime(broken).run("task", lambda v:
            ToolCall("inc", {"x": 1}) if not v.observations else Finish("fallback"))
        self.assertEqual(r.observations[0].error_code, "TOOL_ERROR")
        self.assertNotIn("SECRET", repr(r))
        self.assertEqual(r.status, RunStatus.SUCCEEDED)

    def test_policy_error_terminal(self):
        def broken(v):
            raise RuntimeError("SECRET")
        r = self.make_runtime().run("task", broken)
        self.assertEqual((r.status, r.error_code), (RunStatus.FAILED, "POLICY_ERROR"))
        self.assertNotIn("SECRET", repr(r))

    def test_invalid_action(self):
        r = self.make_runtime().run("task", lambda v: None)
        self.assertEqual(r.error_code, "INVALID_ACTION")

    def test_invalid_finish(self):
        r = self.make_runtime().run("task", lambda v: Finish(""))
        self.assertEqual(r.error_code, "INVALID_FINISH")

    def test_invalid_results(self):
        for value in [float("nan"), object(), "large string"]:
            with self.subTest(value=value):
                r = self.make_runtime(lambda x: value, max_result_bytes=4).run("task", lambda v:
                    ToolCall("inc", {"x": 1}) if not v.observations else Finish("fallback"))
                self.assertEqual(r.observations[0].error_code, "INVALID_RESULT")

    def test_input_mutation_isolation(self):
        original = {"items": [1]}
        def mutate(items):
            items.append(2)
            return items
        runtime = AgentRuntime([Tool("mutate", {"items": list}, mutate)])
        r = runtime.run("task", lambda v:
            ToolCall("mutate", original) if not v.observations else Finish("done"))
        self.assertEqual(original, {"items": [1]})
        self.assertEqual(json.loads(r.observations[0].payload_json), [1, 2])

    def test_runs_are_isolated(self):
        runtime = self.make_runtime()
        a = runtime.run("one", lambda v: Finish(str(len(v.observations))))
        b = runtime.run("two", lambda v: Finish(str(len(v.observations))))
        self.assertNotEqual(a.run_id, b.run_id)
        self.assertEqual((a.answer, b.answer), ("0", "0"))

    def test_configuration_validation(self):
        for kwargs in [{"max_steps": 0}, {"max_tool_calls": True}, {"max_result_bytes": -1}]:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                self.make_runtime(**kwargs)
        with self.assertRaises(ValueError):
            AgentRuntime([Tool("dup", {}, lambda: 1), Tool("dup", {}, lambda: 2)])

    def test_invalid_task(self):
        with self.assertRaises(ValueError):
            self.make_runtime().run("  ", lambda v: Finish("done"))


if __name__ == "__main__":
    unittest.main()
