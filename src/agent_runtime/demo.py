"""Offline deterministic example."""
import json
from dataclasses import asdict
from .core import AgentRuntime, Finish, Tool, ToolCall, View


def main() -> None:
    def policy(view: View):
        if not view.observations:
            return ToolCall("add", {"left": 17, "right": 25})
        return Finish(f"Result: {json.loads(view.observations[-1].payload_json)}")

    runtime = AgentRuntime([Tool("add", {"left": int, "right": int},
                                 lambda left, right: left + right)])
    result = runtime.run("Add 17 and 25", policy)
    print(json.dumps(asdict(result), indent=2))


if __name__ == "__main__":
    main()
