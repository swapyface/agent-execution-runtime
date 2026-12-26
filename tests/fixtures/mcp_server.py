"""Deterministic MCP 2025-03-26 test peer (not an SDK implementation)."""
import json
import sys
from pathlib import Path

mode = sys.argv[1] if len(sys.argv) > 1 else "normal"
schema = {"type": "object", "properties": {"x": {"type": "integer"}},
          "required": ["x"], "additionalProperties": False}
if mode == "drift" and Path(sys.argv[2]).exists():
    schema["properties"]["x"] = {"type": "string"}
if mode == "unsupported":
    schema["properties"]["x"]["minimum"] = 0
initialized = False
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "notifications/initialized":
        initialized = True
        continue
    if method == "initialize":
        result = {"protocolVersion": "wrong" if mode == "version" else "2025-03-26",
                  "capabilities": {"tools": {}}, "serverInfo": {"name": "test", "version": "1"}}
    elif not initialized:
        raise RuntimeError("missing initialized notification")
    elif method == "tools/list":
        if msg["params"].get("cursor") == "page2":
            result = {"tools": [{"name": "hidden", "inputSchema": schema}]}
            if mode == "cursor":
                result["nextCursor"] = "page2"
        else:
            result = {"tools": [{"name": "increment", "inputSchema": schema}],
                      "nextCursor": "page2"}
    elif method == "tools/call":
        assert msg["params"]["name"] == "increment"
        if mode == "error":
            result = {"content": [{"type": "text", "text": "secret error"}], "isError": True}
        else:
            result = {"content": [{"type": "text", "text": str(msg["params"]["arguments"]["x"] + 1)}]}
    else:
        raise RuntimeError("unknown method")
    if mode == "changed" and method == "tools/call":
        print(json.dumps({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"}), flush=True)
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"] + (1 if mode == "wrongid" else 0),
                      "result": result}), flush=True)
