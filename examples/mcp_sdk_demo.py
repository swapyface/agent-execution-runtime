"""Optional interoperability smoke test; requires the separately installed MCP SDK."""
import sys
from agent_runtime import ProcessSpec, ToolRegistry, discover_tools

SERVER = """
from mcp.server.fastmcp import FastMCP
m = FastMCP('local-demo')
@m.tool()
def increment(x: int) -> str:
    return str(x + 1)
m.run(transport='stdio')
"""

if __name__ == "__main__":
    registry = ToolRegistry(discover_tools(ProcessSpec((sys.executable, "-c", SERVER), timeout=15),
                                           server_id="sdk-demo", allowlist={"inc": "increment"}))
    result = registry.select(["inc"])[0].handler(x=8)
    assert result == {"content": [{"type": "text", "text": "9"}]}
    print(result)
