"""Limited MCP 2025-03-26 stdio client for explicitly selected server tools."""
from __future__ import annotations
from typing import Mapping

from .core import Tool, _json
from .process import ProcessChannel, ProcessError, ProcessSpec
from .registry import RegisteredTool


PROTOCOL = "2025-03-26"
_TYPES = {"string": str, "integer": int, "number": float, "boolean": bool}


class MCPError(ProcessError):
    pass


class Session:
    """Serial requests only, no sampling, roots, resources, or server requests."""
    def __init__(self, channel: ProcessChannel):
        self.channel = channel
        self.sequence = 0

    def request(self, method, params):
        self.sequence += 1
        request_id = self.sequence
        deadline = self.channel.deadline()
        self.channel.send({"jsonrpc": "2.0", "id": request_id,
                           "method": method, "params": params}, deadline)
        for _ in range(32):
            msg = self.channel.receive(deadline)
            if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
                raise MCPError("invalid JSON-RPC response")
            if "method" in msg:
                if "id" in msg:
                    # No server requests are enabled. Do not access roots,
                    # credentials, or initiate sub-agent/model calls.
                    self.channel.send({"jsonrpc": "2.0", "id": msg["id"],
                                       "error": {"code": -32601, "message": "Method not supported"}}, deadline)
                elif msg.get("method") == "notifications/tools/list_changed":
                    raise MCPError("tool catalog changed during session")
                continue
            if type(msg.get("id")) is not int or msg["id"] != request_id:
                raise MCPError("unexpected response id")
            if "error" in msg or not isinstance(msg.get("result"), dict):
                raise MCPError("server returned error or invalid result")
            return msg["result"]
        raise MCPError("notification limit exceeded")

    def initialize(self):
        response = self.request("initialize", {"protocolVersion": PROTOCOL, "capabilities": {},
                                "clientInfo": {"name": "agent-execution-runtime", "version": "0.3.0"}})
        if response.get("protocolVersion") != PROTOCOL:
            raise MCPError("unsupported protocol version")
        caps = response.get("capabilities")
        if not isinstance(caps, dict) or not isinstance(caps.get("tools"), dict):
            raise MCPError("server does not advertise tools")
        deadline = self.channel.deadline()
        self.channel.send({"jsonrpc": "2.0", "method": "notifications/initialized"}, deadline)

    def discover(self):
        found = {}
        cursor = None
        seen = set()
        for _ in range(8):
            page = self.request("tools/list", {} if cursor is None else {"cursor": cursor})
            tools = page.get("tools")
            if not isinstance(tools, list) or len(found) + len(tools) > 128:
                raise MCPError("invalid or oversized tool catalog")
            for entry in tools:
                if (not isinstance(entry, dict) or not isinstance(entry.get("name"), str)
                        or not entry["name"] or entry["name"] in found
                        or not isinstance(entry.get("inputSchema"), dict)):
                    raise MCPError("invalid or duplicate tool descriptor")
                found[entry["name"]] = entry
            cursor = page.get("nextCursor")
            if cursor is None:
                return found
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise MCPError("invalid pagination cursor")
            seen.add(cursor)
        raise MCPError("catalog page limit exceeded")

    def call(self, name, args):
        result = self.request("tools/call", {"name": name, "arguments": args})
        if result.get("isError", False) is not False:
            raise MCPError("remote tool error")
        content = result.get("content")
        if not isinstance(content, list) or any(
            not isinstance(item, dict) or item.get("type") != "text"
            or not isinstance(item.get("text"), str) for item in content
        ):
            raise MCPError("only text tool results are supported")
        return {"content": [{"type": "text", "text": item["text"]} for item in content]}


def _parameters(schema):
    # Strict subset: required scalar fields only. Never silently ignore schema
    # constraints such as enum, nested properties, refs, bounds or patterns.
    if set(schema) - {"type", "properties", "required", "additionalProperties", "title", "description"}:
        raise MCPError("unsupported input schema")
    if schema.get("type") != "object" or schema.get("additionalProperties", False) is not False:
        raise MCPError("only closed object schemas supported")
    props = schema.get("properties", {})
    required = schema.get("required", [])
    if (not isinstance(props, dict) or not isinstance(required, list)
            or any(not isinstance(x, str) for x in required)
            or len(required) != len(set(required)) or set(required) != set(props)):
        raise MCPError("all properties must be required")
    result = {}
    for name, field in props.items():
        if (not isinstance(name, str) or not name.isidentifier() or not isinstance(field, dict)
                or set(field) - {"type", "description", "title"}
                or not isinstance(field.get("type"), str) or field["type"] not in _TYPES):
            raise MCPError("unsupported property schema")
        result[name] = _TYPES[field["type"]]
    return result


def _invoke(spec, remote_name, schema_json, /, **kwargs):
    with ProcessChannel(spec) as channel:
        session = Session(channel)
        session.initialize()
        descriptor = session.discover().get(remote_name)
        if descriptor is None or _json(descriptor["inputSchema"]) != schema_json:
            raise MCPError("selected tool schema changed")
        return session.call(remote_name, kwargs)


def discover_tools(spec: ProcessSpec, *, server_id: str, allowlist: Mapping[str, str]):
    """Map explicitly allowed local aliases to server names; freeze input schemas.

    Each invocation uses a new session and verifies the selected schema again.
    Server metadata cannot grant permissions or add tools to the registry.
    """
    if not isinstance(server_id, str) or not server_id.strip() or not allowlist:
        raise ValueError("server identity and nonempty allowlist required")
    aliases = dict(allowlist)
    if any(not isinstance(k, str) or not k.isidentifier() or not isinstance(v, str) or not v
           for k, v in aliases.items()):
        raise ValueError("invalid tool alias")
    with ProcessChannel(spec) as channel:
        session = Session(channel)
        session.initialize()
        catalog = session.discover()
    entries = []
    for alias, remote in sorted(aliases.items()):
        if remote not in catalog:
            raise MCPError("selected tool missing")
        schema = catalog[remote]["inputSchema"]
        params = _parameters(schema)
        schema_json = _json(schema)
        import hashlib
        version = hashlib.sha256(schema_json.encode()).hexdigest()
        # Factory avoids collisions if a schema uses 'spec' or 'remote_name'.
        def bind(remote_name, pinned):
            def handler(**args):
                return _invoke(spec, remote_name, pinned, **args)
            return handler
        entries.append(RegisteredTool(Tool(alias, params, bind(remote, schema_json)),
                                      f"mcp:{server_id}:{remote}", version))
    return entries
