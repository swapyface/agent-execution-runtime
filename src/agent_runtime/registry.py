"""Explicit versioned tool catalog, independent of model proposals."""
from dataclasses import dataclass
from types import MappingProxyType

from .core import Tool, _json
from .durable import TransactionalTool


@dataclass(frozen=True)
class RegisteredTool:
    tool: Tool | TransactionalTool
    origin: str
    version: str

    def __post_init__(self):
        if not isinstance(self.tool, (Tool, TransactionalTool)):
            raise ValueError("unsupported tool")
        if any(not isinstance(x, str) or not x.strip() for x in (self.origin, self.version)):
            raise ValueError("origin and version required")

    def metadata(self):
        return {"name": self.tool.name, "origin": self.origin, "version": self.version,
                "mode": "transactional" if isinstance(self.tool, TransactionalTool) else "external",
                "parameters": {k: v.__name__ for k, v in self.tool.parameters.items()}}


class ToolRegistry:
    def __init__(self, entries: list[RegisteredTool]):
        catalog = {entry.tool.name: entry for entry in entries}
        if len(catalog) != len(entries):
            raise ValueError("duplicate registry name")
        self._catalog = MappingProxyType(catalog)

    def describe(self):
        return [self._catalog[name].metadata() for name in sorted(self._catalog)]

    def select(self, names: list[str]):
        """Explicit subset; fail closed on missing or duplicate names."""
        if len(set(names)) != len(names) or any(n not in self._catalog for n in names):
            raise ValueError("unknown or duplicate selected tool")
        return [self._catalog[name].tool for name in names]

    def fingerprint(self):
        import hashlib
        return hashlib.sha256(_json(self.describe()).encode()).hexdigest()
