"""Deterministic context assembly with whole-envelope accounting and provenance."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Callable

from .core import Action, View, _json
from .memory import MemoryHit


class ContextBudgetError(ValueError):
    """Mandatory context or framing does not fit the configured input budget."""


def byte_units(text: str) -> int:
    """Portable UTF-8 byte count, not a model-specific tokenizer."""
    return len(text.encode("utf-8"))


@dataclass(frozen=True)
class ContextBudget:
    window: int
    output_reserve: int
    framing_reserve: int = 0
    history_percent: int = 60
    max_recent: int = 32
    max_memories: int = 8

    def __post_init__(self):
        for value in (self.window, self.output_reserve, self.framing_reserve,
                      self.history_percent, self.max_recent, self.max_memories):
            if type(value) is not int:
                raise ValueError("budget fields must be integers")
        if (self.window <= 0 or self.output_reserve < 0 or self.framing_reserve < 0
                or self.input_limit <= 0 or not 0 <= self.history_percent <= 100
                or self.max_recent < 0 or self.max_memories < 0):
            raise ValueError("invalid context budget")

    @property
    def input_limit(self):
        return self.window - self.output_reserve - self.framing_reserve


@dataclass(frozen=True)
class AssembledContext:
    payload: str
    units: int
    input_limit: int
    unit_name: str
    history_included: int
    history_omitted: int
    memory_included: int
    memory_omitted: int
    compressed: int


def _excerpt(text, chars):
    if chars >= len(text):
        return {"text": text, "truncated": False}
    head = (chars + 1) // 2
    tail = chars // 2
    return {"head": text[:head], "tail": text[-tail:] if tail else "",
            "truncated": True, "omitted_chars": len(text) - chars,
            "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest()}


class ContextAssembler:
    """Serialize one structured prompt and count the entire envelope on every trial.

    Instructions, task and tool names are mandatory. History is recent-first
    during selection, emitted chronologically; memories follow retrieval rank.
    User, memory and tool content are structured as untrusted data, not instructions.
    """
    def __init__(self, budget: ContextBudget, *, counter: Callable[[str], int] = byte_units,
                 unit_name: str = "utf8_bytes"):
        if not callable(counter) or not isinstance(unit_name, str) or not unit_name.strip():
            raise ValueError("counter and unit name required")
        self.budget = budget
        self.counter = counter
        self.unit_name = unit_name

    def _count(self, envelope):
        payload = _json(envelope)
        units = self.counter(payload)
        if type(units) is not int or units < 0:
            raise ValueError("counter must return a nonnegative integer")
        return payload, units

    def assemble(self, instructions: str, view: View,
                 memories: tuple[MemoryHit, ...] = ()) -> AssembledContext:
        if not isinstance(instructions, str) or not instructions.strip():
            raise ValueError("trusted instructions required")
        b = self.budget
        envelope = {"version": 1, "instructions": instructions,
                    "task": {"trust": "untrusted", "text": view.task},
                    "execution": {"step": view.step, "remaining_steps": view.remaining_steps,
                                  "allowed_tools": list(view.tools)},
                    "observations": [], "memory": [],
                    "omitted": {"observations": len(view.observations), "memory": len(memories)}}
        _, mandatory = self._count(envelope)
        if mandatory > b.input_limit:
            raise ContextBudgetError("mandatory context exceeds input budget")
        history_cap = mandatory + (b.input_limit - mandatory) * b.history_percent // 100
        compressed = 0

        def add(section, record, text, cap, *, earliest=False):
            # Recount the full envelope, including metadata, escaping, separators
            # and omission counters. Non-monotonic tokenizers are safe: only a
            # directly measured fitting candidate is accepted.
            candidates = [len(text)]
            n = min(len(text) - 1, 1024)
            while n >= 1:
                candidates.append(n)
                n //= 2
            if text:
                candidates.append(0)
            for chars in candidates:
                item = {**record, "content": _excerpt(text, chars)}
                if earliest:
                    envelope[section].insert(0, item)
                else:
                    envelope[section].append(item)
                envelope["omitted"][section] -= 1
                try:
                    fits = self._count(envelope)[1] <= cap
                except BaseException:
                    envelope["omitted"][section] += 1
                    envelope[section].pop(0 if earliest else -1)
                    raise
                if fits:
                    return chars < len(text)
                envelope["omitted"][section] += 1
                envelope[section].pop(0 if earliest else -1)
            return None

        # Reserve a share for memory without forcing an empty memory section
        # to waste the context window.
        if not memories or b.max_memories == 0:
            history_cap = b.input_limit
        chosen = set()
        lower = max(0, len(view.observations) - b.max_recent)
        for i in range(len(view.observations) - 1, lower - 1, -1):
            obs = view.observations[i]
            result = add("observations", {"index": i, "name": obs.name, "ok": obs.ok,
                                           "error_code": obs.error_code, "trust": "untrusted"},
                         obs.payload_json, history_cap, earliest=True)
            if result is not None:
                chosen.add(i)
                compressed += int(result)
        for hit in memories[:b.max_memories]:
            result = add("memory", {"record_id": hit.record.record_id,
                                   "source": hit.record.source, "trust": "untrusted"},
                         hit.record.text, b.input_limit)
            if result is not None:
                compressed += int(result)
        # Reclaim spare capacity for more recent-history entries. Sort afterward;
        # the full count is verified again, since order can affect tokenization.
        for i in range(len(view.observations) - 1, lower - 1, -1):
            if i in chosen:
                continue
            obs = view.observations[i]
            result = add("observations", {"index": i, "name": obs.name, "ok": obs.ok,
                                           "error_code": obs.error_code, "trust": "untrusted"},
                         obs.payload_json, b.input_limit, earliest=True)
            if result is not None:
                compressed += int(result)
        envelope["observations"].sort(key=lambda item: item["index"])
        payload, units = self._count(envelope)
        # Custom tokenizers may produce a different count after sorting.
        while units > b.input_limit and envelope["observations"]:
            removed = envelope["observations"].pop(0)
            compressed -= int(removed["content"]["truncated"])
            envelope["omitted"]["observations"] += 1
            payload, units = self._count(envelope)
        if units > b.input_limit:
            raise ContextBudgetError("final context exceeds input budget")
        return AssembledContext(payload, units, b.input_limit, self.unit_name,
                                len(envelope["observations"]), envelope["omitted"]["observations"],
                                len(envelope["memory"]), envelope["omitted"]["memory"], compressed)


class ContextPolicy:
    """Adapt a context-consuming policy to the existing runtime policy interface.

    Memories are an explicit immutable retrieval snapshot, not auto-written or
    refreshed across steps; durable callers must retain the same snapshot and
    context configuration across restart.
    """
    def __init__(self, assembler: ContextAssembler, instructions: str,
                 decide: Callable[[AssembledContext], Action], *,
                 memories: tuple[MemoryHit, ...] = ()):
        self.assembler = assembler
        self.instructions = instructions
        self.decide = decide
        self.memories = tuple(memories)

    def fingerprint(self) -> str:
        """Bind snapshot, instructions and budget; operator versions the counter/model separately."""
        from dataclasses import asdict
        data = {"instructions": self.instructions, "budget": asdict(self.assembler.budget),
                "unit_name": self.assembler.unit_name, "memories": [asdict(m) for m in self.memories]}
        return hashlib.sha256(_json(data).encode()).hexdigest()

    def __call__(self, view: View) -> Action:
        return self.decide(self.assembler.assemble(self.instructions, view, self.memories))
