"""Explicit, scoped long-term memory with deterministic offline lexical retrieval."""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
import math
from pathlib import Path
import re
import sqlite3
from uuid import uuid4


def _text(value, name, limit):
    if not isinstance(value, str) or not value.strip() or len(value.encode("utf-8")) > limit:
        raise ValueError(f"invalid {name}")
    return value


def _terms(text):
    return re.findall(r"\w+", text.casefold(), flags=re.UNICODE)


@dataclass(frozen=True)
class MemoryScope:
    tenant: str
    agent: str

    def __post_init__(self):
        _text(self.tenant, "tenant", 128)
        _text(self.agent, "agent", 128)


@dataclass(frozen=True)
class MemoryRecord:
    record_id: str
    text: str
    source: str


@dataclass(frozen=True)
class MemoryHit:
    record: MemoryRecord
    score: float


class MemoryStore:
    """On-disk SQLite, explicitly populated by trusted application code.

    Scope filtering is data partitioning, not caller authentication.
    Each namespace has bounded capacity; no silent eviction or automatic writes.
    """
    def __init__(self, database: str | Path, *, max_records: int = 1000,
                 max_record_bytes: int = 8192):
        if str(database) in ("", ":memory:"):
            raise ValueError("memory requires on-disk SQLite")
        for n in (max_records, max_record_bytes):
            if type(n) is not int or n < 1:
                raise ValueError("positive integer limits required")
        self.path = str(Path(database).resolve())
        self.max_records = max_records
        self.max_record_bytes = max_record_bytes
        with self._connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("""CREATE TABLE IF NOT EXISTS agent_memory_v1 (
                tenant TEXT NOT NULL, agent TEXT NOT NULL, record_id TEXT NOT NULL,
                text TEXT NOT NULL, source TEXT NOT NULL,
                PRIMARY KEY(tenant, agent, record_id))""")

    @staticmethod
    def _scope(scope):
        if not isinstance(scope, MemoryScope):
            raise TypeError("explicit MemoryScope required")
        return (scope.tenant, scope.agent)

    @contextmanager
    def _connection(self):
        conn = sqlite3.connect(self.path, timeout=10)
        try:
            yield conn
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()

    def put(self, scope: MemoryScope, text: str, *, source: str,
            record_id: str | None = None) -> MemoryRecord:
        key = self._scope(scope)
        text = _text(text, "memory text", self.max_record_bytes)
        source = _text(source, "source", 256)
        record_id = str(uuid4()) if record_id is None else _text(record_id, "record id", 128)
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT text,source FROM agent_memory_v1 WHERE tenant=? AND agent=? AND record_id=?",
                (*key, record_id)).fetchone()
            if existing is not None:
                if existing != (text, source):
                    raise ValueError("record id already bound to different content")
                return MemoryRecord(record_id, text, source)
            count = conn.execute("SELECT COUNT(*) FROM agent_memory_v1 WHERE tenant=? AND agent=?",
                                 key).fetchone()[0]
            if count >= self.max_records:
                raise ValueError("memory capacity reached")
            conn.execute("INSERT INTO agent_memory_v1 VALUES (?,?,?,?,?)",
                         (*key, record_id, text, source))
        return MemoryRecord(record_id, text, source)

    def delete(self, scope: MemoryScope, record_id: str) -> bool:
        with self._connection() as conn:
            return conn.execute(
                "DELETE FROM agent_memory_v1 WHERE tenant=? AND agent=? AND record_id=?",
                (*self._scope(scope), record_id)).rowcount == 1

    def search(self, scope: MemoryScope, query: str, *, limit: int = 5) -> tuple[MemoryHit, ...]:
        if type(limit) is not int or not 1 <= limit <= self.max_records:
            raise ValueError("invalid retrieval limit")
        _text(query, "query", 32768)
        terms = set(_terms(query))
        if not terms:
            return ()
        with self._connection() as conn:
            rows = conn.execute(
                "SELECT record_id,text,source FROM agent_memory_v1 WHERE tenant=? AND agent=? "
                "ORDER BY record_id LIMIT ?", (*self._scope(scope), self.max_records + 1)).fetchall()
        if len(rows) > self.max_records:
            raise ValueError("scope exceeds configured capacity")
        if not rows:
            return ()
        docs = [Counter(_terms(row[1])) for row in rows]
        lengths = [sum(doc.values()) for doc in docs]
        average = max(sum(lengths) / len(rows), 1.0)
        # BM25, k1=1.2, b=.75; no external embedding service.
        idf = {}
        for term in sorted(terms):
            df = sum(term in doc for doc in docs)
            if df:
                idf[term] = math.log(1 + (len(rows) - df + .5) / (df + .5))
        hits = []
        for row, doc, length in zip(rows, docs, lengths):
            score = sum(weight * doc[term] * 2.2 /
                        (doc[term] + 1.2 * (.25 + .75 * length / average))
                        for term, weight in idf.items() if doc[term])
            if score > 0:
                hits.append(MemoryHit(MemoryRecord(*row), score))
        return tuple(sorted(hits, key=lambda hit: (-hit.score, hit.record.record_id))[:limit])
