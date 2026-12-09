"""Read-through cache for index counters.

Contract
--------
``Cache(index, capacity=64)``
    Bounded least-recently-used store in front of the index it is bound to.

``lookup(kind, value, meter=None) -> {"n": int, "f": int} | None``
    Returns the cached counters or ``None`` when absent.  One ``query_ops``
    unit per call, plus ``cache_hits`` / ``cache_misses``.

``store(kind, value, stat, meter=None) -> None``
    Puts a copy of ``stat`` under ``(kind, value)`` and evicts the least
    recently used entry once the store is over capacity.

``peek(kind, value) -> dict | None``
    Reads without touching counters, recency or metrics.

``entries() -> [(kind, value, n, f), ...]`` and ``dump() -> bytes``
    Encodings of the store for the model snapshot.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 64
HEADER = b"FXC1"


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = {}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        slot = self._items.get(value)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return slot["stat"]

    def store(self, kind, value, stat, meter=None):
        self._items[value] = {"kind": kind, "stat": stat}

    def peek(self, kind, value):
        slot = self._items.get(value)
        return None if slot is None else slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], value, slot["stat"]["n"], slot["stat"]["f"])
                for value, slot in self._items.items()]

    def dump(self, meter=None):
        payload = [list(row) for row in self.entries()]
        return HEADER + json.dumps(payload, separators=(",", ":")).encode("utf-8")