"""Read-through LRU cache for index counters.

Contract
--------
``Cache(index, capacity=64)``
    Bounded least-recently-used store in front of the index it is bound to.
    Entries are keyed by ``(kind, value)``.  A slot stamped with an older
    index version is treated as absent so a second query pass after more
    ingestion re-reads the current counters and refreshes the slot.

``lookup(kind, value, meter=None) -> {"n": int, "f": int} | None``
    Returns a private copy of the cached counters or ``None`` when absent or
    stale.  One ``query_ops`` unit per call plus ``cache_hits`` /
    ``cache_misses``.  A hit refreshes LRU recency.

``store(kind, value, stat, meter=None) -> None``
    Stores a private copy of ``stat`` under ``(kind, value)`` and evicts the
    least recently used resident once the store is over capacity.

``peek(kind, value) -> dict | None``
    Reads without touching counters, recency or metrics.

``entries() -> [(kind, value, n, f), ...]`` and ``dump() -> bytes``
    Residents in sorted ``(kind, value)`` order.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 64
HEADER = b"FXC1"


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def _current(self, slot):
        version = getattr(self._index, "version", 0)
        return slot is not None and slot["version"] == version

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        key = (kind, value)
        slot = self._items.get(key)
        if not self._current(slot):
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        return dict(slot["stat"])

    def store(self, kind, value, stat, meter=None):
        key = (kind, value)
        self._items[key] = {
            "stat": {"n": int(stat["n"]), "f": int(stat["f"])},
            "version": getattr(self._index, "version", 0),
        }
        self._items.move_to_end(key)
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None:
            return None
        return dict(slot["stat"])

    def clear(self):
        self._items.clear()

    def entries(self):
        """Residents as ``(kind, value, n, f)`` in sorted key order.

        A slot whose index generation has moved on is lazily refreshed from
        the bound index (without charging the query meter or moving recency),
        so the cache listing and the retained counters always agree.
        """
        rows = []
        for key, slot in sorted(self._items.items()):
            kind, value = key
            n, f = slot["stat"]["n"], slot["stat"]["f"]
            if not self._current(slot) and hasattr(self._index, "examine"):
                live = self._index.examine(kind, value)
                n, f = int(live["n"]), int(live["f"])
                slot["stat"] = {"n": n, "f": f}
                slot["version"] = getattr(self._index, "version", slot["version"])
            rows.append((kind, value, n, f))
        return rows

    def dump(self, meter=None):
        payload = [list(row) for row in self.entries()]
        return HEADER + json.dumps(payload, separators=(",", ":")).encode("utf-8")
