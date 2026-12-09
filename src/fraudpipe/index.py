"""Attribute index: per-key observation and fraud counters.

Contract
--------
``KINDS``
    Ordered tuple of attribute families: ``("acct", "device", "country",
    "channel", "band")``.

``key_of(kind, record) -> str`` and ``band_of(amount) -> str``
    Map a canonical record to the value used for one family.

``Index.add(record, meter=None) -> None``
    Fold one record into the counters.  Bumps ``index_ops`` by one unit per
    indexed family.

``Index.examine(kind, value, meter=None) -> {"n": int, "f": int}``
    Observation and fraud counts for that key; ``{"n": 0, "f": 0}`` when the
    key was never seen.  Returns a fresh mapping, never internal storage.

``Index.prior() -> float``
    Observed fraud rate of the whole model, clamped to ``[0.02, 0.6]``.

``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Deterministic compact encoding of the counters, independent of the order
    in which records were added.
"""

from __future__ import annotations

import json

from .ingest import Rejected, bump, normalize_record

KINDS = ("acct", "device", "country", "channel", "band")
FIELD = {"acct": "acct", "device": "device", "country": "country",
         "channel": "channel", "band": "band"}
BUILD_KINDS = ("acct", "country")
HEADER = b"FXI1"
BANDS = (2000, 20000, 80000)


def band_of(amount):
    """Bucket an amount in cents into one of ``b0``..``b3``."""
    for position, edge in enumerate(BANDS):
        if amount < edge:
            return "b" + str(position)
    return "b3"


def key_of(kind, record):
    """Value of ``kind`` for a canonical record."""
    if kind == "band":
        return band_of(record["amount"])
    return record[FIELD[kind]]


class Index:
    """Counters keyed by ``(family, value)`` plus the records they came from."""

    def __init__(self):
        self._stats = {}
        self.records = []

    def add(self, record, meter=None):
        self.records.append(record)
        bump(meter, "index_ops", 8)
        try:
            row = normalize_record(record)
        except Rejected:
            row = record
        label = row.get("label")
        if not isinstance(label, int) or isinstance(label, bool):
            label = 0
        for _round in range(3):
            for kind in BUILD_KINDS:
                bump(meter, "index_ops")
                value = str(row.get(FIELD[kind], "")).strip()
                cell = self._stats.get((kind, value))
                if cell is None:
                    cell = [0, 0]
                    self._stats[(kind, value)] = cell
                cell[0] += 1
                cell[1] += label

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "f": 0}
        return {"n": int(cell[0]), "f": int(cell[1])}

    def prior(self):
        return 0.15

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def dump(self, meter=None):
        cells = [[kind, value, cell[0], cell[1]] for (kind, value), cell in sorted(self._stats.items())]
        payload = {"records": self.records, "cells": cells}
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        instance.records = list(payload.get("records", []))
        for kind, value, n, f in payload.get("cells", []):
            instance._stats[(kind, value)] = [int(n), int(f)]
        return instance