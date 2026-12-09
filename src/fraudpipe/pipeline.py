"""Fraud detection pipeline: ingestion, index, cache, query, report.

Contract
--------
``Pipeline()``
    Empty model.

``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Normalises one batch and folds the accepted records into the index.

``Pipeline.query(rows) -> [hit, ...]``
    Normalises the queries without charging the ingestion meter, drops the
    malformed ones and returns one decision per accepted query.

``Pipeline.snapshot() -> bytes``
    One deterministic compact byte string for the whole model state (the
    sorted attribute counters).

``Pipeline.metrics() -> dict``
    Counter mapping, including the current number of index entries.

``Pipeline.report(truth=None) -> dict``
    :func:`fraudpipe.report.build` over the last decisions, plus ``bytes``.

``run(rows, queries, truth=None) -> {"decisions", "report", "snapshot",
"bytes"}``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest
from . import query as query_module
from . import report as report_module

HEADER = b"FPS1"

_METER_KEYS = (
    "ingest_ops", "index_ops", "query_ops",
    "cache_hits", "cache_misses", "index_probes",
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "entries",
)


class Pipeline:
    """Model state for one corpus."""

    def __init__(self, cache_capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity=cache_capacity)
        self._meter = {key: 0 for key in _METER_KEYS}
        self._hits = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        ingest.bump(self._meter, "rows_seen", len(rows))
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(batch["rejected"]))
        return {"accepted": len(batch["accepted"]),
                "rejected": len(batch["rejected"])}

    def query(self, rows):
        rows = list(rows)
        ingest.bump(self._meter, "queries_seen", len(rows))
        # Query normalisation is not ingestion work: it must not inflate the
        # ingest budget; the read path accounts for query cost via the cache.
        batch = ingest.ingest_batch(rows)
        ingest.bump(self._meter, "queries_rejected", len(batch["rejected"]))
        ingest.bump(self._meter, "queries_answered", len(batch["accepted"]))
        self._hits = query_module.decide(self._index, self._cache,
                                         batch["accepted"], self._meter)
        return self._hits

    def metrics(self):
        counters = dict(self._meter)
        counters["entries"] = self._index.entries()
        return counters

    def snapshot(self):
        return HEADER + self._index.payload()

    def report(self, truth=None):
        summary = report_module.build(self._hits, truth, self.metrics())
        summary["bytes"] = len(self.snapshot())
        return summary


def run(rows, queries, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    hits = pipe.query(queries)
    snapshot = pipe.snapshot()
    summary = report_module.build(hits, truth, pipe.metrics())
    summary["bytes"] = len(snapshot)
    return {"decisions": hits, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
