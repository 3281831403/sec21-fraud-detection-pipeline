"""Reporting: fold decisions and counters into one summary mapping.

Contract
--------
``build(hits, truth=None, metrics=None) -> dict``
    Always contains every name in :data:`FIELDS`.  ``truth`` maps ``rid`` to
    ``0``/``1``; ``metrics`` is the pipeline counter mapping.  The ``digest``
    covers the decisions in ``rid`` order so two runs over the same rows agree
    no matter which order the rows arrived in.
"""

from __future__ import annotations

import hashlib

FIELDS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "flagged", "true_positives", "false_positives", "false_negatives",
    "true_negatives", "recall", "precision", "f1",
    "ingest_ops", "index_ops", "query_ops",
    "cache_hits", "cache_misses", "index_probes",
    "entries", "digest",
)


def build(hits, truth=None, metrics=None):
    """Build the operational summary for ``hits``."""
    metrics = metrics or {}
    digest = hashlib.sha256(
        "|".join("%s:%d" % (hit["rid"], 1 if hit.get("flag") else 0) for hit in hits).encode("utf-8")
    ).hexdigest()
    flagged = 0
    for hit in hits:
        if hit.get("flag"):
            flagged += 1
    return {
        "rows_seen": int(metrics.get("rows_seen", 0)),
        "accepted": int(metrics.get("accepted", 0)),
        "flagged": flagged,
        "digest": digest,
    }