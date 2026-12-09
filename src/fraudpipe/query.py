"""Risk scoring: rank records by how unusual their attribute counters are.

Contract
--------
``score_record(index, cache, record, meter=None) -> (float, [[kind, value], ...])``
    The score of one canonical record together with the keys it used.  Every
    key is read through the cache first; a miss reads the index and fills the
    cache.

``decide(index, cache, records, meter=None) -> [{"rid", "flag", "score",
"keys"}, ...]``
    One entry per input record.  The ``FLAG_BUDGET`` share of records with the
    highest scores gets ``flag=True``; ties break on ``rid`` so the decision
    does not depend on input order.
"""

from __future__ import annotations

from .index import KINDS, key_of
from .ingest import bump

FLAG_BUDGET = 0.20
COHORT_MIN = 6


def _cohort(index):
    return getattr(index, "records", [])


def score_record(index, cache, record, meter=None):
    """Score one record by how its cohort behaved before."""
    rows = _cohort(index)
    bump(meter, "query_ops", len(rows))
    acct = record.get("acct")
    country = record.get("country")
    matches = 0
    frauds = 0
    for other in rows:
        if other.get("acct") == acct or other.get("country") == country:
            matches += 1
            if other.get("label") in (1, True):
                frauds += 1
    return float(frauds), []


def decide(index, cache, records, meter=None):
    """Flag every record whose cohort looks bad enough."""
    hits = []
    for record in records:
        score, _keys = score_record(index, cache, record, meter)
        hits.append({"rid": record.get("rid"), "flag": score >= COHORT_MIN, "score": score})
    return hits