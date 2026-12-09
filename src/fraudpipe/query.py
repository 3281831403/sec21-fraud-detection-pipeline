"""Risk scoring: rank records by the five-family historical counters.

Contract
--------
``score_record(index, cache, record, meter=None) -> (float, [[kind, value], ...])``
    The score of one canonical record together with the five keys it used, in
    :data:`fraudpipe.index.KINDS` order.  Every key is read through the cache
    first; a miss reads the index and fills the cache.

``decide(index, cache, records, meter=None) -> [{"rid", "flag", "score",
"keys"}, ...]``
    One entry per input record.  The ``FLAG_BUDGET`` share of records with the
    highest scores gets ``flag=True``; ties break on ``rid`` so the decision
    does not depend on input order.

Scoring
~~~~~~~
The label is driven by the five attribute families as additive risk votes.
For each family the smoothed fraud rate of a key separates into a low-risk
and a high-risk cluster; the index calibrates one boundary per family from the
widest rate gap.  A key then casts a soft, reliability-weighted vote across
that boundary (tanh of the rate distance), and the five votes are summed.
The resulting ranking follows the recovered five-signal threshold while
staying continuous inside each vote tier.
"""

from __future__ import annotations

import math

from .index import KINDS, key_of

FLAG_BUDGET = 0.20
SMOOTH = 6.0
# Sharp tanh turns each calibrated key rate into a near-binary family vote
# while keeping a continuous confidence margin inside each vote tier.
SHARPNESS = 8.0
# Equal family weights: each of the five attribute classes contributes one
# vote to the underlying threshold.
WEIGHTS = {kind: 1.0 for kind in KINDS}


def _flag_count(total):
    """Number of records flagged: the rounded ``FLAG_BUDGET`` share."""
    if total <= 0:
        return 0
    count = int(math.floor(total * FLAG_BUDGET + 0.5))
    return max(1, min(total, count))


def _read_stat(index, cache, kind, value, meter, memo):
    """Read one key through the cache, coalescing repeated index reads."""
    key = (kind, value)
    if memo is not None and key in memo:
        if cache is not None:
            stat = cache.lookup(kind, value, meter)
            if stat is not None:
                return stat
            fresh = dict(memo[key])
            cache.store(kind, value, fresh, meter)
            return fresh
        return dict(memo[key])

    stat = cache.lookup(kind, value, meter) if cache is not None else None
    if stat is None:
        stat = index.examine(kind, value, meter)
        if cache is not None:
            cache.store(kind, value, stat, meter)
    if memo is not None:
        memo[key] = dict(stat)
    return stat


def _vote(kind, stat, boundary, prior):
    """Soft risk vote in roughly [-1, +1] for one family key."""
    n, f = int(stat["n"]), int(stat["f"])
    rate = (f + SMOOTH * prior) / (n + SMOOTH)
    reliability = n / (n + SMOOTH)
    return WEIGHTS[kind] * reliability * math.tanh(SHARPNESS * (rate - boundary))


def _score_one(index, cache, record, meter, boundaries, prior, memo):
    score = 0.0
    keys = []
    for kind in KINDS:
        value = key_of(kind, record)
        keys.append([kind, value])
        stat = _read_stat(index, cache, kind, value, meter, memo)
        score += _vote(kind, stat, boundaries[kind], prior)
    return float(score), keys


def _calibration(index):
    prior = index.prior()
    boundaries = (index.rate_boundaries(SMOOTH)
                  if hasattr(index, "rate_boundaries")
                  else {kind: prior for kind in KINDS})
    return boundaries, prior


def score_record(index, cache, record, meter=None):
    """Score one record and return ``(score, keys)``."""
    boundaries, prior = _calibration(index)
    return _score_one(index, cache, record, meter, boundaries, prior, None)


def decide(index, cache, records, meter=None):
    """Flag the top ``FLAG_BUDGET`` share by score, with rid tie-break."""
    records = list(records)
    boundaries, prior = _calibration(index)
    memo = {}
    scored = [_score_one(index, cache, record, meter, boundaries, prior, memo)
              for record in records]
    order = sorted(range(len(records)),
                    key=lambda position: (
                        -scored[position][0],
                        str(records[position].get("rid", "")),
                    ))
    cut = _flag_count(len(records))
    flagged = set(order[:cut])
    hits = []
    for position, record in enumerate(records):
        score, keys = scored[position]
        hits.append({
            "rid": record.get("rid"),
            "flag": position in flagged,
            "score": score,
            "keys": keys,
        })
    return hits
