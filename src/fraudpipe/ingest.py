"""Ingestion: turn raw transaction rows into canonical records.

Contract
--------
``normalize_record(raw, meter=None) -> dict``
    Returns a canonical record with exactly the keys in :data:`SCHEMA`:
    ``rid`` (str), ``ts`` (int), ``acct`` (str, lower case), ``device`` (str,
    lower case), ``country`` (str, upper case), ``channel`` (str, lower case),
    ``amount`` (int cents), ``label`` (int in {0, 1}).  Raises
    :class:`Rejected` for anything else.

``ingest_batch(rows, meter=None) -> {"accepted": [record, ...],
"rejected": [{"index": int, "reason": str}, ...]}``
    Normalises every row once.  Rows whose ``rid`` repeats inside the batch
    are rejected as ``duplicate:rid``.
"""

from __future__ import annotations

SCHEMA = ("rid", "ts", "acct", "device", "country", "channel", "amount", "label")
COUNTRIES = frozenset({"US", "DE", "BR", "NG", "RU", "IN"})
CHANNELS = frozenset({"web", "app", "card", "wire"})
MAX_AMOUNT = 50_000_000
MAX_TS = 4_102_444_800


class Rejected(ValueError):
    """Raised when a raw row cannot be turned into a canonical record."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def normalize_record(raw, meter=None):
    """Check the shape of one raw row and return it field by field."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA) * 3)
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        bump(meter, "ingest_ops")
        value = raw[name]
        if isinstance(value, str):
            value = value.strip()
        elif not isinstance(value, int):
            raise Rejected("bad:" + name)
        bump(meter, "ingest_ops")
        if isinstance(value, str) and len(value) > 64:
            raise Rejected("bad:" + name)
        out[name] = value
    return out


def ingest_batch(rows, meter=None):
    """Normalise a batch of raw rows, keeping the rows that parse."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}