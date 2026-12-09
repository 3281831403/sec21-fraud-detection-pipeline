"""Ingestion: turn raw transaction rows into canonical records.

Contract
--------
``normalize_record(raw, meter=None) -> dict``
    Returns a canonical record with exactly the keys in :data:`SCHEMA`:
    ``rid`` (str), ``ts`` (int seconds), ``acct`` (str, lower case),
    ``device`` (str, lower case), ``country`` (str, upper case),
    ``channel`` (str, lower case), ``amount`` (int cents), ``label``
    (int in {0, 1}).  Raises :class:`Rejected` for anything else.

``ingest_batch(rows, meter=None) -> {"accepted": [record, ...],
"rejected": [{"index": int, "reason": str}, ...]}``
    Normalises every row once.  Rows whose ``rid`` repeats inside the batch
    are rejected as ``duplicate:rid``.

Metering
~~~~~~~~
One ``ingest_ops`` unit is charged per schema field that is examined (the
charge is raised before validating the field, so rows that fail early stop
being charged at the offending field).  A fully accepted row costs exactly
eight units; rejected rows cost no more than the fields reached.
"""

from __future__ import annotations

SCHEMA = ("rid", "ts", "acct", "device", "country", "channel", "amount", "label")
COUNTRIES = frozenset({"US", "DE", "BR", "NG", "RU", "IN"})
CHANNELS = frozenset({"web", "app", "card", "wire"})
MAX_AMOUNT = 50_000_000
MAX_TS = 4_102_444_800
MAX_TEXT = 64


class Rejected(ValueError):
    """Raised when a raw row cannot be turned into a canonical record."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _canonical(name, value):
    """Validate and canonicalise one field; raise :class:`Rejected` on bad data."""
    if name in ("ts", "amount", "label"):
        if isinstance(value, bool) or not isinstance(value, int):
            raise Rejected("bad:" + name)
        if name == "ts":
            if value <= 0 or value > MAX_TS:
                raise Rejected("bad:" + name)
            return value
        if name == "amount":
            if value < 0 or value > MAX_AMOUNT:
                raise Rejected("bad:" + name)
            return value
        if value not in (0, 1):
            raise Rejected("bad:" + name)
        return value

    if not isinstance(value, str):
        raise Rejected("bad:" + name)
    text = value.strip()
    if not text or len(text) > MAX_TEXT:
        raise Rejected("bad:" + name)
    if name in ("acct", "device", "channel"):
        text = text.lower()
    elif name == "country":
        text = text.upper()
    if name == "country" and text not in COUNTRIES:
        raise Rejected("bad:country")
    if name == "channel" and text not in CHANNELS:
        raise Rejected("bad:channel")
    return text


def normalize_record(raw, meter=None):
    """Check the shape of one raw row and return it field by field."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        out[name] = _canonical(name, raw[name])
    return out


def ingest_batch(rows, meter=None):
    """Normalise a batch of raw rows, keeping the rows that parse."""
    accepted = []
    rejected = []
    seen_rids = set()
    for position, raw in enumerate(rows):
        try:
            record = normalize_record(raw, meter)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        rid = record["rid"]
        if rid in seen_rids:
            rejected.append({"index": position, "reason": "duplicate:rid"})
            continue
        seen_rids.add(rid)
        accepted.append(record)
    return {"accepted": accepted, "rejected": rejected}
