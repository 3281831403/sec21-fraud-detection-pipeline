"""Attribute index: per-key observation and fraud counters.

Contract
--------
``KINDS``
    Ordered tuple of attribute families: ``("acct", "device", "country",
    "channel", "band")``.

``key_of(kind, record) -> str`` and ``band_of(amount) -> str``
    Map a canonical record to the value used for one family.

``Index.add(record, meter=None) -> None``
    Fold one canonical record into the counters.  Charges ``index_ops`` by
    one unit per indexed family (five units per record).

``Index.examine(kind, value, meter=None) -> {"n": int, "f": int}``
    Observation and fraud counts for that key; ``{"n": 0, "f": 0}`` when the
    key was never seen.  Returns a fresh mapping, never internal storage.
    When a meter is supplied one ``index_probes`` unit is charged.

``Index.prior() -> float``
    Observed fraud rate of the whole model, clamped to ``[0.02, 0.6]``;
    ``0.15`` while the index is empty.

``Index.entries() -> int``, ``Index.keys() -> list``
    Number of distinct ``(family, value)`` cells and the sorted keys.

``Index.dump(meter=None) -> bytes`` / ``Index.load(data) -> Index``
    Deterministic compact binary encoding of the counters, independent of the
    order in which records were added.  ``load(dump())`` followed by
    ``dump()`` reproduces the exact same bytes.
"""

from __future__ import annotations

from .ingest import Rejected, bump, normalize_record

KINDS = ("acct", "device", "country", "channel", "band")
KIND_ID = {kind: position for position, kind in enumerate(KINDS)}
FIELD = {"acct": "acct", "device": "device", "country": "country",
         "channel": "channel"}
HEADER = b"FXI1"
BANDS = (2000, 20000, 80000)
EMPTY_PRIOR = 0.15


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


def _encode_varint(value):
    out = bytearray()
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _decode_varint(data, position):
    result = 0
    shift = 0
    while True:
        byte = data[position]
        position += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, position
        shift += 7


def _encode_payload(total_n, total_f, stats):
    cells = sorted(stats.items(),
                   key=lambda item: (KIND_ID[item[0][0]], item[0][1]))
    parts = [_encode_varint(total_n), _encode_varint(total_f),
             _encode_varint(len(cells))]
    for (kind, value), cell in cells:
        raw = value.encode("utf-8")
        parts.append(bytes([KIND_ID[kind]]))
        parts.append(_encode_varint(len(raw)))
        parts.append(raw)
        parts.append(_encode_varint(cell[0]))
        parts.append(_encode_varint(cell[1]))
    return b"".join(parts)


def _decode_payload(payload):
    position = 0
    total_n, position = _decode_varint(payload, position)
    total_f, position = _decode_varint(payload, position)
    count, position = _decode_varint(payload, position)
    stats = {}
    for _ in range(count):
        kind_id = payload[position]
        position += 1
        kind = KINDS[kind_id]
        length, position = _decode_varint(payload, position)
        value = payload[position:position + length].decode("utf-8")
        position += length
        n, position = _decode_varint(payload, position)
        f, position = _decode_varint(payload, position)
        stats[(kind, value)] = [n, f]
    return total_n, total_f, stats


class Index:
    """Counters keyed by ``(family, value)`` with observation/fraud totals."""

    def __init__(self):
        self._stats = {}
        self._total_n = 0
        self._total_f = 0
        self._version = 0
        self.records = []

    @property
    def version(self):
        """Monotonic counter bumped whenever a record is folded in."""
        return self._version

    def add(self, record, meter=None):
        """Fold one record into every family counter."""
        try:
            row = normalize_record(record)
        except Rejected:
            return
        label = int(row["label"])
        self.records.append(row)
        for kind in KINDS:
            value = key_of(kind, row)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, 0]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            cell[1] += label
        self._total_n += 1
        self._total_f += label
        self._version += 1
        bump(meter, "index_ops", len(KINDS))

    def examine(self, kind, value, meter=None):
        """Return a fresh ``{"n", "f"}`` mapping for one key."""
        bump(meter, "index_probes")
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "f": 0}
        return {"n": int(cell[0]), "f": int(cell[1])}

    def prior(self):
        if self._total_n == 0:
            return EMPTY_PRIOR
        rate = float(self._total_f) / self._total_n
        return min(0.6, max(0.02, rate))

    def context(self):
        """Global totals plus the number of distinct values per family."""
        vocab = {kind: 0 for kind in KINDS}
        for kind, _value in self._stats:
            vocab[kind] += 1
        return self._total_n, self._total_f, vocab

    def rate_boundaries(self, smooth=6.0):
        """One risk-cluster boundary per family from its smoothed key rates.

        The historical rates of a family's keys fall into a low-risk and a
        high-risk cluster; the widest gap between sorted smoothed rates is
        used as the soft vote boundary.  Pure model-side calibration; it does
        not touch the query meter.
        """
        prior = self.prior()
        boundaries = {}
        for kind in KINDS:
            rates = []
            for (family, _value), cell in self._stats.items():
                if family != kind:
                    continue
                n, f = cell[0], cell[1]
                rates.append((f + smooth * prior) / (n + smooth))
            rates.sort()
            if len(rates) < 2:
                boundaries[kind] = prior
                continue
            best_gap = -1.0
            best_mid = prior
            for position in range(len(rates) - 1):
                gap = rates[position + 1] - rates[position]
                if gap > best_gap:
                    best_gap = gap
                    best_mid = 0.5 * (rates[position] + rates[position + 1])
            boundaries[kind] = best_mid
        return boundaries

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def payload(self):
        """Canonical order-independent compact encoding without the header."""
        return _encode_payload(self._total_n, self._total_f, self._stats)

    def dump(self, meter=None):
        return HEADER + self.payload()

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        total_n, total_f, stats = _decode_payload(data[len(HEADER):])
        instance = cls()
        instance._total_n = total_n
        instance._total_f = total_f
        instance._stats = stats
        instance._version = 1
        return instance
