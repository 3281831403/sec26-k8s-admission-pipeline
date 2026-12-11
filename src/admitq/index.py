"""Counters per family and value over accepted workload manifests.

Contract
--------
``KINDS``
    Ordered tuple of the queryable families: ``('ns', 'kind', 'repb', 'cpub')``.
``TOP``
    Number of leading identifiers a cell keeps (the largest probe ``want``).
``key_of(kind, record) -> str``
    The canonical value one record contributes to one family.
``Index.add(record, meter=None) -> None``
    Fold one canonical record into the four counter cells.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and ascending leading identifiers for one key; empty when the
    key was never seen.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored cells and the sorted ``(family, value)`` keys.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact, order-independent encoding of the whole counter table.

Only counters are retained: every accepted manifest is fully summarised by
its four cells (count plus the five smallest identifiers per cell), so the
export stays tiny and is identical no matter the ingestion order.
"""

from __future__ import annotations

import zlib

from .ingest import ID_FIELD, bump

KINDS = ('ns', 'kind', 'repb', 'cpub')
TOP = 5
HEADER = b"KAI1"

# The first two families read a canonical field directly; the other two are
# the size bands the review must be able to ask about.
BUILD_KINDS = KINDS


def classify_reps(reps):
    """Replica band of one manifest (boundaries match tests/corpus.py)."""
    value = int(reps)
    if value == 0:
        return "r0"
    if value <= 3:
        return "r1"
    if value <= 10:
        return "r2"
    if value <= 50:
        return "r3"
    return "r4"


def classify_cpu(cpu):
    """CPU request band of one manifest."""
    value = int(cpu)
    if value < 500:
        return "c0"
    if value < 1000:
        return "c1"
    if value < 2000:
        return "c2"
    if value < 4000:
        return "c3"
    return "c4"


DERIVE = {"repb": ("reps", classify_reps), "cpub": ("cpu", classify_cpu)}

_KIND_INDEX = {kind: position for position, kind in enumerate(KINDS)}


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = DERIVE.get(kind)
    if rule is not None:
        source, classify = rule
        return classify(record[source])
    return record[kind]


def _offer(top, rid):
    """Keep the leading identifiers, ascending and de-duplicated."""
    if rid not in top:
        top.append(rid)
    top.sort()
    if len(top) > TOP:
        del top[TOP:]


def _sort_key(item):
    kind, value = item
    return (_KIND_INDEX.get(kind, len(KINDS)), str(value))


def encode_cells(cells):
    """Encode sorted cells as a deterministic TSV payload."""
    lines = []
    for (kind, value), cell in sorted(cells.items(), key=_sort_key):
        n, top = cell
        lines.append("%s\t%s\t%d\t%s" % (kind, value, int(n), ",".join(top)))
    return "\n".join(lines).encode("utf-8")


def decode_cells(payload):
    """Inverse of :func:`encode_cells`."""
    cells = {}
    text = payload.decode("utf-8")
    if not text:
        return cells
    for line in text.split("\n"):
        if not line:
            continue
        kind, value, count, top = line.split("\t", 3)
        cells[(kind, value)] = [int(count),
                                [rid for rid in top.split(",") if rid]]
    return cells


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        # One fold unit per family the record contributes to.
        bump(meter, "index_ops", len(BUILD_KINDS))
        for kind in BUILD_KINDS:
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": list(cell[1])}

    def entries(self):
        """Number of stored ``(family, value)`` cells."""
        return len(self._stats)

    def keys(self):
        """Sorted list of stored keys."""
        return sorted(self._stats, key=_sort_key)

    def cell_records(self):
        """Every cell as ``(kind, value, n, top)`` in deterministic order."""
        return [(kind, value, int(cell[0]), list(cell[1]))
                for (kind, value), cell in sorted(self._stats.items(), key=_sort_key)]

    def dump(self, meter=None):
        """Order-independent compact encoding of the counter table."""
        return HEADER + zlib.compress(encode_cells(self._stats), 9)

    @classmethod
    def load(cls, data):
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad index header")
        try:
            payload = zlib.decompress(bytes(data[len(HEADER):]))
        except zlib.error:
            # Tolerate the earlier JSON cell encoding used by the scaffold.
            import json
            payload = data[len(HEADER):]
            raw = json.loads(payload.decode("utf-8"))
            instance = cls()
            for kind, value, n, top in raw.get("cells", []):
                instance._stats[(kind, value)] = [int(n), list(top)]
            return instance
        instance = cls()
        instance._stats = decode_cells(payload)
        return instance
