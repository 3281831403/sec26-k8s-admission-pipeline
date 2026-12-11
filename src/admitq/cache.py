"""Bounded read-through store in front of the index.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Per-``(family, value)`` counters.  At most ``capacity`` residents are kept
    with least-recently-used eviction: a lookup refreshes recency and a new
    key evicts the oldest resident when full.  ``capacity <= 0`` disables the
    store entirely (every ``store`` is a no-op and ``entries`` is empty).
``lookup(kind, value, meter=None) -> dict | None``
    The stored counter copy, or ``None`` when the key is absent.  Bumps
    ``cache_hits`` / ``cache_misses``.
``store(kind, value, stat, meter=None) -> None``
    Keeps a defensive copy of ``stat`` under LRU bounds.
``peek(kind, value) -> dict | None``
    Reads without touching counters or recency.
``clear() -> None``
``entries() -> [(kind, value, n, top), ...]``
    Live residents in LRU order (oldest first).
``dump() -> bytes``
    Deterministic, order-independent encoding of the residents.
"""

from __future__ import annotations

import zlib

from .ingest import bump
from .index import encode_cells

DEFAULT_CAPACITY = 40
HEADER = b"KAC1"


class Cache:
    """Least-recently-used front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        # Dict insertion order is the LRU order: oldest first, MRU last.
        self._items = {}

    @property
    def capacity(self):
        return self._capacity

    def _copy_stat(self, stat):
        return {"n": int(stat["n"]), "top": list(stat.get("top", ()))}

    def lookup(self, kind, value, meter=None):
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        # Refresh recency by re-inserting at the newest end.
        del self._items[key]
        self._items[key] = slot
        return slot

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        key = (kind, value)
        if key in self._items:
            del self._items[key]
        elif len(self._items) >= self._capacity:
            oldest = next(iter(self._items))
            del self._items[oldest]
        self._items[key] = self._copy_stat(stat)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else dict(slot)

    def clear(self):
        self._items.clear()

    def entries(self):
        """``[(kind, value, n, top), ...]`` in LRU order."""
        return [(kind, value, slot["n"], list(slot["top"]))
                for (kind, value), slot in self._items.items()]

    def entry_map(self):
        return {key: (slot["n"], list(slot["top"]))
                for key, slot in self._items.items()}

    def dump(self, meter=None):
        """Deterministic encoding of the residents, sorted by family/value."""
        cells = {key: [slot["n"], slot["top"]]
                 for key, slot in self._items.items()}
        return HEADER + zlib.compress(encode_cells(cells), 9)

    @classmethod
    def load_entries(cls, data, index=None, capacity=DEFAULT_CAPACITY):
        """Rebuild a cache from :meth:`dump` bytes."""
        from .index import decode_cells
        if not data.startswith(HEADER):
            raise ValueError("bad cache header")
        instance = cls(index, capacity)
        try:
            cells = decode_cells(zlib.decompress(data[len(HEADER):]))
        except zlib.error:
            return instance
        for key, cell in cells.items():
            instance._items[key] = {"n": int(cell[0]), "top": list(cell[1])}
        return instance
