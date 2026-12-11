"""Probe answering: turn canonical probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one canonical probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Cost model
----------
Every accepted probe costs one ``query_ops`` unit for the store lookup.  The
first probe for a ``(family, value)`` key misses the store and pays one more
``query_ops`` unit plus one ``index_reads`` unit for the single main-table
read; its cell is then parked in the bounded LRU store.  Every later probe for
the same key is served from the store, so the work is flat in the number of
manifests and a repeated probe batch costs strictly less than the first pass.
"""

from __future__ import annotations

from .ingest import bump


def resolve(index, cache, kind, value, meter=None):
    """Return the cell stat for one key, reading the main table only on miss."""
    stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "query_ops")
        bump(meter, "index_reads")
        stat = index.examine(kind, value, meter)
        cache.store(kind, value, stat, meter)
        # The store keeps a defensive copy; answer from the fresh table stat.
        stat = cache.peek(kind, value) or stat
    return stat


def answer(index, cache, request, meter=None):
    """Answer one canonical probe from the store, reading the table on miss."""
    bump(meter, "query_ops")
    kind = request["facet"]
    value = request["key"]
    want = int(request["want"])
    stat = resolve(index, cache, kind, value, meter)
    total = int(stat["n"])
    head = list(stat["top"])[:want]
    return {"rid": request["rid"], "total": total, "head": head}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
