"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary normally carries.
``build(answers, truth=None, metrics=None) -> dict``
    Build a short summary for ``answers``.
"""

from __future__ import annotations

import hashlib

FIELDS = ('manifests', 'admitted', 'turned_away', 'turned_away_by_reason', 'checks', 'decided', 'undecided', 'exact', 'exact_share', 'parse_cost', 'index_cost', 'decide_cost', 'reads', 'cache_hits', 'cache_misses', 'shards', 'seal', 'bytes')


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    return {
        "manifests": len(answers),
        "admitted": int(metrics.get("accepted", 0)),
        "cache_hits": int(metrics.get("cache_hits", 0)),
        "cache_misses": int(metrics.get("cache_misses", 0)),
        "seal": 1,
        "bytes": 0,
    }
