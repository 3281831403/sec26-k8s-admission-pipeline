"""Reporting: fold answers and counters into the eighteen-field summary.

Contract
--------
``FIELDS``
    The exact ordered set of summary columns the acceptance checks require;
    ``build`` returns a mapping with precisely these names.
``build(answers, truth=None, metrics=None, nbytes=None, shards=None,
seal=1) -> dict``
    Aggregate the last answered probes and the pipeline meters into the
    operational summary.  When ``truth`` is the corpus mapping
    ``rid -> (total, head)`` the exact-match count and share are computed with
    the same rule as ``tests/corpus.quality``.
"""

from __future__ import annotations

FIELDS = ('manifests', 'admitted', 'turned_away', 'turned_away_by_reason',
          'checks', 'decided', 'undecided', 'exact', 'exact_share',
          'parse_cost', 'index_cost', 'decide_cost', 'reads',
          'cache_hits', 'cache_misses', 'shards', 'seal', 'bytes')

# Summary column -> meter counter (the same mapping tools/bench.py uses as
# its fallback).  Every column is always present.
COUNTER_FIELDS = {
    'manifests': 'rows_seen',
    'admitted': 'accepted',
    'turned_away': 'rejected',
    'checks': 'requests_seen',
    'decided': 'answered',
    'undecided': 'refused',
    'parse_cost': 'ingest_ops',
    'index_cost': 'index_ops',
    'decide_cost': 'query_ops',
    'reads': 'index_reads',
    'cache_hits': 'cache_hits',
    'cache_misses': 'cache_misses',
}


def _match_stats(answers, truth):
    """Return ``(correct, seen)`` over answers that carry a truth."""
    if not truth:
        return 0, 0
    correct = 0
    seen = 0
    for answer in answers or ():
        wanted = truth.get(answer["rid"])
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    return correct, seen


def record_rejection(metrics, reason):
    """Account one refused row/probe under its reason category."""
    reasons = metrics.setdefault("turned_away_by_reason", {})
    reasons[reason] = int(reasons.get(reason, 0)) + 1


def build(answers, truth=None, metrics=None, nbytes=None, shards=None, seal=1):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    answers = list(answers or ())

    summary = {}
    for name, counter in COUNTER_FIELDS.items():
        summary[name] = int(metrics.get(counter, 0))

    reasons = metrics.get("turned_away_by_reason") or {}
    # Sorted categories so the mapping (and any text rendering) is stable
    # independent of the order rows arrived in.
    summary["turned_away_by_reason"] = {
        str(key): int(value) for key, value in sorted(reasons.items())
    }

    correct, seen = _match_stats(answers, truth)
    summary["exact"] = correct
    summary["exact_share"] = float(correct) / float(seen) if seen else 0.0

    summary["shards"] = int(shards if shards is not None
                            else metrics.get("shards", summary["shards"]))
    summary["seal"] = int(seal)
    summary["bytes"] = int(nbytes if nbytes is not None
                           else metrics.get("bytes", 0))

    # Emit exactly the contracted columns in FIELDS order.
    return {name: summary[name] for name in FIELDS}
