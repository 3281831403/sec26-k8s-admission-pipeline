"""Intake: read raw manifests and raw probes field by field.

Contract
--------
``SCHEMA``
    Record fields, in order: ``('mid', 'ns', 'kind', 'reps', 'cpu')``.
``FACETS``
    The queryable families: ``('ns', 'kind', 'repb', 'cpub')``.
``normalize_record(raw, meter=None) -> dict``
    Returns a fresh mapping with exactly the keys in :data:`SCHEMA`, text
    trimmed and folded to its canonical casing.  Raises :class:`Rejected` for
    a row that is not a mapping, misses a key, carries a value of the wrong
    shape or outside the accepted domain.
``normalize_request(raw, meter=None) -> dict``
    Canonical probe with ``rid``, ``facet``, ``key`` and ``want``; raises
    :class:`Rejected` for a malformed or out-of-domain probe.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into accepted and refused items, keeping the position and
    one reason per refusal.  Repeated probe identifiers are refused as
    ``duplicate:rid``.

Cost model
----------
Every attempted row is charged one ``ingest_ops`` unit per schema field it
passes through (the field that fails is charged too, matching the field-by-
field read).  Every attempted probe is charged one unit for its four-field
read.  Refused items never reach the index.
"""

from __future__ import annotations

import string

SCHEMA = ('mid', 'ns', 'kind', 'reps', 'cpu')
FACETS = ('ns', 'kind', 'repb', 'cpub')
REQUEST_FIELDS = ('rid', 'facet', 'key', 'want')
MAX_HEAD = 5
MAX_ID = 24
ID_FIELD = 'mid'

TOKEN_CHARS = frozenset(string.ascii_letters + string.digits + "_-")

# Canonical vocabulary of the workload corpus (mirrors tests/corpus.py).
NAMESPACES = frozenset(("default", "kube-system", "payments", "search",
                        "edge", "batch", "monitor", "dev"))
KINDS = frozenset(("deploy", "statefulset", "daemonset", "job", "cronjob"))
REP_BANDS = frozenset(("r0", "r1", "r2", "r3", "r4"))
CPU_BANDS = frozenset(("c0", "c1", "c2", "c3", "c4"))
PROBE_KEY_DOMAINS = {
    "ns": NAMESPACES,
    "kind": KINDS,
    "repb": REP_BANDS,
    "cpub": CPU_BANDS,
}

# A manifest replica/CPU request must be a genuine integer inside the gate
# bounds; the deterministic dirty rows use 1001/-1 and 64001 for the
# out-of-range shapes and a string for the wrong-type shape.
MIN_REPS = 0
MAX_REPS = 1000
MIN_CPU = 0
MAX_CPU = 64000

MIN_WANT = 1
MAX_WANT = MAX_HEAD


class Rejected(ValueError):
    """Raised when a raw row or a raw probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _token(value):
    """True when ``value`` is a non-empty identifier token within length."""
    if not isinstance(value, str):
        return False
    value = value.strip()
    return bool(value) and len(value) <= MAX_ID and all(ch in TOKEN_CHARS for ch in value)


def _copy_row(raw, meter):
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == "reps":
            # ``bool`` is an ``int`` subclass; a replica count is never bool.
            if isinstance(value, bool) or not isinstance(value, int):
                raise Rejected("bad:reps")
            if value < MIN_REPS or value > MAX_REPS:
                raise Rejected("range:reps")
            out[name] = value
            continue
        if name == "cpu":
            if isinstance(value, bool) or not isinstance(value, int):
                raise Rejected("bad:cpu")
            if value < MIN_CPU or value > MAX_CPU:
                raise Rejected("range:cpu")
            out[name] = value
            continue
        if not isinstance(value, str):
            raise Rejected("bad:" + name)
        value = value.strip()
        if name == ID_FIELD:
            # The manifest id is case-preserved; only surrounding whitespace
            # is canonicalised, matching the independent corpus canonical.
            if not value or len(value) > MAX_ID or any(ch not in TOKEN_CHARS for ch in value):
                raise Rejected("bad:mid")
            out[name] = value
            continue
        value = value.lower()
        if not value or len(value) > MAX_ID or any(ch not in TOKEN_CHARS for ch in value):
            raise Rejected("bad:" + name)
        if name == "ns" and value not in NAMESPACES:
            raise Rejected("unknown:ns")
        if name == "kind" and value not in KINDS:
            raise Rejected("unknown:kind")
        out[name] = value
    return out


def normalize_record(raw, meter=None):
    """Copy one raw row field by field, refusing anything out of shape."""
    return _copy_row(raw, meter)


def _copy_request(raw, meter):
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(REQUEST_FIELDS))
        raise Rejected("not-a-mapping")
    bump(meter, "ingest_ops")
    for name in REQUEST_FIELDS:
        if name not in raw:
            raise Rejected("missing:" + name)
    rid = raw["rid"]
    if not _token(rid):
        raise Rejected("bad:rid")
    facet = raw["facet"]
    if not isinstance(facet, str) or facet.strip().lower() not in FACETS:
        raise Rejected("bad:facet")
    facet = facet.strip().lower()
    key = raw["key"]
    if not _token(key):
        raise Rejected("bad:key")
    key = key.strip().lower()
    if key not in PROBE_KEY_DOMAINS[facet]:
        raise Rejected("unknown:key")
    want = raw["want"]
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("bad:want")
    if want < MIN_WANT or want > MAX_WANT:
        raise Rejected("range:want")
    return {"rid": rid.strip(), "facet": facet, "key": key, "want": want}


def normalize_request(raw, meter=None):
    """Copy one raw probe field by field, refusing anything out of shape."""
    return _copy_request(raw, meter)


def ingest_batch(rows, meter=None):
    """Read a batch of rows, keeping the ones that pass every check."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(_copy_row(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes; malformed or repeated rids are refused."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(requests):
        try:
            request = _copy_request(raw, meter)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
            continue
        if request["rid"] in seen:
            rejected.append({"index": position, "reason": "duplicate:rid"})
            continue
        seen.add(request["rid"])
        accepted.append(request)
    return {"accepted": accepted, "rejected": rejected}
