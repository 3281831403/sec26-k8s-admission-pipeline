"""Pipeline: entry point wiring intake, index, cache, answering, summary.

Contract
--------
``Pipeline(capacity=40)``
    Empty model with a bounded LRU staging store.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Validates one batch once; accepted canonical records are folded into the
    index and refused rows are counted with reasons and never reach it.
``Pipeline.query(requests) -> [answer, ...]``
    One answer per accepted probe, in input order; malformed or duplicate
    probes are refused and do not disturb the others.
``Pipeline.snapshot() -> bytes``
    One compact, order-independent byte string for the canonical table state.
``Pipeline.metrics() -> dict``
    Cumulative counter mapping.
``Pipeline.report(truth=None) -> dict``
    The eighteen-column summary over the last answers and the meters.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"KAS1"


class Pipeline:
    """Model state for one admission review batch."""

    def __init__(self, capacity=cache_module.DEFAULT_CAPACITY, cache_capacity=None):
        if cache_capacity is not None:
            capacity = cache_capacity
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity)
        self._meter = {}
        self._answers = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        for entry in batch["rejected"]:
            report_module.record_rejection(self._meter, entry["reason"])
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        ingest.bump(self._meter, "rejected", len(batch["rejected"]))
        self._meter["shards"] = self._index.entries()
        return {"accepted": len(batch["accepted"]),
                "rejected": len(batch["rejected"])}

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        ingest.bump(self._meter, "requests_seen", len(requests))
        ingest.bump(self._meter, "refused", len(batch["rejected"]))
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        ingest.bump(self._meter, "answered", len(self._answers))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        # The counter table is the canonical model state: it carries every
        # cell's count and leading identifiers in a sorted compressed form,
        # so the export is tiny and independent of ingestion order, batching
        # and probe order.  The LRU staging store is a derived read-through
        # cache and is not part of the canonical export.
        return self._index.dump(self._meter)

    def report(self, truth=None):
        snapshot = self.snapshot()
        return report_module.build(
            self._answers, truth, self.metrics(),
            nbytes=len(snapshot), shards=self._index.entries(), seal=1)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
