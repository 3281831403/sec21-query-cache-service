"""Pipeline: the entry point wiring ingestion, index, cache, query and report.

Contract
--------
``Pipeline()``
    Empty model.

``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Canonicalises one batch, folds the accepted records into the index and
    folds the counts into the meter.  Rows that are refused never reach the
    model.

``Pipeline.query(rows) -> [answer, ...]``
    Canonicalises the requests, refuses the bad ones and returns one answer
    per accepted request, in input order.

``Pipeline.snapshot() -> bytes``
    One deterministic byte string for the whole model state.

``Pipeline.metrics() -> dict``
    Counter mapping, including ``entries`` and ``cache_entries``.

``Pipeline.report(truth=None) -> dict``
    :func:`qcache.report.build` over the last answers, plus ``bytes``.

``run(rows, queries, truth=None) -> {"answers", "report", "snapshot",
"bytes"}``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

import zlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"QCS1"
_SEPARATOR = b"\n#\n"
_LEVEL = 9


class Pipeline:
    """Model state for one corpus."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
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
        seen = set()
        accepted = 0
        rejected = 0
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
                ingest.bump(self._meter, "ingest_ops")
                rid = record["rid"]
                if rid in seen:
                    raise ingest.Rejected("duplicate:rid")
                seen.add(rid)
            except ingest.Rejected:
                rejected += 1
                continue
            self._index.add(record, self._meter)
            accepted += 1
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "rejected", rejected)
        return {"accepted": accepted, "rejected": rejected}

    def query(self, rows):
        rows = list(rows)
        batch = ingest.query_batch(rows, self._meter)
        self._answers = query_module.answer_all(self._index, self._cache, batch["accepted"], self._meter)
        ingest.bump(self._meter, "queries_seen", len(rows))
        ingest.bump(self._meter, "queries_answered", len(batch["accepted"]))
        ingest.bump(self._meter, "queries_rejected", len(batch["rejected"]))
        return self._answers

    def metrics(self):
        meter = dict(self._meter)
        meter["entries"] = self._index.entries()
        meter["cache_entries"] = len(self._cache.entries())
        return meter

    def snapshot(self):
        body = self._index.body() + _SEPARATOR + self._cache.body()
        return HEADER + zlib.compress(body, _LEVEL)

    def report(self, truth=None):
        summary = report_module.build(self._answers, truth, self.metrics())
        summary["bytes"] = len(self.snapshot())
        return summary


def run(rows, queries, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(queries)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {"answers": answers, "report": summary, "snapshot": snapshot, "bytes": len(snapshot)}
