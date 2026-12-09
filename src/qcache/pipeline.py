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

import json

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"QCS1"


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
        for raw in rows:
            try:
                ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                pass
        batch = ingest.ingest_batch(rows, self._meter)
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(batch["accepted"]))
        return {"accepted": len(batch["accepted"]), "rejected": len(batch["rejected"])}

    def query(self, rows):
        rows = list(rows)
        self._answers = query_module.answer_all(self._index, self._cache, rows, self._meter)
        ingest.bump(self._meter, "queries_seen", len(rows))
        ingest.bump(self._meter, "queries_answered", len(rows))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        payload = {
            "records": self._index.records,
            "cache": self._cache.entries(),
        }
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    def report(self, truth=None):
        return report_module.build(self._answers, truth, self.metrics())


def run(rows, queries, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(queries)
    snapshot = pipe.snapshot()
    summary = report_module.build(answers, truth, pipe.metrics())
    return {"answers": answers, "report": summary, "snapshot": snapshot, "bytes": len(snapshot)}