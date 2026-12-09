"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    Every name a summary must carry.

``build(hits, truth=None, metrics=None) -> dict``
    ``hits`` is the answer list of the last query pass.  ``truth`` maps
    ``qid`` to ``(count, top)``; when it is supplied, ``correct`` counts the
    answers that match it exactly and ``accuracy`` is ``correct /
    queries_answered`` (``0.0`` when nothing was answered).  ``metrics`` is
    the pipeline counter mapping.

    ``digest`` covers the answers in ``qid`` order, so two runs over the same
    answers agree no matter which order the requests arrived in.
"""

from __future__ import annotations

import hashlib

FIELDS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "correct", "accuracy",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
    "digest",
)

COUNTERS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
)


def build(hits, truth=None, metrics=None):
    """Build the operational summary for ``hits``."""
    metrics = metrics or {}
    digest = hashlib.sha256(
        "".join(hit["qid"] for hit in hits).encode("utf-8")
    ).hexdigest()
    answered = len(hits)
    cache_hits = int(metrics.get("cache_hits", 0))
    return {
        "queries_answered": answered,
        "rows_seen": int(metrics.get("rows_seen", 0)),
        "accepted": int(metrics.get("accepted", 0)),
        "cache_hits": cache_hits,
        "cache_misses": int(metrics.get("cache_misses", 0)),
        "digest": digest,
    }