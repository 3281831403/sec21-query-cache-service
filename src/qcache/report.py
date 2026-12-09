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


def _counter(metrics, name):
    return int(metrics.get(name, 0))


def build(hits, truth=None, metrics=None):
    """Build the operational summary for ``hits``."""
    metrics = metrics or {}
    hits = list(hits or [])
    correct = 0
    if truth:
        for hit in hits:
            wanted = truth.get(hit["qid"])
            if wanted is None:
                continue
            if int(hit["count"]) == int(wanted[0]) and list(hit["top"]) == list(wanted[1]):
                correct += 1
    answered = len(hits)
    ordered = sorted(hits, key=lambda hit: hit["qid"])
    digest = hashlib.sha256(
        "\n".join(
            "%s:%d:%s" % (hit["qid"], int(hit["count"]), ",".join(hit["top"]))
            for hit in ordered
        ).encode("utf-8")
    ).hexdigest()
    return {
        "rows_seen": _counter(metrics, "rows_seen"),
        "accepted": _counter(metrics, "accepted"),
        "rejected": _counter(metrics, "rejected"),
        "queries_seen": _counter(metrics, "queries_seen"),
        "queries_answered": answered,
        "queries_rejected": _counter(metrics, "queries_rejected"),
        "correct": correct,
        "accuracy": (float(correct) / answered) if answered else 0.0,
        "ingest_ops": _counter(metrics, "ingest_ops"),
        "index_ops": _counter(metrics, "index_ops"),
        "query_ops": _counter(metrics, "query_ops"),
        "index_reads": _counter(metrics, "index_reads"),
        "cache_hits": _counter(metrics, "cache_hits"),
        "cache_misses": _counter(metrics, "cache_misses"),
        "entries": _counter(metrics, "entries"),
        "cache_entries": _counter(metrics, "cache_entries"),
        "digest": digest,
    }
