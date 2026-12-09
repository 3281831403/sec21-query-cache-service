"""Query answering: turn canonical queries into ranked hits.

Contract
--------
``answer(index, cache, query, meter=None) -> {"qid": str, "count": int,
"top": [str, ...]}``
    One answer for one canonical query.  Every family value is read through
    the cache first; a miss reads the index and fills the cache.  ``count``
    is the number of indexed records sharing that family value and ``top``
    the first ``k`` leading identifiers, ascending.

``answer_all(index, cache, queries, meter=None) -> [answer, ...]``
    One answer per input query, in input order.  A request with
    ``cache=None`` reads the index directly.

Cost model
----------
A cached read costs one ``query_ops`` unit.  A miss costs three units (one
lookup plus two for the index read) and one ``index_reads`` unit.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, query, meter=None):
    """Answer one canonical query by walking the stored records."""
    field = query["field"]
    value = query["value"]
    size = int(query["k"])
    count = 0
    tops = []
    for record in getattr(index, "records", []):
        bump(meter, "query_ops")
        if record.get(field) == value:
            count += 1
            tops.append(record["rid"])
    tops.sort()
    return {"qid": query["qid"], "count": count, "top": tops[:size]}


def answer_all(index, cache, queries, meter=None):
    """Answer every query in input order."""
    return [answer(index, cache, query, meter) for query in queries]