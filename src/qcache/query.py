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


def _read_index(index, kind, value, meter=None):
    """Read one key straight from the index: two units plus one index read."""
    stat = index.examine(kind, value, meter)
    bump(meter, "query_ops", 2)
    bump(meter, "index_reads")
    return stat


def answer(index, cache, query, meter=None):
    """Answer one canonical query through the cache in front of the index."""
    field = query["field"]
    value = query["value"]
    size = int(query["k"])
    if cache is None:
        stat = _read_index(index, field, value, meter)
    else:
        stat = cache.lookup(field, value, meter)
        if stat is None:
            stat = _read_index(index, field, value, meter)
            cache.store(field, value, stat, meter)
    return {"qid": query["qid"], "count": int(stat["n"]), "top": list(stat["top"][:size])}


def answer_all(index, cache, queries, meter=None):
    """Answer every query in input order."""
    return [answer(index, cache, query, meter) for query in queries]
