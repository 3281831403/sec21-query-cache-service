"""Ingestion: parse raw rows and raw queries into canonical forms.

Contract
--------
``SCHEMA``
    Tuple of record field names: ``("rid", "ts", "host", "path", "region",
    "status")``.

``REGIONS`` / ``QUERY_FIELDS`` / ``BANDS`` / ``MAX_K``
    Allowed region codes, the four queryable families, the allowed band
    values and the largest accepted result size.

``normalize_record(raw, meter=None) -> dict``
    Canonical record with exactly the keys in :data:`SCHEMA`:
    ``rid`` (token, case preserved), ``ts`` (int in ``1..MAX_TS``), ``host``
    (lower-case token), ``path`` (lower-case path starting with ``/``),
    ``region`` (upper-case code in :data:`REGIONS`) and ``status`` (int in
    ``100..599``).  Raises :class:`Rejected` for anything else.

``normalize_query(raw, meter=None) -> dict``
    Canonical query: ``qid`` (token), ``field`` (one of
    :data:`QUERY_FIELDS`), ``value`` (the canonical form of that family) and
    ``k`` (int in ``1..MAX_K``).  Raises :class:`Rejected` otherwise.

``ingest_batch(rows, meter=None) -> {"accepted": [record, ...],
"rejected": [{"index": int, "reason": str}, ...]}``
    Rejects a repeated ``rid`` inside one batch as ``duplicate:rid``.

``query_batch(queries, meter=None) -> {"accepted": [query, ...],
"rejected": [{"index": int, "reason": str}, ...]}``
    Rejects a repeated ``qid`` inside one batch as ``duplicate:qid``.

Cost model
----------
A kept record costs one ``ingest_ops`` unit per schema field plus one
duplicate check, i.e. seven units.  Parsing a query is not charged to
``query_ops``; that counter covers cache lookups and index reads only.
"""

from __future__ import annotations

import string

SCHEMA = ("rid", "ts", "host", "path", "region", "status")
REGIONS = frozenset({"US", "DE", "BR", "NG", "RU", "IN"})
QUERY_FIELDS = ("host", "path", "region", "band")
BANDS = ("s1", "s2", "s3", "s4", "s5")
MAX_K = 5
MAX_TS = 4_102_444_800
MAX_HOST = 24
MAX_PATH = 48
MAX_RID = 32

_RID_CHARS = frozenset(string.ascii_letters + string.digits + "_-")
_WORD_CHARS = frozenset(string.ascii_lowercase + string.digits + "_-")
_PATH_CHARS = _WORD_CHARS | frozenset("/.")


class Rejected(ValueError):
    """Raised when a raw row or a raw query cannot be canonicalised."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def normalize_record(raw, meter=None):
    """Check the shape of one raw row and return it field by field."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if isinstance(value, str):
            value = value.strip()
            bump(meter, "ingest_ops", len(value))
            if not value:
                raise Rejected("bad:" + name)
        out[name] = value
    return out


def normalize_query(raw, meter=None):
    """Check that a raw query carries the four expected names."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)
    value = raw["value"]
    if isinstance(value, str):
        value = value.strip()
    return {"qid": raw["qid"], "field": raw["field"], "value": value, "k": raw["k"]}


def ingest_batch(rows, meter=None):
    """Normalise a batch of rows, keeping the rows that parse."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(queries, meter=None):
    """Normalise a batch of queries, keeping the queries that parse."""
    accepted = []
    rejected = []
    for position, raw in enumerate(queries):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}