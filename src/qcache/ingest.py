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
duplicate check, i.e. seven units.  A refused record costs one unit per
field examined up to and including the one that fails.  Parsing a query is
not charged to ``query_ops``; that counter covers cache lookups and index
reads only.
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


def _token(value, chars, max_len, case=None):
    """Canonical token, or ``None`` when the value is not one."""
    if not isinstance(value, str):
        return None
    value = value.strip()
    if case == "lower":
        value = value.lower()
    elif case == "upper":
        value = value.upper()
    if not value or len(value) > max_len:
        return None
    for char in value:
        if char not in chars:
            return None
    return value


def _integer(value, low, high):
    """The int itself when in range, else ``None``."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    if value < low or value > high:
        return None
    return value


def normalize_record(raw, meter=None):
    """Check one raw row field by field and return its canonical form."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops")
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == "rid":
            value = _token(value, _RID_CHARS, MAX_RID)
        elif name == "ts":
            value = _integer(value, 1, MAX_TS)
        elif name == "host":
            value = _token(value, _WORD_CHARS, MAX_HOST, "lower")
        elif name == "path":
            value = _token(value, _PATH_CHARS, MAX_PATH, "lower")
            if value is not None and not value.startswith("/"):
                value = None
        elif name == "region":
            value = _token(value, _RID_CHARS, MAX_RID, "upper")
            if value not in REGIONS:
                value = None
        else:  # status
            value = _integer(value, 100, 599)
        if value is None:
            raise Rejected("bad:" + name)
        out[name] = value
    return out


def normalize_query(raw, meter=None):
    """Check one raw request and return its canonical form."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)
    qid = _token(raw["qid"], _RID_CHARS, MAX_RID)
    if qid is None:
        raise Rejected("bad:qid")
    field = raw["field"]
    if not isinstance(field, str):
        raise Rejected("bad:field")
    field = field.strip().lower()
    if field not in QUERY_FIELDS:
        raise Rejected("bad:field")
    value = raw["value"]
    if not isinstance(value, str):
        raise Rejected("bad:value")
    value = value.strip()
    if field == "host":
        value = _token(value, _WORD_CHARS, MAX_HOST, "lower")
    elif field == "path":
        value = _token(value, _PATH_CHARS, MAX_PATH, "lower")
        if value is not None and not value.startswith("/"):
            value = None
    elif field == "region":
        value = value.upper()
        if value not in REGIONS:
            value = None
    else:  # band
        value = value.lower()
        if value not in BANDS:
            value = None
    if value is None:
        raise Rejected("bad:value")
    k = _integer(raw["k"], 1, MAX_K)
    if k is None:
        raise Rejected("bad:k")
    return {"qid": qid, "field": field, "value": value, "k": k}


def ingest_batch(rows, meter=None):
    """Normalise a batch of rows, keeping the rows that parse."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(rows):
        try:
            record = normalize_record(raw, meter)
            bump(meter, "ingest_ops")
            rid = record["rid"]
            if rid in seen:
                raise Rejected("duplicate:rid")
            seen.add(rid)
            accepted.append(record)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(queries, meter=None):
    """Normalise a batch of queries, keeping the queries that parse."""
    accepted = []
    rejected = []
    seen = set()
    for position, raw in enumerate(queries):
        try:
            query = normalize_query(raw, meter)
            qid = query["qid"]
            if qid in seen:
                raise Rejected("duplicate:qid")
            seen.add(qid)
            accepted.append(query)
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
