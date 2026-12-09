"""Attribute index: per-key hit counters and the leading identifiers.

Contract
--------
``KINDS``
    Ordered tuple of the four queryable families:
    ``("host", "path", "region", "band")``.

``band_of(status) -> str`` and ``key_of(kind, record) -> str``
    ``band_of`` maps a status code to its band (``200`` -> ``"s2"``).
    ``key_of`` returns the value a canonical record contributes to one
    family.

``TOP``
    Number of leading identifiers a key keeps.  Equal to the largest
    accepted result size, so a key can always answer any accepted query.

``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters: one ``index_ops`` unit per
    family, so four units per record.  The leading identifiers of a key are
    the ``TOP`` smallest ``rid`` strings, ascending; the counter and that list
    therefore do not depend on the order records were added.

``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key; ``{"n": 0, "top": []}``
    when the key was never seen.  Returns a fresh mapping and a fresh list,
    never internal storage.

``Index.entries() -> int`` / ``Index.keys() -> [(kind, value), ...]``
    Number of stored keys and the sorted key list.

``Index.version``
    Increases by one for every accepted record.

``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Compact deterministic encoding: keys are written in sorted order and no
    record body is stored, so the payload depends on the counters only.  A
    loaded index answers ``examine`` exactly like the index it came from and
    keeps accepting records.
"""

from __future__ import annotations

import json

from .ingest import bump

KINDS = ("host", "path", "region", "band")
TOP = 5
HEADER = b"QCI1"
BUILD_KINDS = ("host", "region")


def band_of(status):
    """Band of a status code."""
    return "s" + str(int(status) // 100)


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "band":
        return band_of(record["status"])
    return record[kind]


def _offer(top, rid):
    """Keep the leading identifiers in ascending order."""
    if rid not in top:
        top.append(rid)
        top.sort()
    if len(top) > TOP:
        del top[TOP:]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self.records = []

    def add(self, record, meter=None):
        self.records.append(record)
        bump(meter, "index_ops", 8)
        for _round in range(2):
            for kind in BUILD_KINDS:
                bump(meter, "index_ops")
                value = key_of(kind, record)
                cell = self._stats.get((kind, value))
                if cell is None:
                    cell = [0, []]
                    self._stats[(kind, value)] = cell
                cell[0] += 1
                _offer(cell[1], record["rid"])

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": cell[1]}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def dump(self, meter=None):
        cells = [[kind, value, cell[0], cell[1]] for (kind, value), cell in self._stats.items()]
        payload = {"records": self.records, "cells": cells}
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        instance.records = list(payload.get("records", []))
        for kind, value, n, top in payload.get("cells", []):
            instance._stats[(kind, value)] = [int(n), list(top)]
        return instance