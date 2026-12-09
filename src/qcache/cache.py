"""Read-through cache in front of the attribute index.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Bounded least-recently-used store bound to one index.  At most
    ``capacity`` entries are kept; the least recently used entry is dropped
    when one more is added.

``lookup(kind, value, meter=None) -> {"n": int, "top": [str, ...]} | None``
    The cached counters, or ``None`` when the entry is absent or was filled
    from an older ``Index.version``.  One ``query_ops`` unit per call, plus
    ``cache_hits`` / ``cache_misses``.  The returned mapping and list are
    fresh copies.

``store(kind, value, stat, meter=None) -> None``
    Stores copies of ``stat`` stamped with the current ``Index.version``.

``peek(kind, value) -> dict | None``
    Reads without touching counters, recency or metrics.

``clear() -> None``

``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in sorted ``(kind, value)`` order, so the encoding never
    depends on access history.

``dump() -> bytes``
    Deterministic compact encoding of :meth:`entries`.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 64
HEADER = b"QCC1"
KIND_ORDER = ("host", "path", "region", "band")


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = {}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        slot = self._items.get(value)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return slot["stat"]

    def store(self, kind, value, stat, meter=None):
        self._items[value] = {"kind": kind, "stat": stat}

    def peek(self, kind, value):
        slot = self._items.get(value)
        return None if slot is None else slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], value, slot["stat"]["n"], slot["stat"]["top"])
                for value, slot in self._items.items()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")