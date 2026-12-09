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

import zlib

from .ingest import bump

DEFAULT_CAPACITY = 64
HEADER = b"QCC1"
KIND_ORDER = ("host", "path", "region", "band")
_LEVEL = 9


class Cache:
    """Front store of per-key counters."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(1, int(capacity))
        self._items = {}

    def _purge_stale(self):
        """Drop entries filled from an older index version."""
        version = self._index.version
        stale = [key for key, slot in self._items.items() if slot["version"] != version]
        for key in stale:
            del self._items[key]

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None or slot["version"] != self._index.version:
            if slot is not None:
                del self._items[key]
            bump(meter, "cache_misses")
            return None
        # Refresh recency: a hit makes this the most recently used entry.
        del self._items[key]
        self._items[key] = slot
        bump(meter, "cache_hits")
        stat = slot["stat"]
        return {"n": stat["n"], "top": list(stat["top"])}

    def store(self, kind, value, stat, meter=None):
        key = (kind, value)
        if key in self._items:
            del self._items[key]
        self._items[key] = {
            "kind": kind,
            "stat": {"n": int(stat["n"]), "top": list(stat["top"])},
            "version": self._index.version,
        }
        while len(self._items) > self._capacity:
            oldest = next(iter(self._items))
            del self._items[oldest]

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        if slot is None or slot["version"] != self._index.version:
            return None
        return slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        self._purge_stale()
        out = [
            (slot["kind"], value, slot["stat"]["n"], list(slot["stat"]["top"]))
            for (kind, value), slot in self._items.items()
        ]
        out.sort(key=lambda entry: (entry[0], entry[1]))
        return out

    def body(self):
        """Sorted plain-text form of the live entries, one line per key."""
        lines = [
            "%s %s %d %s" % (kind, value, n, ",".join(top))
            for kind, value, n, top in self.entries()
        ]
        return "\n".join(lines).encode("utf-8")

    def dump(self, meter=None):
        return HEADER + zlib.compress(self.body(), _LEVEL)
