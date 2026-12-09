"""Print every goal of the query cache service next to its budget.

Usage:
    python tools/bench.py
    python tools/bench.py --scale small
    python tools/bench.py --scale large
    python tools/bench.py --scale tenfold
"""

import argparse
import sys
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import expected, malformed_queries, malformed_rows, make_corpus, quality  # noqa: E402

import qcache  # noqa: E402
import qcache.index as index_module  # noqa: E402

ACC_MIN = 0.95
BYTES_MAX = 6702
BYTES_SECOND_MAX = 6990
CACHE_CAPACITY = 64
TOTAL_KEYS = 70

PROFILES = {
    "small": {"rows": 600, "queries": 300, "query_ops": 519, "index_reads": 68,
              "ingest_ops": 4410, "index_ops": 2520, "bytes_second": 7393},
    "large": {"rows": 1200, "queries": 600, "query_ops": 904, "index_reads": 91,
              "ingest_ops": 8820, "index_ops": 5040, "bytes_second": 7405},
    "tenfold": {"rows": 12000, "queries": 6000, "query_ops": 7279, "index_reads": 386,
                "ingest_ops": 88200, "index_ops": 50400, "bytes_second": 7536,
                "peak_kib": 5936},
}
DEFAULT_SCALES = ("small", "large")


def count_examine():
    calls = {"n": 0}
    original = index_module.Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return original(self, kind, value, meter)

    index_module.Index.examine = counted
    return calls, original


def consistency_gaps(pipe):
    gaps = 0
    for kind, value, n, top in pipe.cache.entries():
        stat = pipe.index.examine(kind, value)
        if (n, list(top)) != (stat["n"], list(stat["top"])):
            gaps += 1
    return gaps


def safe(call, default=None):
    try:
        return call()
    except Exception as error:  # noqa: BLE001 - the bench reports, it does not judge
        return "error:%s" % type(error).__name__


def run(scale):
    profile = PROFILES[scale]
    rows = profile["rows"]
    requests = profile["queries"]
    train, query_rows = make_corpus(6101, rows, requests)
    truth = expected(train, query_rows)

    calls, original = count_examine()
    tracemalloc.start()
    try:
        out = safe(lambda: qcache.run(train, query_rows, truth), {})
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
        index_module.Index.examine = original
    if not out:
        out = {"answers": [], "snapshot": b"", "report": {}}
    _correct, accuracy = quality(out["answers"], truth)
    summary = out["report"]

    pipe = qcache.Pipeline()
    safe(lambda: pipe.ingest(train))
    safe(lambda: pipe.query(query_rows))
    cached = safe(lambda: pipe.cache.entries(), []) or []
    gaps = safe(lambda: consistency_gaps(pipe), "error")

    bad = malformed_rows(60)
    entries_before = pipe.index.entries()
    refused = safe(lambda: pipe.ingest(bad)["rejected"], "error")
    growth = pipe.index.entries() - entries_before

    bad_queries = malformed_queries(30)
    answers_before = safe(lambda: len(pipe.query(query_rows)), "error")
    answers_after = safe(lambda: len(pipe.query(query_rows[:40] + bad_queries + query_rows[40:])), "error")
    refused_requests = "error" if not isinstance(answers_after, int) else len(query_rows) + len(bad_queries) - answers_after

    test_probe = qcache.Pipeline()
    safe(lambda: test_probe.ingest(train))
    safe(lambda: test_probe.query(query_rows))
    first_pass = test_probe.metrics().get("query_ops", 0)
    safe(lambda: test_probe.query(query_rows))
    second_pass = test_probe.metrics().get("query_ops", 0) - first_pass

    shuffled = list(train)
    import random
    random.Random(4242).shuffle(shuffled)
    mixed = safe(lambda: qcache.run(shuffled, query_rows, truth), {})
    stable = bool(mixed) and out["snapshot"] == mixed["snapshot"]

    second_rows, _ = make_corpus(6210, rows // 2, 0)
    second_rows = [dict(row, rid="b" + row["rid"]) for row in second_rows]
    growth_pipe = qcache.Pipeline()
    safe(lambda: growth_pipe.ingest(train))
    safe(lambda: growth_pipe.query(query_rows))
    safe(lambda: growth_pipe.ingest(second_rows))
    safe(lambda: growth_pipe.query(query_rows))
    second_bytes = safe(lambda: len(growth_pipe.snapshot()), "error")

    print("scale=%s rows=%d requests=%d" % (scale, rows, requests))
    print("  accuracy          current %.4f   floor %.2f   ok=%s" % (accuracy, ACC_MIN, accuracy >= ACC_MIN))
    print("  query_ops         current %-8s ceil %-6d ok=%s"
          % (summary.get("query_ops"), profile["query_ops"],
             (summary.get("query_ops") or 10 ** 9) <= profile["query_ops"]))
    print("  index_reads       current %-8s ceil %-6d ok=%s (calls %d)"
          % (summary.get("index_reads"), profile["index_reads"],
             (summary.get("index_reads") or 10 ** 9) <= profile["index_reads"], calls["n"]))
    print("  snapshot_bytes    current %-8s ceil %-6d ok=%s"
          % (summary.get("bytes"), BYTES_MAX, (summary.get("bytes") or 10 ** 9) <= BYTES_MAX))
    if "peak_kib" in profile:
        peak_kib = peak / 1024.0
        print("  peak_memory       current %-8.0f KiB ceil %-6d ok=%s"
              % (peak_kib, profile["peak_kib"], peak_kib <= profile["peak_kib"]))
    print("  snapshot_bytes#2  current %-8s ceil %-6d ok=%s"
          % (second_bytes, profile.get("bytes_second", BYTES_SECOND_MAX),
             isinstance(second_bytes, int) and second_bytes <= profile.get("bytes_second", BYTES_SECOND_MAX)))
    print("  ingest_ops        current %-8s ceil %-6d ok=%s"
          % (summary.get("ingest_ops"), profile["ingest_ops"],
             (summary.get("ingest_ops") or 10 ** 9) <= profile["ingest_ops"]))
    print("  index_ops         current %-8s ceil %-6d ok=%s"
          % (summary.get("index_ops"), profile["index_ops"],
             (summary.get("index_ops") or 10 ** 9) <= profile["index_ops"]))
    print("  cache_gaps        current %-8s ceil 0      ok=%s" % (gaps, gaps == 0 and bool(cached)))
    print("  cached_entries    current %-8d ceil %-6d ok=%s"
          % (len(cached), CACHE_CAPACITY, 0 < len(cached) <= CACHE_CAPACITY))
    print("  index_entries     current %-8d need %-6d ok=%s"
          % (pipe.index.entries(), TOTAL_KEYS, pipe.index.entries() == TOTAL_KEYS))
    print("  refused_rows      current %-8s need %-6d ok=%s" % (refused, len(bad), refused == len(bad)))
    print("  refused_requests  current %-8s need %-6d ok=%s (answers %s then %s)"
          % (refused_requests, len(bad_queries),
             refused_requests == len(bad_queries) and answers_after == len(query_rows),
             answers_before, answers_after))
    print("  entries_growth    current %-8d need 0      ok=%s" % (growth, growth == 0))
    print("  second_pass_ops   current %-8s below %-6s ok=%s"
          % (second_pass, first_pass, second_pass < first_pass))
    print("  order_stable      current %-8s need yes    ok=%s" % (stable, stable))
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=sorted(PROFILES), default=None)
    args = parser.parse_args()
    for scale in ([args.scale] if args.scale else DEFAULT_SCALES):
        run(scale)
        print()


if __name__ == "__main__":
    main()