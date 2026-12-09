"""Public acceptance checks for sec21-query-cache-service.

Every check builds a deterministic corpus from a seed and compares the
delivered answers with the exact answers and with the published budgets.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from corpus import expected, malformed_rows, make_corpus, quality  # noqa: E402

import qcache  # noqa: E402

ACC_MIN = 0.90
BYTES_MAX = 7200
QUERY_OPS_MAX = 620
CACHE_CAPACITY = 64


def test_end_to_end_shape():
    train, requests = make_corpus(5101, 200, 80)
    out = qcache.run(train, requests, expected(train, requests))
    assert len(out["answers"]) == len(requests), "one answer per request"
    for hit in out["answers"]:
        assert {"qid", "count", "top"} <= set(hit), "an answer is missing a field"
        assert isinstance(hit["count"], int)
        assert isinstance(hit["top"], list) and len(hit["top"]) <= 5
    summary = out["report"]
    for field in qcache.report.FIELDS:
        assert field in summary, "summary is missing %s" % field
    assert summary["queries_answered"] == len(requests)
    assert summary["bytes"] == len(out["snapshot"])
    assert 0.0 <= summary["accuracy"] <= 1.0
    assert out["bytes"] == len(out["snapshot"])


def test_accuracy_and_cost():
    train, requests = make_corpus(5102, 400, 200)
    out = qcache.run(train, requests, expected(train, requests))
    _correct, accuracy = quality(out["answers"], expected(train, requests))
    assert accuracy >= ACC_MIN, "accuracy %.4f below %.2f" % (accuracy, ACC_MIN)
    assert out["report"]["query_ops"] <= QUERY_OPS_MAX, "query work %s above %d" % (
        out["report"]["query_ops"], QUERY_OPS_MAX)


def test_cache_bounded_and_consistent():
    pipe = qcache.Pipeline()
    train, requests = make_corpus(5103, 400, 200, focus=6)
    pipe.ingest(train)
    pipe.query(requests)
    cached = pipe.cache.entries()
    assert cached, "the query pass cached nothing"
    assert len(cached) <= CACHE_CAPACITY, "cache holds %d entries above %d" % (len(cached), CACHE_CAPACITY)
    for kind, value, n, top in cached:
        stat = pipe.index.examine(kind, value)
        assert (n, list(top)) == (stat["n"], list(stat["top"])), (
            "cached counters for %s=%s disagree with the index" % (kind, value))


def test_malformed_rows_leave_no_state():
    pipe = qcache.Pipeline()
    bad = malformed_rows(60)
    result = pipe.ingest(bad)
    assert result["rejected"] == len(bad), "every malformed row must be refused"
    assert result["accepted"] == 0
    assert pipe.index.entries() == 0, "refused rows must not enter the model"
    assert pipe.metrics().get("rejected", 0) == len(bad)
    good, _ = make_corpus(5104, 80, 0)
    assert pipe.ingest(good)["accepted"] == len(good)
    assert pipe.index.entries() > 0


def test_order_stability_and_bytes():
    train, requests = make_corpus(5105, 300, 100)
    truth = expected(train, requests)
    first = qcache.run(train, requests, truth)
    second = qcache.run(list(reversed(train)), requests, truth)
    assert first["snapshot"] == second["snapshot"], "the stored model depends on row order"
    assert ({hit["qid"]: (hit["count"], tuple(hit["top"])) for hit in first["answers"]}
            == {hit["qid"]: (hit["count"], tuple(hit["top"])) for hit in second["answers"]})
    assert first["report"]["bytes"] <= BYTES_MAX, "model snapshot %d bytes above %d" % (
        first["report"]["bytes"], BYTES_MAX)