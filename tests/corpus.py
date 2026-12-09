"""Deterministic request corpus used by the public checks and by the bench.

Everything is generated from one seed, so a check that names the same seed and
sizes sees exactly the same rows and requests.
"""

import random

REGIONS = ("US", "DE", "BR", "NG", "RU", "IN")
STATUSES = (200, 200, 204, 301, 403, 404, 500)
HOSTS = ["h%02d" % position for position in range(24)]
PATHS = ["/api/v2/item%02d" % position for position in range(36)]
BANDS = ("s2", "s3", "s4", "s5")
FAMILIES = ("host", "path", "region", "band")


def band_of(status):
    return "s" + str(int(status) // 100)


def canonical(row):
    """Canonical form of one row, independent of the package under test."""
    return {
        "rid": row["rid"].strip(),
        "ts": int(row["ts"]),
        "host": row["host"].strip().lower(),
        "path": row["path"].strip().lower(),
        "region": row["region"].strip().upper(),
        "status": int(row["status"]),
    }


def key_of(field, record):
    if field == "band":
        return band_of(record["status"])
    return record[field]


def canonical_query(query):
    field = query["field"].strip().lower()
    value = query["value"].strip()
    if field == "host":
        value = value.lower()
    elif field == "path":
        value = value.lower()
    elif field == "region":
        value = value.upper()
    else:
        value = value.lower()
    return {"qid": query["qid"].strip(), "field": field, "value": value, "k": int(query["k"])}


def expected(rows, queries):
    """Exact answer for every request: ``qid -> (count, top)``."""
    records = [canonical(row) for row in rows]
    out = {}
    for raw in queries:
        query = canonical_query(raw)
        matches = sorted(record["rid"] for record in records if key_of(query["field"], record) == query["value"])
        out[query["qid"]] = (len(matches), tuple(matches[:query["k"]]))
    return out


def quality(answers, truth):
    """Return ``(correct, accuracy)`` over the answers that carry a truth."""
    correct = 0
    seen = 0
    for hit in answers:
        wanted = truth.get(hit["qid"])
        if wanted is None:
            continue
        seen += 1
        if int(hit["count"]) == int(wanted[0]) and list(hit["top"]) == list(wanted[1]):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def _row(rnd, position, dirty):
    row = {
        "rid": "r%05d" % position,
        "ts": 1_700_000_000 + position * 7,
        "host": HOSTS[rnd.randrange(len(HOSTS))],
        "path": PATHS[rnd.randrange(len(PATHS))],
        "region": REGIONS[rnd.randrange(len(REGIONS))],
        "status": STATUSES[rnd.randrange(len(STATUSES))],
    }
    if rnd.random() < dirty:
        shape = rnd.randrange(3)
        if shape == 0:
            row["host"] = row["host"].upper()
        elif shape == 1:
            row["path"] = "  " + row["path"].upper() + "  "
        else:
            row["region"] = row["region"].lower()
    return row


def _query(rnd, position, pools, dirty):
    field = FAMILIES[position % len(FAMILIES)]
    value = pools[field][rnd.randrange(len(pools[field]))]
    if rnd.random() < dirty:
        if field == "region":
            value = value.lower()
        elif field == "band":
            value = value.upper()
        elif field == "path":
            value = " " + value.upper() + " "
        else:
            value = value.upper()
    return {"qid": "q%04d" % position, "field": field, "value": value, "k": 1 + (position % 5)}


def make_corpus(seed, rows, queries, dirty=0.35, query_dirty=0.25, focus=None):
    """Return ``(rows, requests)`` for one seed.

    ``focus`` narrows the request values to a small pool, which models a hot
    set of repeated requests.
    """
    rnd = random.Random(seed)
    if focus is None:
        pools = {"host": HOSTS, "path": PATHS, "region": REGIONS, "band": BANDS}
    else:
        pools = {
            "host": HOSTS[:max(1, focus)],
            "path": PATHS[:max(1, focus)],
            "region": REGIONS[:max(1, focus)],
            "band": BANDS,
        }
    train = [_row(rnd, position, dirty) for position in range(rows)]
    requests = [_query(rnd, position, pools, query_dirty) for position in range(queries)]
    return train, requests


def malformed_rows(count, seed=9001):
    """Rows a strict reader must refuse."""
    rnd = random.Random(seed)
    out = []
    for position in range(count):
        kind = position % 8
        row = {
            "rid": "m%05d" % position,
            "ts": 1_700_000_000 + position,
            "host": HOSTS[position % len(HOSTS)],
            "path": PATHS[position % len(PATHS)],
            "region": "NG",
            "status": 500,
        }
        if kind == 0:
            del row["host"]
        elif kind == 1:
            row["region"] = "ZZ"
        elif kind == 2:
            row["status"] = 9999
        elif kind == 3:
            row["ts"] = 0
        elif kind == 4:
            row["status"] = "500"
        elif kind == 5:
            row["host"] = "bad host!"
        elif kind == 6:
            row["path"] = "api/no-slash"
        else:
            row["rid"] = "r " + str(position)
        out.append(row)
    rnd.random()
    return out


def malformed_queries(count, seed=9101):
    """Requests a strict reader must refuse."""
    rnd = random.Random(seed)
    out = []
    for position in range(count):
        kind = position % 8
        query = {
            "qid": "z%04d" % position,
            "field": "host",
            "value": HOSTS[position % len(HOSTS)],
            "k": 3,
        }
        if kind == 0:
            del query["field"]
        elif kind == 1:
            query["field"] = "status"
        elif kind == 2:
            query["k"] = 0
        elif kind == 3:
            query["k"] = 9
        elif kind == 4:
            query["k"] = "3"
        elif kind == 5:
            query["value"] = 123
        elif kind == 6:
            del query["qid"]
        else:
            query["field"] = "band"
            query["value"] = "s9"
        out.append(query)
    rnd.random()
    return out