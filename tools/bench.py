"""Print every goal of the fraud pipeline next to its budget.

Usage:
    python tools/bench.py
    python tools/bench.py --scale small
    python tools/bench.py --scale large
    python tools/bench.py --scale stress
"""

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "tests"))

from corpus import make_corpus, malformed_rows, quality, truth_of  # noqa: E402

import fraudpipe  # noqa: E402

# Every budget below sits about 5% away from the reference measurement of the
# scale it guards.
CACHE_CAPACITY = 67
REFUSED_ROWS = 60

PROFILES = {
    "small": {"rows": 600, "queries": 300, "f1": 0.74, "query_ops": 2060,
              "ingest_ops": 5670, "index_ops": 3150, "bytes": 1160},
    "large": {"rows": 1200, "queries": 600, "f1": 0.74, "query_ops": 3900,
              "ingest_ops": 11340, "index_ops": 6300, "bytes": 1176},
    "stress": {"rows": 12000, "queries": 6000, "f1": 0.70, "query_ops": 37200,
               "ingest_ops": 113400, "index_ops": 63000, "bytes": 1350},
}


def consistency_gaps(pipe):
    gaps = 0
    for kind, value, n, f in pipe.cache.entries():
        stat = pipe.index.examine(kind, value)
        if (n, f) != (stat["n"], stat["f"]):
            gaps += 1
    return gaps


def measure(scale):
    """Return measured values and the budgets for one scale."""
    profile = PROFILES[scale]
    train, test = make_corpus(5101, profile["rows"], profile["queries"])
    truth = truth_of(test)

    pipe = fraudpipe.Pipeline()
    pipe.ingest(train)
    feed = pipe.metrics().get("ingest_ops")
    hits = pipe.query(test)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)

    query_ops = summary.get("query_ops", pipe.metrics().get("query_ops"))
    ingest_ops = summary.get("ingest_ops", feed)
    index_ops = summary.get("index_ops", pipe.metrics().get("index_ops"))
    size = summary.get("bytes", len(snapshot))
    cached = len(pipe.cache.entries())
    gaps = consistency_gaps(pipe)

    bad = malformed_rows(REFUSED_ROWS)
    before = pipe.index.entries()
    refused = pipe.ingest(bad)["rejected"]
    growth = pipe.index.entries() - before

    shuffled_rows = list(reversed(train))
    straight = fraudpipe.Pipeline()
    straight.ingest(train)
    other = fraudpipe.Pipeline()
    other.ingest(shuffled_rows)
    stable = straight.snapshot() == other.snapshot()

    recall, precision, f1 = quality(hits, truth)
    return {
        "f1": f1,
        "query_ops": query_ops,
        "ingest_ops": ingest_ops,
        "index_ops": index_ops,
        "bytes": size,
        "gaps": gaps,
        "cached": cached,
        "refused": refused,
        "growth": growth,
        "stable": stable,
        "recall": recall,
        "precision": precision,
        "budgets": profile,
    }


def _num(value):
    return "n/a" if value is None else str(value)


def _ok(value, budget):
    return value is not None and value <= budget


def run(scale):
    got = measure(scale)
    budget = got["budgets"]
    print("scale=%s rows=%d queries=%d" % (scale, budget["rows"], budget["queries"]))
    print("  f1                current %.4f   floor %.2f    ok=%s"
          % (got["f1"], budget["f1"], got["f1"] >= budget["f1"]))
    print("  query_ops         current %-9s ceil %-6d  ok=%s"
          % (_num(got["query_ops"]), budget["query_ops"], _ok(got["query_ops"], budget["query_ops"])))
    print("  ingest_ops        current %-9s ceil %-6d  ok=%s"
          % (_num(got["ingest_ops"]), budget["ingest_ops"], _ok(got["ingest_ops"], budget["ingest_ops"])))
    print("  index_ops         current %-9s ceil %-6d  ok=%s"
          % (_num(got["index_ops"]), budget["index_ops"], _ok(got["index_ops"], budget["index_ops"])))
    print("  snapshot_bytes    current %-9s ceil %-6d  ok=%s"
          % (_num(got["bytes"]), budget["bytes"], _ok(got["bytes"], budget["bytes"])))
    print("  cache_gaps        current %-9d ceil 0       ok=%s"
          % (got["gaps"], got["gaps"] == 0 and got["cached"] > 0))
    print("  cached_entries    current %-9d ceil %-6d  ok=%s"
          % (got["cached"], CACHE_CAPACITY, 0 < got["cached"] <= CACHE_CAPACITY))
    print("  refused_rows      current %-9d need %-6d  ok=%s"
          % (got["refused"], REFUSED_ROWS, got["refused"] == REFUSED_ROWS))
    print("  entries_growth    current %-9d need 0       ok=%s"
          % (got["growth"], got["growth"] == 0))
    print("  order_stable      current %-9s need yes     ok=%s"
          % (got["stable"], bool(got["stable"])))
    print("  recall            current %.4f" % got["recall"])
    print("  precision         current %.4f" % got["precision"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", choices=sorted(PROFILES), default=None)
    args = parser.parse_args()
    for scale in ([args.scale] if args.scale else sorted(PROFILES)):
        run(scale)
        print()


if __name__ == "__main__":
    main()