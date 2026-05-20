#!/usr/bin/env python3
"""
Measure $search / $searchMeta latency for fixed query shapes across Search indexes
that differ only by numPartitions (1, 2, 4).

Create three indexes on the same collection (see index JSON in comments below),
wait until all are READY, then run:

  python3 partition_index_benchmark.py \\
    --uri 'mongodb+srv://USER:PASS@cluster.../' \\
    --db partition_benchmark --collection docs \\
    --index-p1 partition_p1 --index-p2 partition_p2 --index-p4 partition_p4

Requires: pip install pymongo
"""

from __future__ import annotations

import argparse
import random
import statistics
import time
from typing import Any

from pymongo import MongoClient

# Must match partition_index_load.py
KEYWORD = "benchpartition"


def _aggregate_ms(samples: list[float], stat: str) -> float:
    if stat == "mean":
        return float(statistics.mean(samples))
    if stat == "median":
        return float(statistics.median(samples))
    raise ValueError(f"unknown stat: {stat!r}")


def _pct_vs_baseline(baseline_ms: float, other_ms: float) -> str:
    """Percent change from baseline (1 partition) to other: (other - baseline) / baseline * 100."""
    if baseline_ms == 0:
        return "n/a"
    pct = (other_ms - baseline_ms) / baseline_ms * 100.0
    return f"{pct:+.1f}%"


def time_aggregate(coll, pipeline: list[dict[str, Any]]) -> float:
    t0 = time.perf_counter()
    _ = list(coll.aggregate(pipeline, allowDiskUse=True))
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return elapsed_ms


def _facet_fields(
    facets_primary_buckets: int,
    facets_secondary_path: str | None,
    facets_secondary_buckets: int,
) -> dict[str, Any]:
    facet_fields: dict[str, Any] = {
        "byCategory": {
            "type": "string",
            "path": "category",
            "numBuckets": facets_primary_buckets,
        }
    }
    if facets_secondary_path:
        facet_fields["byRegion"] = {
            "type": "string",
            "path": facets_secondary_path,
            "numBuckets": facets_secondary_buckets,
        }
    return facet_fields


def _search_stage_fields(
    index: str,
    search_concurrent: str,
    **fields: Any,
) -> dict[str, Any]:
    """Top-level $search / $searchMeta document (index + optional concurrent + operators)."""
    out: dict[str, Any] = {"index": index, **fields}
    if search_concurrent == "true":
        out["concurrent"] = True
    elif search_concurrent == "false":
        out["concurrent"] = False
    return out


def query_pipelines_for_index(
    index: str,
    *,
    facets_primary_buckets: int,
    facets_secondary_path: str | None,
    facets_secondary_buckets: int,
    search_concurrent: str = "omit",
) -> dict[str, list[dict[str, Any]]]:
    """All benchmark pipelines for a single Search index name."""
    range_clause = {"range": {"path": "score", "gte": 5000, "lte": 950_000}}
    facet_fields = _facet_fields(
        facets_primary_buckets,
        facets_secondary_path,
        facets_secondary_buckets,
    )
    sc = search_concurrent

    return {
        "text": [
            {"$search": _search_stage_fields(index, sc, text={"path": "body", "query": KEYWORD})},
            {"$limit": 101},
        ],
        "text + sort": [
            {
                "$search": _search_stage_fields(
                    index,
                    sc,
                    compound={
                        "must": [{"text": {"path": "body", "query": KEYWORD}}],
                    },
                    sort={"score": -1},
                )
            },
            {"$limit": 101},
        ],
        "wildcard": [
            {
                "$search": _search_stage_fields(
                    index,
                    sc,
                    wildcard={"path": "sku", "query": "SKU-012*", "allowAnalyzedField": False},
                )
            },
            {"$limit": 101},
        ],
        "wildcard + sort": [
            {
                "$search": _search_stage_fields(
                    index,
                    sc,
                    compound={
                        "must": [
                            {
                                "wildcard": {
                                    "path": "sku",
                                    "query": "SKU-012*",
                                    "allowAnalyzedField": False,
                                }
                            }
                        ],
                    },
                    sort={"score": -1},
                )
            },
            {"$limit": 101},
        ],
        "range": [
            {"$search": _search_stage_fields(index, sc, compound={"must": [range_clause]})},
            {"$limit": 101},
        ],
        "range + sort": [
            {
                "$search": _search_stage_fields(
                    index,
                    sc,
                    compound={"must": [range_clause]},
                    sort={"score": -1},
                )
            },
            {"$limit": 101},
        ],
        "range + limit 10k": [
            {"$search": _search_stage_fields(index, sc, compound={"must": [range_clause]})},
            {"$limit": 10_000},
        ],
        "range + sort + limit 10k": [
            {
                "$search": _search_stage_fields(
                    index,
                    sc,
                    compound={"must": [range_clause]},
                    sort={"score": -1},
                )
            },
            {"$limit": 10_000},
        ],
        "count total": [
            {
                "$searchMeta": _search_stage_fields(
                    index,
                    sc,
                    compound={"must": [{"exists": {"path": "score"}}]},
                    count={"type": "total"},
                )
            }
        ],
        "facets": [
            {
                "$searchMeta": _search_stage_fields(
                    index,
                    sc,
                    facet={
                        "operator": {"text": {"path": "body", "query": KEYWORD}},
                        "facets": facet_fields,
                    },
                )
            }
        ],
    }


def bench(
    coll,
    index: str,
    warmup: int,
    iterations: int,
    *,
    facets_primary_buckets: int,
    facets_secondary_path: str | None,
    facets_secondary_buckets: int,
    search_concurrent: str,
    stat: str,
) -> dict[str, float]:
    """Returns mean or median ms per query shape (one index at a time — can bias cache vs other indexes)."""
    shapes = query_pipelines_for_index(
        index,
        facets_primary_buckets=facets_primary_buckets,
        facets_secondary_path=facets_secondary_path,
        facets_secondary_buckets=facets_secondary_buckets,
        search_concurrent=search_concurrent,
    )
    out: dict[str, float] = {}
    shape_items = list(shapes.items())
    n_shapes = len(shape_items)
    print(
        f"  Plan: {n_shapes} query shapes (warmup={warmup}, timed runs={iterations}, stat={stat})",
        flush=True,
    )
    for i, (name, pipeline) in enumerate(shape_items, start=1):
        print(
            f"  [{i}/{n_shapes}] {name!r}: warmup ({warmup} aggregate runs)...",
            flush=True,
        )
        for _ in range(warmup):
            time_aggregate(coll, pipeline)
        print(
            f"  [{i}/{n_shapes}] {name!r}: timing ({iterations} aggregate runs)...",
            flush=True,
        )
        samples: list[float] = []
        for _ in range(iterations):
            samples.append(time_aggregate(coll, pipeline))
        agg_ms = _aggregate_ms(samples, stat)
        out[name] = agg_ms
        print(
            f"  [{i}/{n_shapes}] {name!r}: {stat} = {agg_ms:.1f} ms",
            flush=True,
        )
    return out


def bench_interleaved(
    coll,
    configs: list[tuple[str, str]],
    warmup: int,
    iterations: int,
    *,
    facets_primary_buckets: int,
    facets_secondary_path: str | None,
    facets_secondary_buckets: int,
    search_concurrent: str,
    stat: str,
    rng: random.Random,
) -> dict[str, dict[str, float]]:
    """
    For each query shape, shuffle p1/p2/p4 every warmup round and every measured round so no
    partition count always runs first/last (fairer comparison for p1 < p2 < p4 trends).

    Returns: { label -> { shape -> aggregate_ms } }
    """
    labels = [c[0] for c in configs]
    pipelines_per_label = {
        label: query_pipelines_for_index(
            idx,
            facets_primary_buckets=facets_primary_buckets,
            facets_secondary_path=facets_secondary_path,
            facets_secondary_buckets=facets_secondary_buckets,
            search_concurrent=search_concurrent,
        )
        for (label, idx) in configs
    }
    shape_names = list(pipelines_per_label[configs[0][0]].keys())

    agg: dict[str, dict[str, float]] = {label: {} for label in labels}

    n_shapes = len(shape_names)
    print(
        f"  Plan: {n_shapes} query shapes, interleaved across {len(configs)} indexes "
        f"(warmup={warmup}, timed rounds={iterations}, stat={stat})",
        flush=True,
    )
    for si, shape in enumerate(shape_names, start=1):
        triple = [(label, pipelines_per_label[label][shape]) for (label, _) in configs]
        print(
            f"  [{si}/{n_shapes}] {shape!r}: interleaved warmup ({warmup} rounds × "
            f"{len(configs)} indexes)...",
            flush=True,
        )
        for _ in range(warmup):
            rng.shuffle(triple)
            for _, pipeline in triple:
                time_aggregate(coll, pipeline)
        print(
            f"  [{si}/{n_shapes}] {shape!r}: interleaved timing ({iterations} rounds × "
            f"{len(configs)} indexes)...",
            flush=True,
        )
        samples: dict[str, list[float]] = {label: [] for label in labels}
        for _ in range(iterations):
            rng.shuffle(triple)
            for label, pipeline in triple:
                samples[label].append(time_aggregate(coll, pipeline))
        parts: list[str] = []
        for label in labels:
            v = _aggregate_ms(samples[label], stat)
            agg[label][shape] = v
            parts.append(f"{label}={v:.1f}ms")
        print(
            f"  [{si}/{n_shapes}] {shape!r}: {stat} -> " + ", ".join(parts),
            flush=True,
        )

    return agg


def print_table(rows: list[tuple[str, dict[str, float]]]) -> None:
    """
    Print summary table:

      Query shape | 1 partition | 2 partitions | 4 partitions |
      Diff vs 1 (1→2) | Diff vs 2 (2→4) | Diff vs 1 (1→4)

    Latencies are ms (one decimal). Diff columns are percent change vs the named baseline.
    """
    if len(rows) != 3:
        raise ValueError(f"print_table expects 3 partition rows, got {len(rows)}")

    m1, m2, m4 = rows[0][1], rows[1][1], rows[2][1]
    shapes = list(m1.keys())
    headers = [
        "Query shape",
        rows[0][0],
        rows[1][0],
        rows[2][0],
        "Diff vs 1 (1→2)",
        "Diff vs 2 (2→4)",
        "Diff vs 1 (1→4)",
    ]
    body: list[list[str]] = []
    for s in shapes:
        v1, v2, v4 = m1[s], m2[s], m4[s]
        body.append(
            [
                s,
                f"{v1:.1f}",
                f"{v2:.1f}",
                f"{v4:.1f}",
                _pct_vs_baseline(v1, v2),
                _pct_vs_baseline(v2, v4),
                _pct_vs_baseline(v1, v4),
            ]
        )

    all_rows = [headers] + body
    widths = [
        max(len(all_rows[r][c]) for r in range(len(all_rows)))
        for c in range(len(headers))
    ]

    def fmt_row(cells: list[str]) -> str:
        return "  ".join(cell.ljust(widths[i]) for i, cell in enumerate(cells))

    print(fmt_row(headers))
    print(fmt_row(["-" * widths[i] for i in range(len(headers))]))
    for row in body:
        print(fmt_row(row))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--uri",
        required=True,
        help="MongoDB connection string (SRV URI), e.g. mongodb+srv://user:pass@host/",
    )
    parser.add_argument("--db", default="partition_benchmark")
    parser.add_argument("--collection", default="docs")
    parser.add_argument("--index-p1", default="partition_p1", help="Search index name (numPartitions=1)")
    parser.add_argument("--index-p2", default="partition_p2", help="Search index name (numPartitions=2)")
    parser.add_argument("--index-p4", default="partition_p4", help="Search index name (numPartitions=4)")
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument(
        "--iterations",
        type=int,
        default=5,
        help="Timed aggregate runs per query shape (default: 5)",
    )
    parser.add_argument(
        "--interleave",
        action="store_true",
        help="Randomize p1/p2/p4 order each round (fairer; reduces cache bias vs sequential mode)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="RNG seed for --interleave shuffle (reproducible runs)",
    )
    parser.add_argument(
        "--search-concurrent",
        choices=["omit", "true", "false"],
        default="omit",
        help="Top-level concurrent on $search / $searchMeta: omit (default), true, or false",
    )
    parser.add_argument(
        "--facets-primary-buckets",
        type=int,
        default=32,
        help="String facet numBuckets on category (raise with high-cardinality data)",
    )
    parser.add_argument(
        "--facets-secondary-path",
        default=None,
        metavar="FIELD",
        help='Optional second string facet path, e.g. "region" for docs_facets_stress',
    )
    parser.add_argument(
        "--facets-secondary-buckets",
        type=int,
        default=100,
        help="numBuckets for the optional second facet",
    )
    parser.add_argument(
        "--stat",
        choices=["median", "mean"],
        default="median",
        help="Aggregate timed runs as median (default) or arithmetic mean",
    )
    args = parser.parse_args()

    # Facet-heavy workloads can exceed default socket deadlines on QA clusters.
    client = MongoClient(
        args.uri,
        serverSelectionTimeoutMS=30_000,
        socketTimeoutMS=0,
        connectTimeoutMS=30_000,
    )
    client.admin.command("ping")
    coll = client[args.db][args.collection]
    print(
        f"Top-level concurrent on $search / $searchMeta: {args.search_concurrent}; "
        f"stat={args.stat}; iterations={args.iterations}; warmup={args.warmup}",
        flush=True,
    )

    configs = [
        ("1 partition", args.index_p1),
        ("2 partitions", args.index_p2),
        ("4 partitions", args.index_p4),
    ]
    results: list[tuple[str, dict[str, float]]] = []
    if args.interleave:
        print(
            "Benchmarking all partition indexes with interleaved order "
            f"(seed={args.seed})...",
            flush=True,
        )
        by_label = bench_interleaved(
            coll,
            configs,
            args.warmup,
            args.iterations,
            facets_primary_buckets=args.facets_primary_buckets,
            facets_secondary_path=args.facets_secondary_path,
            facets_secondary_buckets=args.facets_secondary_buckets,
            search_concurrent=args.search_concurrent,
            stat=args.stat,
            rng=random.Random(args.seed),
        )
        results = [(label, by_label[label]) for (label, _) in configs]
    else:
        for label, idx in configs:
            print(f"Benchmarking {label} (index={idx!r})...", flush=True)
            results.append(
                (
                    label,
                    bench(
                        coll,
                        idx,
                        args.warmup,
                        args.iterations,
                        facets_primary_buckets=args.facets_primary_buckets,
                        facets_secondary_path=args.facets_secondary_path,
                        facets_secondary_buckets=args.facets_secondary_buckets,
                        search_concurrent=args.search_concurrent,
                        stat=args.stat,
                    ),
                )
            )

    print()
    print("=== Summary: latency by query shape (ms) ===", flush=True)
    print()
    print_table(results)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())



