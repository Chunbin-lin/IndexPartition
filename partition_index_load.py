#!/usr/bin/env python3
"""
Load documents for Atlas Search index partition latency benchmarks.

Each document has:
  body      — English text for $search text / text+sort
  sku       — keyword-friendly string for wildcard queries
  score     — number for range / sort
  category  — low-cardinality string for facets (indexed as token)

Requires: pip install pymongo

Usage (pass the connection string on the command line, same style as --db / --collection):

  python3 partition_index_load.py \\
    --uri 'mongodb+srv://USER:PASS@cluster.../' \\
    --db partition_benchmark --collection docs --count 500000

  # Same schema, new collection for experiments with explicit concurrent:false in queries:
  python3 partition_index_load.py \\
    --uri 'mongodb+srv://USER:PASS@cluster.../' \\
    --preset concurrent_false --count 500000
"""

from __future__ import annotations

import argparse
import random
import string
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from pymongo import MongoClient

# Fixed vocabulary so text queries are repeatable and selective.
KEYWORD = "benchpartition"
CATEGORIES = [f"cat{i}" for i in range(32)]


def _random_sentence(rng: random.Random, min_words: int, max_words: int) -> str:
    words = []
    n = rng.randint(min_words, max_words)
    for _ in range(n):
        words.append(
            "".join(rng.choice(string.ascii_lowercase) for _ in range(rng.randint(2, 8)))
        )
    # Ensure the benchmark keyword appears in ~40% of docs (loader-side control via caller).
    return " ".join(words)


def build_doc(i: int, rng: random.Random, include_keyword: bool) -> dict:
    body = _random_sentence(rng, 12, 40)
    if include_keyword:
        body = f"{KEYWORD} " + body
    sku = f"SKU-{i % 100000:05d}-{(i * 17) % 100000:05d}"
    score = float(i % 1_000_000)
    category = CATEGORIES[i % len(CATEGORIES)]
    return {"body": body, "sku": sku, "score": score, "category": category}


def insert_batch(
    coll,
    start: int,
    end: int,
    seed: int,
    keyword_fraction: float,
) -> int:
    rng = random.Random(seed)
    batch: list[dict] = []
    batch_size = 1000
    inserted = 0
    for i in range(start, end):
        include = rng.random() < keyword_fraction
        batch.append(build_doc(i, rng, include))
        if len(batch) >= batch_size:
            coll.insert_many(batch, ordered=False)
            inserted += len(batch)
            batch.clear()
    if batch:
        coll.insert_many(batch, ordered=False)
        inserted += len(batch)
    return inserted


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--uri",
        required=True,
        help="MongoDB connection string (SRV URI), e.g. mongodb+srv://user:pass@host/",
    )
    parser.add_argument("--db", default="partition_benchmark", help="Database name")
    parser.add_argument("--collection", default="docs", help="Collection name")
    parser.add_argument(
        "--preset",
        choices=["none", "concurrent_false"],
        default="none",
        help='concurrent_false: load into collection docs_concurrent_false (unless --collection overrides)',
    )
    parser.add_argument("--count", type=int, default=500_000, help="Total documents")
    parser.add_argument("--threads", type=int, default=8, help="Parallel insert threads")
    parser.add_argument(
        "--keyword-fraction",
        type=float,
        default=0.4,
        help="Fraction of docs containing the text keyword (for stable text queries)",
    )
    parser.add_argument("--drop", action="store_true", help="Drop collection before load")
    args = parser.parse_args()
    if args.preset == "concurrent_false" and args.collection == "docs":
        args.collection = "docs_concurrent_false"

    client = MongoClient(args.uri, serverSelectionTimeoutMS=30_000)
    client.admin.command("ping")
    db = client[args.db]
    coll = db[args.collection]

    if args.drop:
        coll.drop()

    total = args.count
    chunk = (total + args.threads - 1) // args.threads
    futures = []
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.threads) as ex:
        for t in range(args.threads):
            start = t * chunk
            end = min(start + chunk, total)
            if start >= end:
                continue
            futures.append(
                ex.submit(insert_batch, coll, start, end, seed=1000 + t, keyword_fraction=args.keyword_fraction)
            )
        inserted = sum(f.result() for f in as_completed(futures))
    elapsed = time.perf_counter() - t0
    n = coll.estimated_document_count()
    print(f"Inserted ~{inserted} docs in {elapsed:.1f}s; estimated count={n}")
    print(f"Text query term for benchmarks: {KEYWORD!r}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


