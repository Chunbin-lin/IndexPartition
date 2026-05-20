#!/usr/bin/env python3
"""
Load documents tuned to amplify Atlas Search facet latency vs index partitions.

Compared to partition_index_load.py:
  - Many unique `category` values (high cardinality → heavy string facet / merge work).
  - Optional second categorical `region` for multi-facet queries.
  - High keyword coverage so the facet operator matches most of the corpus.

Keep the same `body` / `sku` / `score` shape as the original loader so other benchmark
query shapes stay comparable.

Requires: pip install pymongo

Usage:

  python3 partition_index_load_facets_stress.py \\
    --uri 'mongodb+srv://USER:PASS@cluster.../' \\
    --db partition_benchmark \\
    --collection docs_facets_stress \\
    --count 1000000 \\
    --unique-categories 100000 \\
    --regions 512

Atlas Search index (same mapping for partition_p1 / partition_p2 / partition_p4; only
numPartitions and name change). Database partition_benchmark, collection docs_facets_stress:

  {
    "name": "partition_p1",
    "mappings": {
      "dynamic": false,
      "fields": {
        "body": { "type": "string", "analyzer": "lucene.english" },
        "sku": { "type": "string", "analyzer": "lucene.keyword" },
        "score": { "type": "number" },
        "category": { "type": "token" },
        "region": { "type": "token" }
      }
    },
    "numPartitions": 1
  }

Benchmark facets row (heavy):

  python3 partition_index_benchmark.py --collection docs_facets_stress \\
    --facets-primary-buckets 500 --facets-secondary-path region \\
    --facets-secondary-buckets 128
"""

from __future__ import annotations

import argparse
import random
import string
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from pymongo import MongoClient

KEYWORD = "benchpartition"


def _random_sentence(rng: random.Random, min_words: int, max_words: int) -> str:
    words = []
    n = rng.randint(min_words, max_words)
    for _ in range(n):
        words.append(
            "".join(rng.choice(string.ascii_lowercase) for _ in range(rng.randint(2, 8)))
        )
    return " ".join(words)


def build_doc(
    i: int,
    rng: random.Random,
    include_keyword: bool,
    unique_categories: int,
    num_regions: int,
) -> dict:
    body = _random_sentence(rng, 12, 40)
    if include_keyword:
        body = f"{KEYWORD} " + body
    sku = f"SKU-{i % 100000:05d}-{(i * 17) % 100000:05d}"
    score = float(i % 1_000_000)
    # Spread categories with a large prime step to avoid sequential locality bias.
    cat_id = (i * 1103515245 + 12345) % unique_categories
    category = f"cat_{cat_id:06d}"
    region = f"reg_{i % num_regions:04d}"
    return {"body": body, "sku": sku, "score": score, "category": category, "region": region}


def insert_batch(
    coll,
    start: int,
    end: int,
    seed: int,
    keyword_fraction: float,
    unique_categories: int,
    num_regions: int,
) -> int:
    rng = random.Random(seed)
    batch: list[dict] = []
    batch_size = 1000
    inserted = 0
    for i in range(start, end):
        include = rng.random() < keyword_fraction
        batch.append(build_doc(i, rng, include, unique_categories, num_regions))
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
    parser.add_argument(
        "--collection",
        default="docs_facets_stress",
        help="New collection name (keeps existing collections untouched)",
    )
    parser.add_argument("--count", type=int, default=1_000_000, help="Total documents")
    parser.add_argument("--threads", type=int, default=8, help="Parallel insert threads")
    parser.add_argument(
        "--unique-categories",
        type=int,
        default=100_000,
        help="Distinct category strings (high → heavier facets)",
    )
    parser.add_argument(
        "--regions",
        type=int,
        default=512,
        help="Distinct region strings for secondary facet field",
    )
    parser.add_argument(
        "--keyword-fraction",
        type=float,
        default=0.98,
        help="Fraction of docs containing KEYWORD (high → facet operator touches most docs)",
    )
    parser.add_argument("--drop", action="store_true", help="Drop collection before load")
    args = parser.parse_args()

    client = MongoClient(args.uri, serverSelectionTimeoutMS=60_000)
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
                ex.submit(
                    insert_batch,
                    coll,
                    start,
                    end,
                    2000 + t,
                    args.keyword_fraction,
                    args.unique_categories,
                    args.regions,
                )
            )
        inserted = sum(f.result() for f in as_completed(futures))
    elapsed = time.perf_counter() - t0
    n = coll.estimated_document_count()
    print(f"Inserted ~{inserted} docs in {elapsed:.1f}s; estimated count={n}")
    print(f"Text query term: {KEYWORD!r}")
    print(
        f"Categories: {args.unique_categories} unique; regions: {args.regions} unique; "
        f"keyword_fraction={args.keyword_fraction}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


