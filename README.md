# Index partition benchmarks

Latency comparison for Atlas Search indexes that differ only by **`numPartitions`** (1, 2, 4).

## `partition_index_benchmark.py`

Defaults: **`--stat median`**, **`--iterations 5`**, **`--warmup 3`**, **`--search-concurrent false`**.

### Low-cardinality facets

**Data:** loaded with **`partition_index_load.py`** → collection **`docs`** (default), **`category`** has **32** values (`cat0` … `cat31`).

**Facet benchmark settings:** use defaults — **`--facets-primary-buckets 32`**, no secondary facet.

### concurrent:false
```bash
python3 partition_index_benchmark.py \
  --uri 'mongodb+srv://USER:PASSWORD@cluster-host/?appName=IndexPartition' \
  --db partition_benchmark_1b \
  --collection docs \
  --index-p1 partition_p1 \
  --index-p2 partition_p2 \
  --index-p4 partition_p4
```
### concurrent:true
```bash
python3 partition_index_benchmark.py \
  --uri 'mongodb+srv://USER:PASSWORD@cluster-host/?appName=IndexPartition' \
  --db partition_benchmark_1b \
  --collection docs \
  --index-p1 partition_p1 \
  --index-p2 partition_p2 \
  --index-p4 partition_p4 \
  --search-concurrent true
```
---

### High-cardinality facets

**Data:** loaded with **`partition_index_load_facets_stress.py`** → collection **`docs_facets_stress`** (default), **~100k** distinct **`category`** values (configurable at load time), plus **`region`**.

**Facet benchmark settings:** raise primary buckets and enable the second facet on **`region`** (values from the stress loader docstring).

### concurrent:false
```bash
python3 ChunbinDocs/Benchmarks/partition_index_benchmark.py \
  --uri 'mongodb+srv://USER:PASSWORD@cluster-host/?appName=IndexPartition' \
  --db partition_benchmark_1b \
  --collection docs_facets_stress \
  --index-p1 partition_p1 \
  --index-p2 partition_p2 \
  --index-p4 partition_p4 \
  --facets-primary-buckets 500 \
  --facets-secondary-path region \
  --facets-secondary-buckets 128
```

### concurrent:true
```bash
python3 ChunbinDocs/Benchmarks/partition_index_benchmark.py \
  --uri 'mongodb+srv://USER:PASSWORD@cluster-host/?appName=IndexPartition' \
  --db partition_benchmark_1b \
  --collection docs_facets_stress \
  --index-p1 partition_p1 \
  --index-p2 partition_p2 \
  --index-p4 partition_p4 \
  --facets-primary-buckets 500 \
  --facets-secondary-path region \
  --facets-secondary-buckets 128 \
  --search-concurrent true
```

---

## Quick reference: facet flags vs dataset

| | Low cardinality | High cardinality |
|--|-----------------|------------------|
| **Loader** | `partition_index_load.py` | `partition_index_load_facets_stress.py` |
| **Collection** | `docs` | `docs_facets_stress` |
| **`category`** | 32 values | ~100k (typical load) |
| **`region`** | — | yes |
| **`--facets-primary-buckets`** | **32** (default) | **500** (typical) |
| **`--facets-secondary-path`** | omit | **`region`** |
| **`--facets-secondary-buckets`** | omit | **128** (typical) |

All other query shapes (**text**, **wildcard**, **range**, **sort**, **limit 10k**, **count total**) use the same pipelines in both runs; only the **facets** row and index mapping differ by design.
