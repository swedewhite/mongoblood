# MongoBlood

> **Note & Disclaimer:** I am not a database expert—this is a personal project to explore [Blood](https://github.com/anomalyco/blood), query engines, and database architectures. It is not supported or maintained by MongoDB, Inc.
>
> MongoBlood is a research & engineering engine built on **Blood `0.0.28`** (pre-alpha). Blood's `std.crypto` and `tls` packages are currently unaudited: for any non-loopback deployment, bind `mongoblood serve` / `mongoblood proxy` to `127.0.0.1` with `MONGOBLOOD_AUTH_TOKEN` set and terminate TLS/mTLS (and cloud S3/GCS HTTPS) via a local **Envoy**, **Nginx**, or **stunnel** sidecar. See [docs/SECURITY.md](docs/SECURITY.md) for details.

**An ultra-fast HTAP query engine for MongoDB written in pure [Blood](https://github.com/anomalyco/blood) (`v0.0.28`).**

MongoBlood accelerates real-time analytics (`$match`, `$group`, `$sort`, `$lookup`, `$percentile`, `$approxCountDistinct`, etc.) over MongoDB BSON documents by **50×–140×** without stalling operational OLTP workloads. It ships with **two complete HTAP deployment architectures** in one zero-C-FFI package with only four first-party Blood dependencies (`parquet`, `sketch`, `bitmap`, `regex`):

1. **Sidecar HTAP Mode (`serve` / `proxy`)** — Drops in front of an existing `mongod` via a Smart `OP_MSG` Proxy Router + live `$changeStream` CDC tailing (with crash-safe durable resume tokens) + zero-stall MVCC background compaction into Firebolt-F3/Vortex `.f3v` segments, Apache Parquet, and Apache Iceberg v2.
2. **Disaggregated Object-Storage-Native Mode (`MongoBlood-Zero`)** — Stores **100% of data in S3/GCS** with **zero data duplication**: group-committed L0 BSON-WAL (`put_if_absent` CAS fencing), stateless compaction into Range-GET-native `.f3b` hybrid objects (column-major Vortex SIMD stripes + 4 KiB Zstd BSON row blocks + flat-slab `_id` SST/Bloom index), Iceberg v3 portable Roaring Deletion Vectors, and composable immutable block caching (`ObjectStore.Cached`).

---

## Performance Highlights (500,000 Documents, Apple Silicon 10-Core, `-O3`)

| Workload (`N = 500,000` docs) | Baseline BSON Scan | Sidecar HTAP (`bench`) | Disaggregated `MongoBlood-Zero` (`zero`) |
|---|---:|---:|---:|
| **OLTP Write / Ingest** | — | `78.8 ms` (`6.3M docs/s`) | `171.8 ms` (**50 CAS L0 WAL PUTs**, `2.9M docs/s`) |
| **OLTP `_id` Point Lookup** | — | `0.48 µs/op` (`0` allocs) | **Warm:** `7 µs/op` (`0` store GETs) · **Cold:** `44 µs/op` |
| **OLTP 2-Index Roaring AND** | — | `0.055 ms` (`62,500` hits) | — |
| **OLAP 1% Sparse-Pruned Tail** | `42.1 ms` | `0.165 ms` (**255×**, `120/123` pruned) | **Warm:** `0.384 ms` (**110×**) · **Cold:** `7.1 ms` (**5.9×**, `0.1%` of `.f3b` fetched) |
| **OLAP Full-Table Compute-on-Encoded Scan** | `42.1 ms` (`11.8M/s`) | **`0.364 ms` (`1.37B rows/s`, 115.5×)** | Projected column-major stripes |
| **OLAP Dict Direct-Array `GROUP BY`** | `42.1 ms` | **`0.641 ms` (`780M rows/s`, 65.7×)** | **Warm:** `0.885 ms` (`564M rows/s`, **47.6×**) · **Cold:** `9.98 ms` (**4.2×**, `6` Range GETs, `6.9%` of `.f3b`) |
| **Incremental Delete/Update** | — | In-memory tombstone bitmap | `18.2 ms` -> tiny `.roar` Deletion Vector (**0 rewrite of `seg-1.f3b`**) |

### Micro-Kernel Benchmarks (`blood bench`, 64k–100k rows, `-O3`)

| Kernel | Median Latency | Throughput |
|---|---:|---:|
| `bench_dict_u8_simd_filter_64k` (`u8x32` SIMD) | `1.54 µs` | **`42.5B rows/s`** |
| `bench_alp_f64_filter_sum_64k` (ALP integer-domain SIMD) | `7.31 µs` | **`8.96B rows/s`** |
| `bench_bitpacked_filter_sum_64k` (FOR+BitPack SIMD) | `12.95 µs` | **`5.06B rows/s`** |
| `bench_htap_sparse_pruned_agg_100k` | `1.10 µs` | O(log G) sparse pruned |
| `bench_bson_zero_copy_scan` (no DOM decode) | `47.3 ns/doc` | `21.1M docs/s` (1T) |

---

## Quick Start

Requires [Blood `v0.0.28`](https://github.com/anomalyco/blood) (`blood` on `PATH` or `~/.blood/bin/blood`).

```sh
# Typecheck and run all 35 unit, security, and end-to-end integration tests
blood check
blood test

# Run hardware-counter micro-benchmarks (-O3)
blood bench

# Build the optimized native binary
blood build --opt 3 -o ./mongoblood_bin

# Run the 500k Sidecar HTAP benchmark (OLTP + F3V + Parquet + Iceberg v2)
./mongoblood_bin bench 500000

# Run the 500k Disaggregated Object-Storage-Native (MongoBlood-Zero) Cold vs Warm benchmark
./mongoblood_bin zero 500000
```

### Running the Wire Protocol Server & Smart HTAP Proxy

```sh
# 1. Standalone hardened MongoDB OP_MSG TCP server on 127.0.0.1:27017
MONGOBLOOD_AUTH_TOKEN="replace-with-strong-secret" ./mongoblood_bin serve 27017

# 2. Full Sidecar HTAP Stack: Smart OP_MSG Proxy + MVCC Background Compactor + $changeStream CDC
#    Routes OLTP writes & point reads to mongod (127.0.0.1:27017) and OLAP pipelines to MongoBlood
MONGOBLOOD_AUTH_TOKEN="replace-with-strong-secret" \
  ./mongoblood_bin proxy 27018 127.0.0.1 27017 prod orders .mongoblood_resume.json
```

---

## Repository Layout

```text
.
├── main.blood                  # CLI entrypoint (`bench`, `zero`, `serve`, `proxy`, `help`)
├── package.blood               # Blood package manifest (deps: parquet, sketch, bitmap, regex)
├── bson/                       # Zero-copy BSON codec, JSON<->BSON, canonical order-preserving keys
├── opstore/                    # Hot OLTP BSON slab, O(1) `_id` SecureMap, Roaring & Range indexes
├── columnar/                   # SIMD kernels, Vortex encodings (RLE/FOR/ALP/Dict/FSST), `.f3v` codec
├── lakehouse/                  # Apache Parquet bridge, Apache Iceberg v2, ObjectStore (FS/Mem/S3/GCS/Cached)
├── mql/                        # MQL parser, RegexCache, vectorized HTAP planner, concurrent MVCC + compactor
├── cdc/                        # Reusable `OpMsgClient` + `$changeStream` tailing client & atomic resume tokens
├── wire/                       # Hardened concurrent `OP_MSG`/`OP_QUERY` TCP server & Smart HTAP Proxy Router
├── zero/                       # MongoBlood-Zero: `.f3b` hybrid format, Roaring DVs, L0 CAS WAL, ZeroWriter/Reader
├── bench/                      # `blood bench` micro-benchmark suite
├── tests/                      # Adversarial security suite & full HTAP platform integration tests
└── docs/
    ├── ARCHITECTURE.md         # Sidecar HTAP vs Disaggregated MongoBlood-Zero deep dive
    ├── STORAGE_FORMATS.md      # Binary wire specs for `.f3v`, `.f3b`, `.bsonlog`, `.roar`, Parquet & Iceberg
    └── SECURITY.md             # Threat model, implemented code hardenings & production TLS checklist
```

---

## Documentation

- **[Architecture Guide](docs/ARCHITECTURE.md)** — Deep dive into both the Sidecar HTAP stack (`$changeStream` + MVCC + Smart Proxy) and the Disaggregated Object-Storage-Native `MongoBlood-Zero` design.
- **[Storage Formats Specification](docs/STORAGE_FORMATS.md)** — Exact binary layouts for `.f3v`, `.f3b`, L0 `.bsonlog` WAL, Iceberg v3 `.roar` Deletion Vectors, and Parquet/Iceberg v2 integration.
- **[Security & Deployment Guide](docs/SECURITY.md)** — HashDoS mitigations, CRC-32C integrity, bounds checks, constant-time auth, path/URI confinement, and production TLS sidecar deployment.
