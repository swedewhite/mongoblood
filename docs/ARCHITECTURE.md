# MongoBlood Architecture

MongoBlood supports **two distinct HTAP architectures** built over the same zero-copy BSON core, SIMD compute-on-encoded Vortex execution kernels, and pluggable `ObjectStore` service.

---

## Architecture 1: Sidecar HTAP Accelerator (`serve` / `proxy`)

Designed as a zero-stall drop-in analytical accelerator alongside an existing MongoDB (`mongod`) operational database.

```text
                    MongoDB Applications / Drivers (OP_MSG)
                                       │
                        ┌──────────────▼──────────────┐
                        │   Smart OP_MSG Proxy Router │  (wire/proxy.blood)
                        │   64-worker bounded pool    │
                        └──────┬───────────────┬──────┘
      Writes, point `_id`      │               │   Analytical `aggregate`,
      `find`, transactions,    │               │   `explain`, `count`,
      `primary` reads, &       │               │   `compact`, `mvccStats`
      unsupported stages       │               │
                               ▼               ▼
                      ┌────────────────┐  ┌─────────────────────────────┐
                      │   Upstream     │  │   MongoBlood MVCC Engine    │
                      │    mongod      │  │   (mql/mvcc.blood)          │
                      │  (WiredTiger)  │  │                             │
                      └───────┬────────┘  │ • Isolated OLAP permit pool │
                              │           │ • Lock-free Shared<Catalog> │
                              │           │ • 10-core SIMD F3V kernels  │
                $changeStream │           │ • Detached L0 delta fold    │
                + getMore     │           └──────────────▲──────────────┘
                (OP_MSG)      │                          │
                              ▼                          │ Atomic RC swap
                      ┌────────────────┐       ┌─────────┴──────────────┐
                      │ Change Stream  │──────▶│ Zero-Stall Background  │
                      │ CDC Client     │  OLTP │ Compaction Worker      │
                      │ (cdc/)         │ upsert│ (WaitFlag-driven)      │
                      └───────┬────────┘       └─────────┬──────────────┘
                              │                          │
                              ▼                          ▼
                   Atomic Resume Token          Apache Iceberg v2 Catalog
                   (.json via write_atomic)     (LocalFs / AWS S3 / GCS)
```

### Zero-Stall 3-Phase MVCC Compaction (`mql/mvcc.blood`)
1. **Brief Delta Capture (< 1 ms):** Under `oltp: Shared<Mutex<OpStore>>`, `OpStore.capture_delta(compacted_up_to)` copies only uncompacted live BSON rows into a `DetachedBatch` and immediately releases `oltp`.
2. **Lock-Free Columnar Build (0 locks held):** `build_segment_from_batch` sorts rows by `sort_key`, infers schema, builds Firebolt sparse index + Zone Maps + Bloom/HLL sketches + adaptive Vortex encodings (`.f3v`) completely off the hot lock.
3. **Linearizable Watermark & Atomic Snapshot Swap (< 100 ns):** Under `oltp`, `commit_compaction_watermark` records tombstones for any rows deleted or replaced concurrently during Phase 2, then atomically swaps the published `Shared<SegmentCatalog>` via `std.mem.replace`. In-flight OLAP readers holding their own `.share()` finish cleanly on their previous consistent snapshot.

### OLTP / OLAP Workload Isolation
- Client TCP sockets run in a bounded 64-worker MPMC `Channel<std.os.Fd>` pool (`wire/proxy.blood`, `wire/protocol.blood`).
- Analytical queries acquire a permit from `MvccDatabase.olap_permits` (`Shared<Channel<u8>>`, default 8 concurrent OLAP slots) so heavy analytical fan-outs cannot starve operational requests.
- Any `aggregate` using unsupported operators (`$graphLookup`, `$geoNear`, `$out`, `$merge`, `$changeStream`) or `$readPreference: { mode: "primary" }` automatically falls back to upstream `mongod`.

### Crash-Safe `$changeStream` CDC (`cdc/changestream.blood`)
- Speaks MongoDB `OP_MSG` `aggregate` (`$changeStream: { fullDocument, resumeAfter }`) + tailable `getMore`.
- Applies `insert`, `replace`, `update` (both `fullDocument` and `updateDescription.{updatedFields, removedFields}` deltas), `delete`, and `invalidate` idempotently via `MvccCollection.upsert_doc` / `delete_by_id`.
- Persists opaque BSON resume tokens atomically (`std.sys.Fs.write_atomic` or `ObjectStore.put`) after every batch; on TCP disconnect, reloads the durable checkpoint and reconnects with `resumeAfter`.

---

## Architecture 2: Disaggregated Object-Storage-Native (`MongoBlood-Zero`)

Designed for cloud-native deployments where **100% of durable state lives in object storage (S3/GCS)** with **1× zero-copy storage** shared across stateless OLTP and elastic OLAP compute pools.

```text
               Stateless OLTP Writers             Elastic Stateless OLAP Readers
               (zero/engine.blood)                (zero/engine.blood)
                 • ZeroWriter                       • ZeroReader (1..N nodes)
                 • Group-commit L0 WAL              • Parsed footer/index/chunk cache
                 • 4 KiB Zstd _id Range GET         • Coalesced column-major Range GETs
                 • RPO=0 restart replay             • 10-core parallel SIMD execution
                         │                                      │
                         └──────────────┬───────────────────────┘
                                        ▼
                      Composable `ObjectStore` Service (lakehouse/object_store.blood)
                      ┌──────────────────────────────────────────────────┐
                      │  ObjectStore.Cached(BlockCache)  [Middleware]    │
                      ├──────────────────────────────────────────────────┤
                      │  ObjectStore.S3 (AWS SigV4 + If-None-Match + 206)│
                      │  ObjectStore.Gcs (Bearer + ifGenerationMatch=0)  │
                      │  ObjectStore.LocalFs (write_atomic + pread)      │
                      │  ObjectStore.Memory                              │
                      └────────────────────────┬─────────────────────────┘
                                               ▼
                      ┌──────────────────────────────────────────────────┐
                      │  OBJECT STORAGE LAYOUT (`s3://bucket/table/...`) │
                      │  • metadata/current.txt                          │
                      │  • metadata/v<N>.zero.json   (CAS put_if_absent) │
                      │  • wal/00000001.bsonlog      (CAS fenced L0 WAL) │
                      │  • data/seg-<id>.f3b         (Unified Hybrid)    │
                      │  • dvs/dv-<seg>-v<N>.roar    (Roaring DVs)       │
                      └──────────────────────────────────────────────────┘
```

### Key Disaggregated Mechanics
1. **Amortized Group-Commit L0 WAL (`zero/wal.blood`):** Batches hundreds to tens of thousands of mutations into one `.bsonlog` PUT committed via `ObjectStore.put_if_absent` (S3 `If-None-Match: *` / GCS `ifGenerationMatch=0`). Split-brain zombie writers receive `ZeroError.Fenced` (HTTP 412) without Raft or ZooKeeper.
2. **Stateless Compaction + Roaring Deletion Vectors (`compact_zero_table`):** Any stateless worker replays uncompacted L0 WAL objects, coalesces mutations per `_id`, marks overwritten/deleted rows in older `.f3b` segments via tiny portable Roaring Deletion Vectors (`.roar`) **without rewriting existing `.f3b` objects**, writes one new `.f3b` object, and commits `v<N+1>.zero.json` via CAS.
3. **Zero-Copy Pruning & Column-Major Coalesced Range GETs (`ZeroReader`):**
   - **Level 1 (Catalog):** Prunes whole `.f3b` files using Iceberg-style `column_bounds` before reading any footer.
   - **Level 2 (Segment):** Reads 64B tail footer + analytical metadata (cached), prunes granules via Firebolt Sparse Primary Index (`O(log G)`), Zone Maps, and Bloom filters.
   - **Level 3 (Coalesced Projection):** Because Section 1 stores chunks in **column-major stripes**, `ensure_col_granules` merges all contiguous surviving granules of each projected column into **1 single HTTP `Range` GET** (cutting 376 GETs down to 6 across 2 segments), caches decoded `ColChunk`s, and runs SIMD filters & Dict direct-array `GROUP BY` across all CPU cores via `par_map_dynamic`.

---

## Supported MQL & Wire Surface

- **Filter operators:** `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$regex` + `$options: "i"` (pre-compiled `RegexCache`), `$and`, `$or`, `$nor`, `$not`, dotted nested paths.
- **Aggregation stages:** `$match` (merged & hoisted), `$group` (`$sum`, `$count`, `$avg`, `$min`, `$max`, `$first`, `$last`, `$approxCountDistinct` via HyperLogLog, `$percentile` via KLL sketch), `$project`, `$addFields`/`$set` (`$add`, `$sub`, `$mul`, `$div`), `$sort`, `$skip`, `$limit`, `$unwind`, `$count`, `$lookup` (SipHash-keyed hash join).
- **Wire protocol (`OP_MSG` 2013 + legacy `OP_QUERY` 2004 / `OP_REPLY` 1):** `hello`, `isMaster`, `ping`, `authenticate`, `buildInfo`, `listCollections`, `insert` (Kind-0 array & Kind-1 Document Sequence), `find`, `delete`, `count`, `createIndexes`, `aggregate`, `explain`, `compact`, `mvccStats`.
