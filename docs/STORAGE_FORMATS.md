# MongoBlood Storage Formats Specification

MongoBlood uses four custom binary formats—each fail-closed, bounds-checked against OOM allocation bombs, and protected by hardware-accelerated **CRC-32C** (`std.hash.crc32c`)—alongside full **Apache Parquet** and **Apache Iceberg v2** interoperability.

---

## 1. Cascading Vortex Columnar Encodings (`columnar/encodings.blood`)

Every granule (default `4,096` rows) adaptively selects the tightest compute-on-encoded representation per column:

| Type | Cascade Order | Compute-on-Encoded SIMD Kernel |
|---|---|---|
| **`I64`** | `RleI64` -> `BitPackedI64` (FOR) -> `Plain` | `U4Split` (4-bit SIMD nibbles), `U8` (`u8x32`), `U16` (`u16x16`), `U32` (`u32x8`), `Const` O(1); sign-bit-flipped `u64x4` for signed comparisons |
| **`F64`** | `AlpF64` (VLDB'24 lossless decimal-to-int + sparse exceptions) -> `Plain` | Filters & sums directly in integer-domain `BitPackedI64` SIMD, multiplying once by `10^fac / 10^exp` |
| **`Str`** | `DictStr` (`U8`/`U16`/`U32` codes) -> `FsstStr` (255-symbol 1–8B table) -> `PlainStr` | `DictStr` matches target once against dictionary and scans codes with `u8x32` SIMD; `GROUP BY` accumulates directly into a flat array indexed by dict code (zero hashing!) |
| **`Bool`** | `EncodedBool` (1 bit/row) | Bitwise 64-row-per-instruction `u64` masks |

---

## 2. `.f3v` Segment Format (`F3V1`, `columnar/f3_segment.blood`)

Used by the Sidecar HTAP engine and optionally registered in Apache Iceberg v2 manifests (`file_format: "F3V"`).

```text
[0..4)     Magic: "F3V1"
[Header]   segment_id (u64), sort_key (len+utf8), granule_rows (u64), total_rows (u64)
[Schema]   u32 count + [name, col_type_tag, nullable, field_id]...
[Sparse]   Firebolt Primary Sparse Index: u32 count + [granule_id, row_start, row_count, first_key, last_key]...
[Granules] u32 count + for each granule:
             row_count (u64), min_doc_id (u32), max_doc_id (u32),
             doc_ids (EncodedI64), raw_bson_slab + offsets (optional semi-structured overflow),
             columns[0..nc]: [ZoneMap (+ Bloom + HLL), validity_bits, Encoded(I64|F64|Str|Bool)]
[Footer]   crc32c (u32, over bytes [4..footer)) + trailing Magic: "F3V1"
```

---

## 3. `.f3b` Range-GET-Native Hybrid Format (`F3B1`, `zero/f3b_format.blood`)

Used by **MongoBlood-Zero** so one single immutable object on S3/GCS serves both **1-Range-GET OLTP `_id` point lookups** and **coalesced column-projected OLAP scans**.

```text
[0..4)       Magic: "F3B1"

[Section 1]  Column-Major Contiguous Vortex Stripes
             For ci in 0..num_cols:
               For gi in 0..num_granules:
                 [validity_bits | EncodedColData | chunk_crc32c (u32)]
             -> All granules [g0..g1) of column ci sit contiguously -> 1 Range GET per column!

[Section 2]  4 KiB Zstd-Compressed BSON Row Blocks
             For each ~4 KiB uncompressed block of raw BSON documents:
               [uncomp_len (u32) | zstd(raw_bson_docs...) | block_crc32c (u32)]
             -> OLTP `find({_id})` fetches ONE single ~1–4 KiB Range GET!

[Section 3]  Flat-Slab `_id` Point-Lookup Index (3 allocations total on decode)
             [has_bloom (u8) | 1% Bloom over canonical `_id` keys]
             [num_blocks (u32) | (block_offset: u64, block_len: u32)...]
             [key_slab_len (u32) | contiguous sorted canonical `_id` key bytes]
             [num_entries (u32) | key_offs[0..num_entries+1] (monotonic u32)]
             [locs[0..num_entries]: (row_id: u32, block_idx: u32, in_block_off: u32, doc_len: u32)]
             [section_crc32c (u32)]

[Section 4]  Analytical Metadata Block
             [segment_id, sort_key, granule_rows, total_rows, schema, Firebolt sparse_index]
             [For each granule gi: row_start, row_count,
                for each col ci: ColZoneMap(+Bloom+HLL), chunk_off (u64), chunk_len (u32)]
             [section_crc32c (u32)]

[Section 5]  Fixed 64-Byte Tail Footer (at [file_len - 64 .. file_len))
             0..8   point_idx_off (u64)      32..40 total_rows (u64)
             8..16  point_idx_len (u64)      40..48 segment_id (u64)
             16..24 meta_off (u64)           48..52 num_cols (u32)
             24..32 meta_len (u64)           52..56 num_granules (u32)
             56..60 footer_crc32c (u32)      60..64 Magic: "F3B1"
```

---

## 4. L0 BSON-WAL Format (`W3B1`, `zero/wal.blood`)

Stored at `<root>/wal/0000000N.bsonlog` and committed atomically via `ObjectStore.put_if_absent`.

```text
[0..4)     Magic: "W3B1"
[4..12)    seq (u64, matches 8-digit filename sequence)
[12..20)   epoch (u64, writer fencing epoch)
[20..24)   record_count (u32)
[Records]  record_count × [op_tag (1=Upsert, 2=Delete), payload_len (u32), payload bytes]
[Footer]   crc32c (u32, over all preceding bytes)
```

---

## 5. Portable Roaring Deletion Vectors (`F3DV`, `zero/f3b_format.blood`)

Stored at `<root>/dvs/dv-<seg_id>-v<ver>.roar` so deletes/updates on older `.f3b` segments never rewrite data files.

```text
[0..4)     Magic: "F3DV"
[4..12)    segment_id (u64)
[12..N-4)  Standard 32-bit CRoaring / Iceberg v3 Portable Serialization (`bitmap.Roaring.encode_portable`)
[N-4..N)   crc32c (u32)
```

---

## 6. Apache Parquet & Apache Iceberg v2 (`lakehouse/`)

- **Parquet (`lakehouse/parquet_io.blood`):** Exports 1 Parquet row group per F3 granule with Snappy/Zstd compression, dictionary encoding, TypeDefinedOrder min/max statistics, Iceberg `field_id`s, and optional `_raw_bson` column (`ColumnType.Bson`). Supports zero-copy predicate pushdown via `parquet.filter_sum_slice`.
- **Iceberg v2 (`lakehouse/iceberg.blood`):** Writes `format-version: 2` metadata (`v<N>.metadata.json`) via optimistic-concurrency `ObjectStore.put_if_absent` (S3 `If-None-Match: *`, GCS `ifGenerationMatch=0`), per-snapshot manifests (`snap-<id>-m0.json`) supporting mixed `"PARQUET"` and `"F3V"` entries, partition + column-bounds pruning, and Time Travel (`as_of_snapshot`).
