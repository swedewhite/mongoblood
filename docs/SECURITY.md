# MongoBlood Security Model & Deployment Guide

MongoBlood is memory-safe by construction (zero `unsafe` / zero C FFI, checked arithmetic and bounds checks enabled in `-O3` release builds, linear resource handles) and hardened at the code level against untrusted documents, malicious queries, tampered storage artifacts, and network DoS.

---

## Implemented Code-Level Hardening Controls

| Attack Surface | Mitigations Implemented | Verification (`tests/security_tests.blood`) |
|---|---|---|
| **BSON / JSON Parser DoS** | `MAX_BSON_DOC_SIZE = 16 MiB` enforced before allocation across `decode_doc`, `json_to_bson`, JSON export, and `OpStore.insert_raw`; `MAX_BSON_DEPTH = 64` nesting limit. | `Security [1]` |
| **Tampered / Malicious `.f3v` & `.f3b` Objects** | Hardware **CRC-32C** integrity verification on every `.f3v` file, `.f3b` footer/index/meta/chunk/Zstd block, `.bsonlog` WAL batch, and `.roar` Deletion Vector. Pre-allocation remaining-byte bounds checks (`check_count_bounded`), hard ceilings (`MAX_F3V_SCHEMA_COLS`, `MAX_F3V_GRANULES`, `MAX_F3V_GRANULE_ROWS`, `MAX_F3V_BYTES_FIELD`, `MAX_F3V_FILE_BYTES`), structural invariant validation (ALP `exp/fac <= 18`, `bit_width <= 64`, monotonic offsets, Dict code bounds), bounded Zstd decompression, and symlink-safe `read_regular_bounded_nofollow`. | `Security [2a]`, `Security [2b]`, `Zero [1]` |
| **Algorithmic HashDoS** | Keyed SipHash-1-3 **`std.SecureMap`** across `OpStore` (`id_index`, `id_i64_index`), `BitmapIndex`, `DictStr.encode`, `train_fsst_table`, `Database.collections`, `$group`, `$lookup`, `ZeroWriter`/`ZeroReader`, and `BlockCache`. Network servers initialize keys from OS CSPRNG (`std.sys.Random` via `Database.new_secure` / `MvccDatabase.new_secure`). | `Security [3]` |
| **Query & Regex Exhaustion** | `MAX_FILTER_DEPTH = 32` (including `$not` chains), `MAX_PIPELINE_STAGES = 64`, `MAX_REGEX_PATTERN_LEN = 4096`, parse-time regex validation, per-query `RegexCache`, and `QueryLimits` (`max_groups`, `max_output_docs`, `max_lookup_rows`, `max_elapsed_ns`). | `Security [4]` |
| **Iceberg / Manifest Path Traversal** | `confine_iceberg_path` rejects empty paths, NUL bytes, cross-scheme URI switches (`s3://` vs `gs://`), any literal `..` segment (blocking symlink-parent escapes), root-directory equality, and sibling-prefix escapes (`/lake/tbl_evil/...`), plus 16 MiB metadata caps. | `Security [5]`, `Platform [1]` |
| **Wire Protocol (`OP_MSG`) & Slow-Loris DoS** | Verifies `FLAG_CHECKSUM_PRESENT` CRC-32C (`WireError.ChecksumMismatch`), rejects unknown required flag bits, duplicate Kind-0 sections, `> 16` sections, `> 16 MiB` docs, and `> 100k` write batches. Bounded 64-worker pool (`Channel<std.os.Fd>`) holding DB mutex only during execution (never across socket I/O), with per-frame `with_timeout` read deadlines (`30s` default). | `Security [6]`, `Security [7]` |
| **Authentication & Secret Handling** | Optional shared bearer token via `MONGOBLOOD_AUTH_TOKEN` stored in `std.Redacted<str>` (redacted from logs/errors) and verified in constant time (content + length) via `std.Redacted.eq_str`; disconnects after `5` failed attempts (`MAX_AUTH_FAILURES`). S3 secret keys and GCS Bearer tokens are likewise wrapped in `std.Redacted<str>`. | `Security [6]`, `Platform [5]` |

---

## Production Deployment Checklist

> [!WARNING]
> **Blood `v0.0.28` is pre-alpha and its `std.crypto` and `tls` stacks are unaudited.** Do not expose MongoBlood directly on untrusted networks without an audited TLS/mTLS proxy in front of it.

1. **Terminate Client TLS / mTLS at a Reverse Proxy:**
   - Keep `mongoblood serve` and `mongoblood proxy` bound to loopback (`127.0.0.1`, the default).
   - Place **Envoy**, **Nginx (stream TLS)**, or **WireGuard** in front for external TLS 1.3 / mTLS termination and per-IP connection rate limiting.
2. **Require Authentication:**
   - Always set `MONGOBLOOD_AUTH_TOKEN` to a high-entropy secret (≥ 256 bits) before launching `serve` or `proxy`. Clients authenticate via `{ authenticate: 1, token: "..." }` before issuing data or metadata commands.
3. **Terminate Cloud S3 / GCS HTTPS at a Local Sidecar:**
   - `ObjectStore.S3` and `ObjectStore.Gcs` intentionally fail closed on direct `https://` URLs so unaudited TLS is never silently used.
   - Point `S3Config.endpoint` / `GcsConfig.endpoint` at a local TLS-terminating forward proxy (e.g., Envoy or `stunnel` on `http://127.0.0.1:9000` forwarding over audited TLS 1.3 to `https://s3.<region>.amazonaws.com` or `https://storage.googleapis.com`).
4. **Tune `QueryLimits` & OLAP Isolation:**
   - Set `ServerConfig.query_limits` (`max_groups`, `max_output_docs`, `max_elapsed_ns`) and `MvccDatabase.olap_concurrency` according to node RAM and CPU core count.
