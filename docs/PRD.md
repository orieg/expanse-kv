# PRD: Multi-Threaded, Redis-Protocol-Compatible KV & Cache (`expanse-kv`)

> **Status:** Phases 0–4 implemented, gated, and measured (see [`results/phase0/`](../results/phase0/), [`results/phase1/`](../results/phase1/), [`results/phase2/`](../results/phase2/), [`results/phase3/`](../results/phase3/), [`results/phase4/`](../results/phase4/)).  
> **Primary Index Dependency:** [`orieg/expanse`](https://github.com/orieg/expanse) (`expanse-trie`)  
> **Scope:** Strictly in-memory KV/cache engine with optional AOF and binary snapshot persistence (no disk-tiered or device-backed value storage).  
> **Rules:** [`AGENTS.md`](../AGENTS.md) governs how this plan is executed; where the two disagree, `AGENTS.md` wins and this document is corrected.

---

## 1. Executive Summary & Problem Statement

In-memory key-value stores and caches (`Redis`, `Valkey`, `Memcached`) sit on the critical path of modern web, API, and AI serving stacks. Incumbent C implementations carry three structural limitations:

1. **Memory-safety exposure:** Network-facing C parsers (RESP wire protocol, Lua/module surfaces, RDB/AOF loaders) remain exposed to buffer overflows and use-after-free defects.
2. **Single-threaded execution model:** `Redis` and `Valkey` execute commands on a single main thread per process (with I/O threads limited to socket read/write), requiring multi-process sharding to saturate multi-core hosts.
3. **Dual-structure memory overhead:** Hash-table-backed keyspaces cannot natively serve ordered range or prefix queries, forcing separate hash tables and skip lists (`zset`) and driving up bytes-per-key overhead on structured, prefix-heavy keys (e.g., `org:user:session:*`).

**`expanse-kv`** is a memory-safe, multi-threaded, in-memory RESP2/RESP3-compatible KV store and cache written in Rust, backed by [`orieg/expanse`](https://github.com/orieg/expanse)'s 256-ary radix tries (`SyncExpanseOrderedBytesMap`, `SyncExpanseSet`, and `BlobArena`-style in-memory value storage). It targets multi-core read-heavy scaling via optimistic concurrency, compact memory density on prefix-heavy and integer-keyed workloads, and native ordered prefix/range scans—while remaining drop-in compatible with standard Redis clients.

---

## 2. Goals & Non-Goals

### Goals
- **Drop-in client compatibility:** Support RESP2 and RESP3 over TCP and TLS (`rustls`), passing the targeted subset of the official Redis/Valkey Tcl test suite and differential fuzzing.
- **Multi-core read scaling:** Serve concurrent read workloads across cores using `expanse-trie`'s optimistic concurrent readers (`SyncExpanse*`), with shard count $P$ chosen empirically from a Phase 0 scaling curve.
- **Unified ordered keyspace:** Serve point lookups, prefix scans (`SCAN` with prefix match), and ordered range queries (`ZRANGE`, `ZRANGEBYLEX`, TTL expiration) directly from lexicographically ordered radix tries with prefix compression.
- **Memory-safe wire & persistence parsing:** Zero `unsafe` in the RESP parser, command router, and AOF/snapshot framing layers.
- **Reproducible, equal-core benchmarking:** Fair comparisons against both equal-core sharded `Valkey` (one shard per core) and multi-threaded `Dragonfly`, using paired per-round ratios, BCa 95% confidence intervals, and explicit disclosure of regimes where incumbents win.

### Non-Goals (MVP)
- **No device-backed / disk-tiered value storage:** The working dataset lives strictly in RAM; disk is used only for optional AOF logging and snapshots.
- Full Redis Cluster gossip protocol, Redis Sentinel, or cross-slot Raft consensus (single-node primary is the MVP scope).
- Embedded Lua (`EVAL`/`EVALSHA`) or Redis C-module ABI compatibility (`RedisModule_*`).
- Rewriting `expanse-trie` internals; any missing primitive (e.g., optimistic reverse cursor support) is tracked as an upstream `orieg/expanse` issue/PR.

---

## 3. Architectural Design & `expanse-trie` Mapping

### 3.1 Avoiding the Many-Small-Maps Trap (`orieg/expanse#1742`)
Per `orieg/expanse`'s documented performance envelope, allocating millions of tiny independent maps incurs high per-tree slab-page memory and insert overhead. Therefore, `expanse-kv` **must NOT** allocate one trie per Redis Hash, Set, or Sorted Set.

Instead, all logical structures share a **bounded set of $P$ large, hot, partitioned tries** using composite binary key prefixes.

### 3.2 Selecting the Correct `expanse-trie` Types
Upstream `expanse-trie` provides distinct map semantics that must not be conflated:
- **`SyncExpanseOrderedBytesMap`** (wrapping `ExpanseOrderedBytesMap`): maps arbitrary `&[u8]` keys to `u64` values in **strict byte-lexicographical order** (via an internal order-preserving escape encoding for `0x00`/`0x01`). This is the required structure for `SCAN`, `HSCAN`, `ZRANGE`, and the TTL expiration index.
- **`SyncExpanseBytesMap`** (wrapping `ExpanseBytesMap`): an **unordered** hash-keyed map (JudyHS contract) — unsuitable for `SCAN` prefix seeks, `ZRANGE`, or ordered TTL sweeps.
- **`SyncExpanseBlobMap`** (wrapping `ExpanseBlobMap`): maps **64-bit integer keys (`u64`)** to variable-length byte payloads via `BlobArena` + `ValueSlot` (inline `<= 7 B`, slab-allocated above that). Because Redis keys are arbitrary byte strings, `expanse-kv` stores `u64` value handles/slots inside `SyncExpanseOrderedBytesMap` pointing into an in-memory value arena/slab (or `BlobArena`), rather than indexing byte keys in `SyncExpanseBlobMap`.

| Logical Redis Type | Backing `expanse-trie` Structure | Key Encoding / Value Layout |
| :--- | :--- | :--- |
| **String / Binary KV** | `SyncExpanseOrderedBytesMap` (+ in-memory value slab/arena) | `[0x01][key_bytes]` → `u64` slot/handle to `[type, flags, lru24, expiry_ms, value_bytes]` |
| **Hash (`HSET`/`HGET`/`HSCAN`)** | Shared `SyncExpanseOrderedBytesMap` (+ value slab) | `[0x02][len_varint(key)][key][field]` → `u64` value handle (prefix scan serves `HSCAN`/`HGETALL`) |
| **Sorted Set (`ZSET`)** | Shared `SyncExpanseOrderedBytesMap` (score index + member→score) | Score index: `[0x03][len_varint(key)][key][order_preserving_u64(score)][member]` → `1`; Member index: `[0x04][len_varint(key)][key][member]` → raw `f64` bits |
| **Sparse Bitmap (`SETBIT`/`GETBIT`/`BITCOUNT`)** | `SyncExpanseSet` (for large sparse bitmaps) | 64-bit bit offsets directly in `SyncExpanseSet` |
| **TTL / Expiration Index** | Shared `SyncExpanseOrderedBytesMap` | `[expiry_ms_be_u64][key_bytes]` → `1` (ordered passive + active background sweep by timestamp prefix) |

> [!IMPORTANT]
> Encoding IEEE-754 `f64` scores into order-preserving big-endian `u64` (flipping the sign bit for positive values and all bits for negative values) allows `ZRANGE` and `ZRANGEBYSCORE` to execute as direct lexicographical range scans over `SyncExpanseOrderedBytesMap` without skip-list pointer chasing.

### 3.3 High-Level Architecture

```mermaid
flowchart LR
    C["Redis Clients (RESP2 / RESP3)"] --> IO["Async Network Layer (tokio / io_uring + rustls)"]
    IO --> P["Zero-Copy RESP Parser (expanse-kv-core, no_std)"]
    P --> R["Command Router & Validator"]
    R -->|"Optimistic Read Path (OCC + mutex fallback)"| E["P Partitioned SyncExpanseOrderedBytesMap Shards"]
    R -->|"Per-Shard Serialized Write Path"| W["Shard Writer + TTL Index"]
    W --> E
    W --> WAL["Optional AOF / Snapshot Engine"]
```

### 3.4 Concurrency, Sharding & Reclamation Threat Model
- **Concurrency protocol (optimistic and blocking):** Upstream `SyncExpanse*` is **optimistic and blocking**, not lock-free:
  - **Writers** on a single `Sync*` map serialize on that map's writer mutex with version brackets.
  - **Readers** traverse optimistically without acquiring a lock on the uncontended path, validating node/tree versions; after repeated retries under write contention, a reader **falls back to acquiring the writer mutex** to guarantee progress.
- **Sharding (`P` shards) as a measured Phase 0 decision:** Because writers on a single `Sync*` map serialize, write throughput on one map will not scale with core count. `expanse-kv` partitions the keyspace into $P$ shards, where $P$ is chosen from Phase 0's empirical thread-count scaling curve rather than guessed up front.
  - **Cross-shard `SCAN` ordering cost:** If keys are hash-partitioned across $P$ shards, a globally ordered `SCAN` or prefix scan requires a **$P$-way merge cursor** ($O(P)$ fan-out per batch + $O(\log P)$ min-heap step per yielded key), multiplying cursor state and per-batch work by $P$. Alternatively, range-partitioning keys across $P$ shards preserves zero-merge global ordering at the cost of potential skew on hot prefixes (e.g., `org:user:session:*`). Phase 0 benchmarks both and documents the selected partitioning policy.
- **Stalled-reader reclamation threat model:** Long-running `SCAN` or `ZRANGE` iterators risk stalling epoch-based reclamation, causing unbounded garbage accumulation under heavy write churn.
  - **Requirement:** Iterators must NEVER hold a reclamation epoch pin across network I/O or client stalls. Cursors are key-bookmarks (`last_key: Vec<u8>`) that unpin between bounded batch fetches (e.g., 64–256 entries per pin window), mapped to numeric `u64` (`< 2^63`) wire IDs through a bounded server-wide cursor table (legacy `1:<hex>` bookmarks remain accepted on input).
  - **Relative stalled-reader gate:** Under 1 stalled client mid-`SCAN` + concurrent mutation sweeps from $10^5$ to $10^7$ mutations on a fixed live keyspace, uncollected garbage memory must remain **bounded relative to live data** ($\le 5\%$ of live dataset bytes `(target)`) and **invariant (non-growing) with respect to total mutation count** across $10^5 \to 10^6 \to 10^7$ mutations `(target)`.

### 3.5 Eviction & Memory Accounting
- Track live byte usage via `expanse-trie`'s deterministic `mem_used()` plus in-memory value-slab accounting.
- Support `noeviction`, `allkeys-lru` (approximated 24-bit LRU clock in value header, sampled eviction), and `volatile-ttl` (direct prefix pop from the ordered TTL trie—O(1) amortized to find the soonest-expiring keys without random sampling).
  - **`allkeys-lru` sampling bounds:** Each shard maintains a rotating lexicographic key bookmark (scanning 16 keys per eviction step and wrapping at the tail) merged into a bounded 16-entry candidate pool refreshed against live timestamps. String (`GET`), Hash (`HGET`, `HLEN`, `HSCAN`), ZSet (`ZSCORE`, `ZCARD`, `ZRANGE*`), and Bitmap (`GETBIT`, `BITCOUNT`) reads update `lru24` at 1-second resolution when `maxmemory > 0` and `allkeys-lru` is active. Because eviction is approximate per-shard sampling rather than exact global LRU, recently accessed keys can still be evicted during the initial sweep of a contiguous hot key range before the bookmark reaches colder keys; in particular, a long contiguous hot range on a single-shard (`--shards 1`) engine behaves close to random chance until the bookmark clears the hot range.

---

## 4. Functional Scope & Protocol Surface

### 4.1 Wire Protocol
- **RESP2** (full support) and **RESP3** (`HELLO 3`, Maps, Sets, Booleans, Nulls, Push frames).
- Pipelining (batched socket reads/writes, amortized syscalls).
- Inline commands (`PING\r\n`) for diagnostics and `redis-cli` compatibility.
- TLS 1.3 via `rustls` (optional mTLS: `--tls-client-ca <PEM>` enables client-certificate verification; `--tls-client-auth required|optional`, default `required`; off when the CA flag is absent).

### 4.2 Command Matrix (MVP)
- **Connection / Server:** `PING`, `ECHO`, `HELLO`, `AUTH`, `QUIT`, `INFO`, `DBSIZE`, `FLUSHDB`, `MEMORY USAGE`, `COMMAND DOCS` (minimal).
- **Strings:** `GET`, `SET` (`EX`, `PX`, `EXAT`, `PXAT`, `NX`, `XX`, `KEEPTTL`, `GET`), `MGET`, `MSET`, `INCR`, `DECR`, `INCRBY`, `DEL`, `UNLINK`, `EXISTS`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST`, `TYPE`.
- **Ordered / Prefix Scans:** `SCAN` (with `MATCH prefix*` accelerated via trie prefix seek, not full keyspace scan), `KEYS` (prefix-accelerated).
- **Hashes:** `HSET`, `HGET`, `HMGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`, `HSCAN`.
- **Sorted Sets:** `ZADD`, `ZREM`, `ZSCORE`, `ZCARD`, `ZRANGE` (`BYSCORE`, `BYLEX`, `REV`, `LIMIT`), `ZREMRANGEBYSCORE`.
- **Bitmaps:** `SETBIT`, `GETBIT`, `BITCOUNT` (backed by `SyncExpanseSet` for sparse offsets).
- **Transactions (Single-Node):** `MULTI` / `EXEC` / `DISCARD` (atomic batch execution within single shard or coordinated across shards).

#### Command Validation & Glob Edge-Case Notes (`AGENTS.md` §3.4)
- **`SET` option validation:** Live client `SET` commands reject `NX`+`XX`, two different TTL flags (`EX`/`PX`/`EXAT`/`PXAT`), `KEEPTTL` combined with any TTL flag, and a non-positive or non-integer TTL value. Repeating the same option is accepted; for a TTL flag the last value wins and earlier values are not validated. The AOF records only the effective deadline, as `PXAT`. AOF replay preserves legacy permissive parsing so older logs continue to load cleanly.
- **Expiry range:** `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` and `SET` return `-ERR invalid expire time` and change nothing when the deadline does not fit a signed 64-bit millisecond timestamp. AOF replay clamps such a deadline instead, so older logs that contain one still load.
- **`MULTI` queue-time errors:** Unknown commands, wrong-arity commands and a nested `MULTI` inside `MULTI` mark the transaction aborted so `EXEC` returns `-EXECABORT Transaction discarded because of previous errors.` `MULTI`, `DISCARD` and `EXEC` take no arguments: `MULTI` or `DISCARD` with one is such an error and leaves the transaction open, while `EXEC` with one returns `-EXECABORT` and ends it.
- **Glob edge cases:** In `SCAN MATCH` / `KEYS` pattern matching, each of these matches Valkey 8.1 and is pinned by the differential harness (`tests/valkey_differential`): a reversed range (`[z-a]`) swaps its endpoints; the first unescaped `]` that is not a range end closes the class, so `[]a]` matches nothing and `[^]` matches any one byte; the byte after `x-` is always the range end, taken literally, so `[a-]` is the unclosed range from `]` to `a`; an escaped byte in a class never starts a range; a lone trailing backslash matches itself; and an unclosed `[` takes the rest of the pattern as the class, so `bad[abc` matches `bada` and `bad[` matches nothing.
- **`SAVE`, `BGSAVE`, and `BGREWRITEAOF` execution ([#145](https://github.com/orieg/expanse-kv/issues/145)):** `SAVE` always runs synchronously on the command thread. `BGSAVE` and `BGREWRITEAOF` run through a background-job slot: at most one of each runs at a time, a second request is rejected with `-ERR Background save already in progress` / `-ERR Background append only file rewriting already in progress` (`SAVE` and `BGSAVE` share the snapshot slot), and `INFO` reports `rdb_bgsave_in_progress`, `rdb_last_save_time`, `rdb_last_bgsave_status`, `aof_rewrite_in_progress`, `aof_last_bgrewrite_status`, `bgsave_mode`, and `bgrewriteaof_mode`. The execution strategy is selected by `--bgsave-mode` and `--bgrewriteaof-mode` (`sync` | `background-pit`, default `sync`). `sync` keeps the previous execution path: the command runs on the command thread, and `BGSAVE` scans live shards rather than a point-in-time snapshot. `background-pit` captures a point-in-time in-memory copy of the keyspace under the exclusive transaction gate (failing the job, rather than writing a partial key, on an engine read error), replies, and writes the file in the unchanged on-disk format on a background thread; it costs roughly one extra copy of the live data in memory while the job runs. For `BGREWRITEAOF`, the capture and the AOF switch point are taken atomically under the gate; the frames logged after the switch point are then copied verbatim from the live AOF into the new file, first without the gate up to a frame boundary read under the AOF I/O lock, then, under the gate before the rename, only the bytes appended since, so AOF ordering, the fault latch, and `MULTI`/`EXEC` deferral (§4.3) are preserved. Writes acknowledged while a background rewrite runs keep the live AOF's fsync semantics (§4.3 item 2: synced before the reply under `always`, at the next flush otherwise) and reach the new file only when its tail is copied, not immediately; immediately before the rename, a check abandons the rewrite and keeps the live AOF if any issued frame is still staged or unemitted. A `BGREWRITEAOF` issued while the AOF is faulted runs the synchronous recovery path, and a fault latched during a background rewrite abandons it at the next base record or tail chunk, freeing the slot for that recovery. Foreground commands pause under the gate for the in-memory capture (growing with keyspace size) and, for `BGREWRITEAOF`, for the final delta copy, its sync, and the rename (growing with the write rate during the ungated copy); memory and pause effects are unmeasured `(target)`. **Deliberate differences, including in the default `sync` mode (`AGENTS.md` §3.4):** concurrent `SAVE`/`SAVE`, `SAVE`/`BGSAVE`, and overlapping `BGREWRITEAOF` requests, which previously all ran, are now rejected with the errors above (including from the embedding API `ServerState::rewrite_aof`); `INFO` carries the fields above; `rdb_bgsave_in_progress` reads `1` while a `SAVE` runs; configuration errors (no `--snapshot` / `--aof`) return the same errors as before without claiming the slot or changing the last status.
- **`AUTH` (single-user `--requirepass` only):** Authentication supports a single shared password (`--requirepass`) for the `default` user only; `AUTH <user> <pass>` and `HELLO ... AUTH <user> <pass>` reject any username other than `default` with `-WRONGPASS invalid password`. Multi-user Redis ACLs are out of scope.
- **Prometheus `/metrics` endpoint:** Opt-in via `--metrics-port` (disabled by default), unauthenticated, and bound to the `--bind` address (standard Prometheus scrape model; bind to loopback or a private interface / reverse proxy when exposed).

### 4.3 Durability (Phase 4)
- **AOF (Append-Only File):** RESP-framed log with configurable `fsync` policy (`always`, `everysec`, `no`) and background AOF rewrite using consistent key-bookmark scans.
- **Snapshot:** Compact binary snapshot format with CRC64 checksum verification on load.

#### Current AOF Durability Semantics & Differences from Redis (`v0.2.0`, `AGENTS.md` §3.4)

1. **Ordering guarantee & write cost:** Every mutating command (all 21 mutating commands, including multi-key `DEL`/`UNLINK`/`MSET`/`FLUSHDB`/`FLUSHALL`) logs in exact per-key apply order and preserves cross-key causal prefix ordering via 64-stripe `AofKeyGate` + pre-visibility global sequence numbers. Measured on `AMD Ryzen 9 9955HX 16-Core Processor`, commit `34954a1` (`workload: rw50_c32_p16`, `N = 50,000`, 32C, `P = 16`, `n = 20`; [`results/phase4/aof_order_bench.md`](../results/phase4/aof_order_bench.md)): `fsync=everysec` achieves `4.131 Mops/s` `[4.106, 4.162]` (4-block `t` `[4.043, 4.219]`), `0.50x` `[0.49, 0.50]` of the racy pre-PR `#74` baseline (`8.270 Mops/s`, which did not guarantee apply==log order and is not a safe configuration to revert to) and `1.18x` `[1.17, 1.20]` over PR `#74` (`3.494 Mops/s`); `fsync=always` achieves `11,458.2 ops/s` `[9,651.0, 12,224.0]` (`2.31x` `[2.03, 2.62]`, 4-block `t` `[1.50, 3.17]`, over PR `#74` via coalesced group commit; block 3 had co-resident CI-runner/network load).
2. **User-space buffering under `everysec` and `no` (differs from Redis/Valkey):** `AofWriter` buffers frames in a 256 KiB user-space `BufWriter`. All non-`always` time bounds below are **best-effort** and **void while the AOF is in a latched fault state**:
   - `fsync=always`: flushes and calls `sync_data()` before replying and therefore survives process `SIGKILL` and power loss with zero acknowledged-write loss.
   - `fsync=everysec`: acknowledged writes remain in the user-space buffer until the buffer fills, the 1 s background `sync_aof_if_dirty()` tick fires, or the 4,096-write 1 s elapsed check triggers — a best-effort ~1 s loss window on both process `SIGKILL` and power/kernel loss.
   - `fsync=no`: the 1 s background `sync_aof_if_dirty()` tick flushes buffered user-space bytes to the OS page cache via `write(2)` without calling `sync_data()` — a best-effort ~1 s loss window on process `SIGKILL` and an OS-managed/unbounded loss window on power/kernel loss.
   By contrast, Redis/Valkey issue `write(2)` to the OS page cache before replying, so a process crash alone does not lose acknowledged writes.
3. **Failed AOF append, flush, or sync (error prefix `-ERR` vs Redis `-MISCONF`, deliberate difference per `AGENTS.md` §3.4):** On a failed AOF write, short-write, or sync during a mutating command, that client receives `-ERR AOF append failed: ...` while the already-applied in-memory mutation is not rolled back; on a flush or sync I/O error in the 1 s background tick (`fsync=everysec` or `fsync=no`), no client receives an error for earlier acknowledged writes (which may be lost on restart). In both cases the server latches an explicit AOF fault state so no subsequent command appends past the gap or partial frame (later mutating commands and mutating `EXEC` transactions are rejected before modifying memory with `-ERR AOF is in error state; run BGREWRITEAOF to recover` — returning `-ERR` rather than Redis's `-MISCONF` — while reads and `BGREWRITEAOF` remain available). A successful `BGREWRITEAOF` atomically rewrites the full live state into a clean AOF file (opening the replacement writer before rename and latching the fault on any post-rename error) and clears the fault state; a restart without a prior rewrite drops the unlogged in-memory change and cleanly truncates any trailing partial frame at EOF.
4. **Evictions, expiry deletes, and AOF replay error policy:** `maxmemory` eviction deletes are logged to the AOF as plain RESP `DEL` commands in apply order (before the causing mutation, and inside the enclosing `MULTI` ... `EXEC` frame when triggered by a transaction or an evicting `MSET`), adding one `DEL <victim>` frame per evicted key (with AOF-disabled full-cache eviction measured at `0.981x` `[0.977, 0.984]` at `P=16` and `0.986x` `[0.975, 0.997]` at `P=1` of pre-change `main`; measured: `AMD EPYC 9R14` 16 logical CPUs, `base` `da86de5`, `p105` `c448b1c`; [`results/phase4/pr105_optd_combo_bench.md`](../results/phase4/pr105_optd_combo_bench.md)). For single-key live mutations, eviction runs concurrently under `tx_gate.read()` (`peek_eviction_candidate` without holding `aof_key_gate`, then single-stripe `aof_key_gate` + pre-visibility `AofSeqTicket` + `delete_victim_if_unchanged`, dropping `aof_key_gate` before appending `DEL` via `commit_raw_buffered` so victim deletes share the causing write's single `fdatasync` under `fsync=always`), bounded to `4` victims per attempt × `4` attempts before falling back to exclusive `tx_gate.write()` (`evict_to_headroom` with fraction-bounded headroom `min(max_memory / 64, 64 KiB)`) for large values, `MSET`, `MULTI`/`EXEC`, or `OOM`. If a concurrent eviction precedes a no-op causing write (e.g. `SET k v NX` when `k` already exists), the buffered victim `DEL` remains in sequence order in the AOF buffer and is flushed/synced by the next durable write or `EverySec` tick (if a crash occurs before any subsequent `Always` write, the victim remains present on replay, consistent with no acknowledged write). If startup AOF replay itself triggers evictions — including on a same-limit restart where radix-trie or slab layout differences during replay transiently exceed `--maxmemory` by a small margin — startup reconciles the evicted keys into the AOF (plain `DEL` for absent keys, atomic `MULTI { DEL k; <live state> } EXEC` for keys evicted mid-replay and rebuilt) and flushes/syncs before accepting clients. Passive/active TTL expiry deletes remain unlogged because TTL expiry is persisted via absolute `PXAT`/`PEXPIREAT` timestamps so replay reproduces expiry deterministically. For backwards compatibility with pre-`#104` AOFs (where unlogged evictions could leave an earlier key type or `i64::MAX` counter in place when a later command reused the same key name), AOF replay classifies command errors exhaustively by `EngineError` variant: state-dependent errors (`WrongType`, `NotAnInteger`, `Overflow`) are counted and logged in a single stderr summary at startup while replay continues; structural errors (unknown commands, wrong arity, syntax errors, `InvalidScore`, `ConflictingOptions`, `BitOffsetOutOfRange`) refuse startup; and `Oom` refuses startup with guidance to raise `--maxmemory`.
5. **`MULTI`/`EXEC` framing in AOF (format compatibility & downgrade):** Non-empty mutating `EXEC` batches are logged atomically inside enclosing `MULTI` ... `EXEC` frames (read-only or no-op transactions write nothing to the AOF). `BGREWRITEAOF`, `SAVE`, and `BGSAVE` queued inside `MULTI`/`EXEC` are accepted (preserving Valkey/Redis client compatibility) and deferred until immediately after the transaction commits in memory and AOF (still under `tx_gate.write()`, preserving reply order), so rewrites and snapshots always observe the complete transaction atomically rather than a split half (deliberate difference per `AGENTS.md` §3.4). Because the AOF is a headerless standard RESP command stream (matching Redis/Valkey AOF format), adding `MULTI`/`EXEC` markers requires no binary header or version bump: pre-`#85` unframed AOFs remain fully backwards-compatible on load. On replay, complete `MULTI` ... `EXEC` blocks are applied atomically, incomplete trailing `MULTI` blocks (including mid-frame truncations) are discarded and truncated back to the pre-`MULTI` offset (preserving any discarded complete commands in a unique, permission-preserving synced `.truncated.<pid>.<seq>.bak` sidecar file created with `create_new` and a stderr error before truncating), and nested `MULTI`, stray `EXEC`, unexpected `DISCARD`, or non-mutating/corrupted commands inside `MULTI` (such as a damaged `EXEB` marker) are rejected. **Downgrade:** a pre-`#85` (`v0.2.0`) binary loads complete framed transactions (ignoring `MULTI`/`EXEC` markers and applying the inner commands), **but does not protect against an incomplete trailing `MULTI` transaction** (it will partially apply commands before EOF); run `BGREWRITEAOF` before downgrading to produce a flat, marker-free AOF.

---

## 5. Canonical Cargo Workspace Inventory

All crates live in a single Cargo workspace anchored by a `#[no_std]` zero-dependency protocol and key-encoding core crate (created in Phase 0):

```text
expanse-kv/
├── Cargo.toml
├── crates/
│   ├── expanse-kv-core/       # #[no_std] + alloc: RESP2/RESP3 parser/encoder, composite key codecs, IEEE-754 order-preserving score codec
│   ├── expanse-kv-engine/     # In-memory engine wrapping expanse-trie (SyncExpanseOrderedBytesMap, SyncExpanseSet), value slab, TTL trie, eviction
│   ├── expanse-kv-persist/    # AOF writer/replayer, binary snapshot serializer, CRC64 verification
│   ├── expanse-kv-server/     # Package `expanse-kv`, the binary: tokio/io_uring listener, rustls, command router, Prometheus /metrics, config
│   └── expanse-kv-bench/      # Harness: YCSB-style + memtier_benchmark drivers, differential oracle, dynamic provenance JSON capture
└── tests/
    ├── compat_tcl/            # Adapter running upstream Redis/Valkey Tcl tests against expanse-kv
    └── fuzz/                  # cargo-fuzz targets (RESP parser, differential engine vs BTreeMap model)
```

---

## 6. Benchmarking, Methodology & Verification Discipline

All performance and memory claims in this project are governed by the following explicit rules:

1. **Equal-core fair twins with stated incumbent winning regimes:**
   - Benchmarks compare `expanse-kv` on $C$ cores against:
     1. **Valkey 8.x** deployed as a **$C$-shard cluster (1 Valkey process per core)** — never 16 cores of `expanse-kv` against 1 core of Valkey.
     2. **Dragonfly** running on the same $C$ cores.
   - **Incumbent winning regimes (explicitly acknowledged):**
     - **Sharded Valkey ($C$ processes)** is expected to win on pure write-heavy uniform-random workloads (`100% SET`, 16-byte random keys) where independent hash-table processes avoid cross-thread writer-mutex contention and radix-trie path splits.
     - **Dragonfly** is expected to win on high-contention write-heavy workloads across many cores where shared-nothing thread-per-core partitioning avoids OCC retry fallbacks.
   - **`expanse-kv`'s target winning regimes:**
     1. Multi-core read-heavy and mixed workloads (e.g., 100% read and 95/5 read/write, skewed Zipfian keys) on a single shared process without cluster-slot routing overhead.
     2. Prefix-heavy structured keyspaces (e.g., `org:user:session:*`) on memory density and prefix-accelerated `SCAN` / `ZRANGE` latency.
     3. Sparse large bitmaps (`SETBIT`/`BITCOUNT` over 64-bit offsets).
2. **CI lower bound clears the floor (not point estimate):** Every comparative claim reports paired per-round ratios and a **BCa-bootstrap 95% confidence interval** using the identical statistic; a gate passes iff the CI bound clears the pre-registered floor.
3. **Dense non-monotonic memory sweep:** Because radix-trie bytes/key on random keys oscillates as a non-monotonic sawtooth in $N$, memory is never gated at a single $N$. Sweeps sample $N$ densely from $10^3$ past $10^6$ (up to $10^7$), reporting the full envelope `(min, max, N_min, N_max)` across four key shapes:
   - Prefix-heavy string keys (`org:user:session:*`)
   - Uniform random string keys
   - Hash field shapes (`HSET` with realistic field cardinality)
   - Sorted-set member shapes (`ZADD` with composite score + member keys)
4. **Scaling invariance sweeps:** Latency claims are evaluated across at least 4 orders of magnitude ($N \in \{10^3, 10^4, 10^5, 10^6, 10^7\}$) rather than a single population point.
5. **Preconditions & dynamic provenance capture:** Every gate specifies exact operating preconditions (core count, key/value size, distribution, pipeline depth, verified idle host load). The harness dynamically captures CPU model, kernel, start/end load averages, `expanse-trie` version/SHA, and `harness_sha` into JSON artifacts—no hardcoded environment constants.
6. **Phase-local metric decomposition:** Early phases gate only the local sub-metrics they deliver (parser throughput, local engine correctness, memory envelope); end-to-end networked QPS and p99 latency are gated only in Phase 3 once the full server exists.
7. **Numeric tagging:** Every number in this PRD and its reports is tagged `(target)`, `(projected)`, or `(measured: <hardware>, <commit>)`.
8. **Disclosed harness asymmetries in `scripts/bench_comparative.sh` (issue #146):**
   - **Dragonfly seccomp:** the Dragonfly container runs with `--security-opt seccomp=unconfined` so it can use `io_uring`, which Docker's default seccomp profile blocks. The Valkey containers and the `expanse-kv` host process run without this relaxation and do not use `io_uring`.
   - **`SCAN` workload scope:** the `prefix_scan` cell times a full cursor sweep (`SCAN` from cursor `0` until the server returns `0`, `MATCH org:0000:* COUNT 100`), one connection per port with all ports swept concurrently, reporting the slowest port. It measures sweep throughput, not single-call or cursor-seek latency.
   - **RSS sources:** `expanse-kv` RSS is `VmRSS` read from `/proc/<pid>/status`; Valkey and Dragonfly RSS is each server's self-reported `used_memory_rss` from `INFO memory`, summed across Valkey shards. The two sources have not been cross-checked on a common process, so cross-engine memory ratios carry this accounting difference.

---

## 7. Phased Implementation Plan & Go/No-Go Gates

> **Ordering & Dependencies Only:** No calendar durations. Each phase ships only when its gate clears.

### Phase 0 — Workspace Scaffolding, Upstream API Audit & Empirical Scaling Curve *(Implemented & Measured)*
- **Artifacts:** [`results/phase0/upstream_api_audit.md`](../results/phase0/upstream_api_audit.md), [`results/phase0/scaling_curve.md`](../results/phase0/scaling_curve.md).
- **Deliverables:**
  1. Initialize the canonical Cargo workspace (`Cargo.toml` and all five crates) and CI pipeline. *(Done.)*
  2. **Upstream `expanse-trie` API audit:** Confirm on the public crate that `SyncExpanseOrderedBytesMap` provides exact byte-lexicographical forward iteration and verify reverse iteration / predecessor semantics (`prev_at_or_before`, `prev_before`, optimistic vs mutex-locked path) required for `ZRANGE REV`, `SCAN`, and the TTL index. File/land any missing upstream cursor primitive before Phase 2. *(Done.)*
  3. **Empirical thread-count scaling curve (before fixing QPS floors):** Measure `SyncExpanseOrderedBytesMap` on the public crate across $T \in \{1, 2, 4, 8, 16\}$ threads for both **100% read** and **95/5 read/write** mixes, recording throughput, p99 latency, and OCC fallback rates (`occ-stats`) for $P \in \{1, 4, 8, 16, 32\}$ shards. *(Done.)*
  4. Select shard count $P$ and partitioning policy (hash-sharded with $P$-way merge `SCAN` vs range-sharded) from the measured curve, and lock Phase 3's QPS/latency floors from this data. *(Initially locked at $P = 1$ in Phase 0; upgraded to $P = 16$ hash-sharded with stateless $P$-way merge `SCAN` and optimistic SeqLock inline value slab in `#50`/`#51` based on core-isolated comparative measurements.)*
- **Gate:** `cargo test --workspace` green; `expanse-kv-core` compiles under `--no-default-features` (`no_std` + `alloc`); Phase 0 scaling curve and upstream cursor audit report committed.

### Phase 1 — `expanse-kv-core` Wire Protocol & Key Codecs *(Implemented & Measured)*
- **Artifacts:** [`results/phase1/resp_gate.md`](../results/phase1/resp_gate.md).
- **Deliverables:** Zero-copy RESP2/RESP3 streaming parser/encoder, composite key prefix codecs, IEEE-754 order-preserving float codec.
- **Gate (local sub-metrics only):**
  - 0 panics / 0 UB across $10^7$ `cargo-fuzz` inputs on the RESP parser `(target)`.
  - `proptest` verifies strict total ordering of encoded `f64` scores including `-0.0`, `+0.0`, subnormals, and `-inf`/`+inf`.
  - Local parser throughput $\ge 2.0\text{ GB/s}$ per core on pipelined `GET`/`SET` frames `(target)`.

### Phase 2 — In-Memory Engine (`expanse-kv-engine`), Concurrency & Memory Envelope *(Implemented & Measured)*
- **Artifacts:** [`results/phase2/differential_gate.md`](../results/phase2/differential_gate.md), [`results/phase2/reclaim_memory_gates.md`](../results/phase2/reclaim_memory_gates.md).
- **Deliverables:** String, Hash, ZSet, Bitmap, and TTL operations backed by $P$ shards of `SyncExpanseOrderedBytesMap` + `SyncExpanseSet` + in-memory value slab; key-bookmark `SCAN` cursors (numeric `u64 < 2^63` wire IDs via a bounded cursor table, with legacy `1:<hex>` input compatibility); `volatile-ttl` and sampled LRU eviction.
- **Gate (local sub-metrics only):**
  - Differential model test: $10^6$ randomized mixed operations match a reference `BTreeMap` model with 0 divergences `(target)`.
  - **Relative stalled-reader reclamation gate:** Under 1 stalled `SCAN` cursor + concurrent mutation sweeps across $10^5, 10^6, 10^7$ mutations on a fixed live keyspace, uncollected garbage stays $\le 5\%$ of live dataset bytes and shows zero upward drift across mutation counts `(target)`.
  - **Dense memory envelope sweep:** Sweep $N$ densely from $10^3$ to $10^7$ (past $10^6$) across all four shapes (prefix-heavy strings `org:user:session:*`, uniform random strings, Hash fields, Sorted-Set members), reporting `(min, max, N_min, N_max)` bytes/key against Valkey 8.x and Dragonfly. Worst-case bytes/key on prefix-heavy strings and Sorted-Set members must beat Valkey 8.x across $N \ge 10^5$ `(target, BCa 95% CI upper bound)`.

### Phase 3 — Network Server (`expanse-kv-server`) & Equal-Core End-to-End Gates *(Implemented & Measured)*
- **Artifacts:** [`results/phase3/compat_tcl.md`](../results/phase3/compat_tcl.md), [`results/phase3/e2e_bench.md`](../results/phase3/e2e_bench.md), [`results/phase3/e2e_comparative.md`](../results/phase3/e2e_comparative.md), [`results/phase3/fair_comparative.md`](../results/phase3/fair_comparative.md).
- **Deliverables:** Async TCP + `rustls` server, pipelining, `MULTI`/`EXEC`, Prometheus metrics, Redis/Valkey Tcl test suite adapter.
- **Gate (equal-core end-to-end metrics):**
  - $\ge 98\%$ pass rate on the scoped Redis/Valkey Tcl command suite (Strings, Hashes, ZSets, Expiry, Protocol) `(target)`.
  - **Equal-core throughput & latency gate (16-core idle host, $N = 10^6$ and $N = 5 \times 10^6$ prefix-structured keys, pipeline=16, 100% read and 95/5 read/write):**
    - Measured side-by-side against **16-shard Valkey 8.x (1 shard/core)** and **16-core Dragonfly** on the same host and client driver (plus the reusable 8-physical-core CCD-isolated comparative suite in [`scripts/bench_comparative.sh`](../scripts/bench_comparative.sh)).
    - Clears the QPS and p99 latency floors locked from the Phase 0 scaling curve `(target, BCa 95% CI lower bound)`, with explicit disclosure of any write-heavy cell where 16-shard Valkey or Dragonfly wins.

### Phase 4 — Persistence (`expanse-kv-persist`) & Operational Hardening *(Implemented & Measured)*
- **Artifacts:** [`results/phase4/persist_gate.md`](../results/phase4/persist_gate.md), [`results/phase4/aof_order_bench.md`](../results/phase4/aof_order_bench.md), [`results/phase4/pr103_105_106_bench.md`](../results/phase4/pr103_105_106_bench.md), [`results/phase4/pr105_optd_combo_bench.md`](../results/phase4/pr105_optd_combo_bench.md).
- **Deliverables:** AOF writer/replayer, background AOF rewrite (`BGREWRITEAOF`), CRC64 binary snapshot save/load (`SAVE`/`BGSAVE` + startup load), graceful `SIGINT`/`SIGTERM` shutdown, crash-recovery fault injection.
- **Gate:**
  - Local AOF replay of $10^6$ commands completes with 100% state checksum match and zero data loss under `fsync=always` across simulated `SIGKILL` fault injection `(target)`.
  - `cargo deny` / `cargo audit` clean; zero `unsafe` in `expanse-kv-core` and `expanse-kv-persist`.

---

## 8. Risks & Mitigations

| Risk | Severity | Mitigation |
| :--- | :---: | :--- |
| Writer-mutex serialization and reader fallback spikes on `SyncExpanseOrderedBytesMap` under write-heavy mixes | High | Measure the exact fallback curve in Phase 0 (`occ-stats`) and size shard count $P$ empirically before locking Phase 3 throughput floors. |
| Cross-shard `SCAN` merge overhead when $P$ is large | Medium | Quantify $P$-way merge cost in Phase 0; evaluate range partitioning vs hash partitioning for prefix-heavy `org:user:session:*` workloads. *Status:* key-to-shard routing is a seam (`ShardRouting`, server flag `--shard-routing hash \| hash-legacy \| range-prefix`, default `hash`); `range-prefix` routes by the top $\log_2 P$ bits of the first 8 key bytes (order-preserving, no persisted state) and `hash-legacy` is the pre-`fmix64` hash. Neither alternative has a performance measurement; any throughput or `SCAN` effect is `(target)`. Keys sharing their leading byte share a `range-prefix` shard, so common ASCII key shapes concentrate on one shard. |
| Reverse iteration (`ZRANGE REV`) on `SyncExpanseOrderedBytesMap` requiring mutex fallback or missing optimistic cursor support | Medium | Audit `SyncExpanseOrderedBytesMap` reverse/predecessor paths in Phase 0; land optimistic reverse cursor support upstream in `orieg/expanse` if needed before Phase 2. |
| Non-monotonic memory sawtooth on uniform random keys surprising capacity planners | Medium | Gate on the full dense sweep envelope (`min`, `max`, `N_min`, `N_max`) past $10^6$ across all four key shapes rather than a single $N$. |
