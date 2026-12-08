# Ultraverse Agent Guide (`AGENTS.md`)

Guide for coding agents and contributors working on **Ultraverse** (`ultraverse-sigmod`), a MySQL-based selective retroactive operation (rollback / prepend / selective parallel replay) engine.

---

## 1. Project Overview & Architecture

Ultraverse replays only the transactions affected by a retroactive change (rolling back bad transactions and/or prepending corrective SQL) instead of re-executing an entire history from a checkpoint.

### End-to-End Pipeline

```text
MySQL ROW/FULL Binlog (+ BLACKHOLE procedure hints from procpatcher)
        │
        ▼
  1. statelogd             Parses binlogs into `<name>.ultstatelog`
        │
        ▼
  2. db_state_change       Builds key/column/table indices & GID offset index
     make_cluster          (`<name>.ultcluster`, `.ultindex`, `.ultcolumns`, `.ulttables`)
        │
        ▼
  3. db_state_change       [One-time, scenario-independent] Extracts per-GID
     prepare-common        normalized column RW & key-range summary (`<name>.ultprepcommon`)
        │
        ▼
  4. db_state_change       [Per-scenario] Overlaps checkpoint `LOAD BACKUP` concurrently
     prepare-unique:       with fast in-memory `prepare-unique` (`.ultreplayplan`),
     <rollback/prepend>:   then runs multi-threaded `RowGraph` replay on an intermediate DB
     replay                and merges changed rows back via `replaceQueries`.
```

Legacy single-step `db_state_change <cfg> rollback=...` / `prepend=...` followed by `replay` remains fully supported.

---

## 2. Repository Structure

| Path | Role |
|---|---|
| `src/` | Core C++20 engine (`libultraverse.so`) and CLI binaries (`statelogd`, `db_state_change`, `state_log_viewer`) |
| `src/config/` | JSON configuration loader (`UltraverseConfig.hpp/.cpp`) |
| `src/mariadb/binlog/` | MySQL 8.x/9.x binary log reader (`MySQLBinaryLogReaderV2`, `libbinlogevents`) |
| `src/mariadb/state/` | `StateItem`, `StateRange`, `StateHash`, `WhereClauseBuilder` |
| `src/mariadb/state/new/` | `Transaction`, `Query`, `StateChanger` (`.cpp`, `.prepare.cpp`, `.replay.cpp`, `.sqlload.cpp`), `ProcMatcher`, `StateLogReader`/`Writer`, `GIDIndexReader`/`Writer`, `PrepareCommonSummary.hpp`, `StateChangeReplayPlan.hpp` |
| `src/mariadb/state/new/analysis/` | `TaintAnalyzer` (column-level RW taint & FK relatedness) |
| `src/mariadb/state/new/cluster/` | `StateCluster` (row-level key clustering, transitive closure, prerequisite writers, `replaceQuery` generation), `StateRelationshipResolver` |
| `src/mariadb/state/new/graph/` | `RowGraph` (parallel dependency DAG + `O(1)` ready queue for multi-threaded replay) |
| `src/mariadb/state/new/proto/` | `ultraverse_state.proto` (Protobuf schemas for `.ultstatelog`, `.ultcluster`, `.ultprepcommon`, `.ultreplayplan`) |
| `parserlib/` | Go-based TiDB SQL parser shared library (`libultparser.so`) |
| `procpatcher/` | Go tool that rewrites MySQL stored procedures to emit BLACKHOLE hint logs for `statelogd` |
| `tests/` | Catch2 unit test suite (16 CTest targets) |
| `scripts/retail_demo/` | Retail loyalty retroactive operation benchmark (dunnhumby + e-Stat, S1/S2/S3 on a shared faulty DB) |
| `scripts/esperanza/` | Standalone / BenchBase workload harness (TPC-C, Epinions, Minishop, etc.) |

---

## 3. Build, Test & Toolchain Notes

### Critical Go Toolchain Guard
`parserlib` and `procpatcher` depend on a pinned TiDB parser version that panics under Go 1.26+. Always ensure **Go 1.25.6** is selected when building Go targets or invoking `procpatcher`:

```bash
PATH="/tmp/go/bin:$PATH" \
GOTOOLCHAIN=go1.25.6 \
GOCACHE=/tmp/go-build-cache \
GOMODCACHE=/tmp/go-mod-cache \
GOPATH=/tmp/go \
cmake --build build -j"$(nproc)"
```

### Running Unit Tests (CTest)
All 16 tests run in ~2 seconds and do not require a live MySQL server:

```bash
cd build && ctest --output-on-failure
```

### MySQL Requirements (Runtime)
- **MySQL 8.x+** (MariaDB is not supported).
- Required binlog settings:
  - `binlog_format = ROW`
  - `binlog_row_image = FULL`
  - `binlog_row_metadata = FULL`
  - `binlog_checksum = NONE`
  - `binlog_rows_query_log_events = ON`
  - `ha_blackhole` plugin enabled (for `procpatcher` stored procedure tracing)
- For local benchmarks, keep MySQL datadirs/sockets under `/tmp` (short socket path < 100 chars and AppArmor-compatible) and remember `/tmp` may be tmpfs-sized (purge raw binlogs after `statelogd` finishes).

---

## 4. Key Configuration & Semantics

### `ultraverse.json` Important Fields
- **`keyColumns`**: List of clustering key groups. Entries in the array are OR'd; columns joined with `+` form a composite AND group (e.g., `"price.store_id+price.product_id"`).
- **`columnAliases`**: Maps **`alias_column -> [canonical_key_column]`** (always alias on the left, canonical key in `keyColumns` on the right).
  - `statelogd` automatically includes `columnAliases` source columns in `_keyColumns` passed to `ProcMatcher::trace()`.
- **`stateChange.disableRowPruning`** (`bool`, default `false`): Column-only replay mode (`true` disables row-level pruning).
- **`stateChange.transitiveRowSelection`** (`bool`, default `false`): Enables **Ultraverse multi-hop transitive row selection** (fixed-point propagation across post-target transactions + read-from prerequisite writer reconstruction via `collectPrerequisiteWriters()`).
- **`stateChange.rangeComparisonMethod`**: `"eqonly"` (fast point equality) or `"intersect"`.

### GID Indexing
- **GIDs are 0-based** (`0, 1, 2, ...`). Never treat `gid == 0` as an unset sentinel (use explicit `bool` or `nullptr` checks).

---

## 5. Core Engine Implementation Notes

### `StateCluster` (`src/mariadb/state/new/cluster/StateCluster.{hpp,cpp}`)
- **O(1) Point-Range Indexing**: Single-point ranges are indexed in `unordered_map<StateRange, unordered_set<gid_t>>` (`pendingReadPoints`/`pendingWritePoints` during `insert`/`merge`, and `nonPointRead`/`nonPointWrite` side lists during lookup/indexing). Avoid linear scans over `cluster.read`/`cluster.write` for point ranges.
- **Target GID Fast Lookup**: `_targetGidIndex` maps `column -> unordered_set<gid_t>` for `O(1)` `shouldReplay(gid)` checks, intersected across composite key groups.
- **Transitive Row Selection**:
  - `extractMutatedKeyRanges()` collects both written key items and `WHERE` key items on written tables (crucial for `UPDATE`/`DELETE` statements mutating non-key columns).
  - `collectPrerequisiteWriters()` / `collectPrerequisiteWritersFromRanges()` reconstruct intermediate DB state for selected transactions without widening `replaceQuery` target ranges.
- **`generateReplaceQuery()`**:
  - Projects both `foreignKeys` and `columnAliases`.
  - Compacts pure equality predicates into `col IN (...)` and parenthesizes per-column predicates before joining composite groups with `AND`.

### Split & Concurrent Prepare (`StateChanger.prepare.cpp`, `StateChanger.replay.cpp`)
- **`prepare-common`**: Single pass over `.ultstatelog` reading PK/FK metadata directly from the live DB (no `LOAD BACKUP`). Writes interned per-GID column RW IDs and normalized read/mutated key ranges to `<name>.ultprepcommon`.
- **`prepare-unique`**: Loads `.ultcluster` and `.ultprepcommon` into memory; precomputes column-relatedness adjacency for `O(1)` column taint checks; only seeks `.ultstatelog` via `.ultindex` for the actual rollback target GID(s); generates `.ultreplayplan`.
- **`prepare-unique:<rollback/prepend>:replay`** (`StateChanger::prepareUniqueAndReplay()`):
  - Fetches PK/FK/AUTO_INCREMENT metadata from `_plan.dbName()` once before parallel launch (no data race on `_context`).
  - Runs `loadBackup(_intermediateDBName, backupFile)` on a background thread concurrently with `runPrepareUniqueCore()` on the main thread, hiding `prepare-unique` latency completely behind `LOAD BACKUP`.
  - Immediately executes `executeReplayLoaded()` on the loaded intermediate DB.

### `RowGraph` (`src/mariadb/state/new/graph/RowGraph.{hpp,cpp}`)
- **O(1) Ready Queue**: Uses `pendingDeps` and `_readyQueue` (`entrypoint()` / `waitForEntrypoint()` / `finalizeNode()` / `isFinalized()`), eliminating `O(N * V)` vertex scans.
- **Parallelism & Soundness**:
  - Promotes resolved read-keys on written tables (including tables identified via `query->writeColumns()` when `writeSet` is empty, e.g., `UPDATE coupons SET disc_amount = 50 WHERE coupon_upc = X`) to write keys so `W->R` / `W->W` edges are always emitted without false global wildcards.
  - Tracks unkeyed read-only tables per table (`_unkeyedTableHolders`) and serializes `AUTO_INCREMENT` inserts per table (`_lastAutoIncrementNode`).
- **Replay Session Optimization**: Sets `COMMIT; SET sql_log_bin=0; USE <intermediateDB>; SET autocommit=0;` on intermediate DB worker connections, then restores `COMMIT; SET sql_log_bin=1;` before applying `replaceQueries` to the target DB. GC threads use an interruptible `std::condition_variable`.

### `statelogd` & `ProcMatcher`
- `statelogd` finalizes non-empty `COMMIT` QueryEvents so BLACKHOLE-only stored procedure calls are preserved.
- Non-negative JSON hint integers `<= INT64_MAX` are normalized to `en_column_data_int` (`int64_t`) to match SQL literal parsing.
- `ProcMatcher::trace()` records `UPDATE` `WHERE` key columns in `writeSet` as well as `readSet` so parallel replay preserves `W->R`/`W->W` ordering across statements on the same row.

---

## 6. Retail Loyalty Experiment (`scripts/retail_demo`)

Self-contained benchmark validating 6-hop retroactive propagation across 8 derived/master tables (`price`, `coupons`, `basket_line`, `basket_total`, `points_ledger`, `member_tier`, `tier_coupon`, `manufacturer_claim`) using dunnhumby *The Complete Journey* + Japan e-Stat rice prices (attribution: 「小売物価統計調査(動向編)」(総務省統計局) を加工して作成).

- **Combined Faulty DB**: All 3 scenarios (`S1` price error, `S2` coupon discount error, `S3` fraudulent duplicate coupon redemption) coexist in a single faulty post-checkpoint history. `statelogd`, `make_cluster`, and `prepare-common` run **once** and are reused across `S1`, `S2`, and `S3`.
- **Quick 100-household check (with independent Python oracle)**:
  ```bash
  scripts/retail_demo/.venv/bin/python scripts/retail_demo/run.py \
      --data-dir scripts/retail_demo/data \
      --output /tmp/retail_100hh \
      --threads 8 --modes ultraverse
  ```
- **Full 2,467-household run**:
  ```bash
  scripts/retail_demo/.venv/bin/python scripts/retail_demo/run.py \
      --data-dir scripts/retail_demo/data_full \
      --output scripts/retail_demo/runs/exp_full \
      --threads 8 --modes ultraverse --skip-oracle
  ```
- **Never commit** `scripts/retail_demo/data*`, `scripts/retail_demo/runs/`, or `scripts/retail_demo/.venv/` (all gitignored; dunnhumby raw data must not be redistributed).

---

## 7. Coding & Verification Conventions

1. **Bit-Exact Verification**: Never weaken row-for-row comparison assertions. Any mismatch in replay indicates a real dependency, ordering, or `replaceQuery` bug.
2. **After C++ Changes**: Always rebuild with the Go 1.25.6 env vars and verify `ctest --output-on-failure` passes 16/16.
3. **New Features**: Add targeted Catch2 tests in `tests/` (e.g., `statecluster-test.cpp`, `rowgraph-test.cpp`, `statechanger-test.cpp`).
4. **Protobuf Changes**: Editing `src/mariadb/state/new/proto/ultraverse_state.proto` automatically triggers `protoc` via CMake (`ultraverse_state_proto`); keep `scripts/retail_demo/run.py` in sync (it compiles the proto at runtime).
