# Native marketDataGen Retroactive-Operation Demo

This demo reads the observed prices and quantities in `marketDataGen/simulation.duckdb`, converts them into a MySQL settlement workload, and uses **locally built Ultraverse** to remove an incorrect historical price change and recompute the affected settlements. It uses `build/src` and an isolated `/usr/sbin/mysqld` instance, leaving the existing MySQL service untouched.

The standard command includes **data conversion, MySQL schema/procedure creation, data loading, CALL generation, execution, dependency analysis, replay, and verification**. It does not require a separately prepared MySQL dataset.

This is a fixed-observed-quantity settlement experiment. It does not port or replay the Python simulator's production, demand, allocation, weather, or market-clearing logic.

## Files and responsibilities

| File | Responsibility |
|---|---|
| `run.py` | End-to-end runner: manages the isolated server, reads DuckDB, converts and loads inputs, constructs CALLs, invokes native tools, compares results, and shuts down the server. |
| `schema.sql` | Defines the five InnoDB business tables, decimal types, primary keys, and foreign keys. |
| `procedures.sql` | Defines the six stored procedures that expose database read/write dependencies and perform settlement calculations. |
| `build_report.py` | Generates the English PDF from archived measurements; does not start MySQL or rerun the experiment. |
| `results/README.md` | Describes the measured experiment, timing boundaries, corrections, and limitations. |
| `results/*.json` | Archived measured results, selected CALLs, before/after values, and provenance. |
| `results/ctest.txt`, `results/gc-test.txt` | Native regression-test evidence. |

The executable workflow remains in `run.py`; it has not been split into independently executable stage scripts. Its main stages are:

| Function | Inputs and work | Main outputs |
|---|---|---|
| `start()` | Initializes or reopens the run's own MySQL data directory; chooses a free port; enables ROW binlogging, FULL metadata/image, and rows-query logging. | `server.json`, socket, server logs, `mysql-restore` adapter. |
| `load()` | Loads schema and patched procedures, reads DuckDB, assigns IDs, converts numeric inputs, inserts all business rows, and constructs the CALL sequence. | `input.json`, `scenario.sql`, `procdef/`, patched procedures, `initial.sql`. |
| `workload()` | Executes one CALL per committed transaction and isolates the workload's binary-log file. | `workload.index`, workload binlog, `latest.sql`. |
| `analyze()` | Runs `statelogd`, decodes the protobuf state log, checks CALL count/order and essential column reads, then runs `make_cluster`. | `transactions.jsonl`, `.ultstatelog`, `.ultcluster`, `.ultcolumns`, `.ulttables`, `.ultindex`. |
| `replay()` | Builds or reuses the corrected full-replay oracle; restores the same corrupted snapshot before each selective mode; prepares and executes replay. | Mode-specific plans, selected GIDs, reports, `results.json`, correction examples. |
| `verify_math()` / `compare()` | Checks decimal arithmetic and compares the complete PK set and every column of every business table. | `*-diff.json`; assertion failure on any mismatch. |
| `load_saved_workload()` | Restores the saved workload description and corrupted source state during `--resume`. | Reusable experiment state without rerunning initial CALL generation. |
| `close()` | Shuts down the experiment server and records measured process durations. | `timings.json`; stopped isolated server. |

## Requirements and execution

Required programs: built Ultraverse binaries, MySQL 8.4 server/client, `mysqldump`, `protoc`, `go`, and `uv`. Python packages are pinned in `run.py`'s inline metadata: DuckDB 1.4.3, PyMySQL 1.1.2 with RSA support, and protobuf 6.33.5. The runner sets `GOTOOLCHAIN=go1.25.6` when invoking `procpatcher`.

Run from the repository root:

```bash
cmake --build build -j4
ctest --test-dir build --output-on-failure --timeout 120 -j2

# Two steps: 305 original CALL transactions.
uv run scripts/market_demo/run.py --steps 2 --output /tmp/market-demo-small

# Move one independent CALL before the target to exercise pre-replay.
uv run scripts/market_demo/run.py --steps 2 --threads 1 --prefix-call \
  --output /tmp/market-demo-prefix

# All 1,000 steps: 163,007 original CALL transactions.
uv run scripts/market_demo/run.py --steps 0 --output /tmp/market-demo-full
```

`--steps N` selects records with `step < N`; `--steps 0` selects all records. Use `--dataset PATH` to select another compatible DuckDB file. `--threads` sets replay workers and defaults to four. The full replay baseline is sequential even though its report also contains the configured thread count.

The output directory must be new. The runner creates a private data directory, socket, and free TCP port, then shuts down its server on completion or an exception. Logs and data files remain available for inspection. Keep the output path short because Unix-domain sockets have a path-length limit.

### Resume a stopped experiment

If full replay has completed but a later stage was interrupted, use:

```bash
uv run scripts/market_demo/run.py --resume --output /tmp/market-demo-full
```

This restarts the run's own server, reuses the saved input/statelog and completed oracle database, restores the corrupted source snapshot, and repeats clustering, selective replay, and all comparisons. It requires the original run directory and preserved MySQL data directory. Back up diagnostic logs first: successful stage logs overwrite earlier files. `reused_completed_full_replay` records this reuse, and the original measured baseline duration is retained rather than replaced with zero.

## Dataset conversion and schema

The DuckDB file is opened read-only and its SHA-256 is checked. The runner does not run `marketDataGen/demo.py`, which can regenerate the source database. Graph CSV exports describe a different dataset and are not used.

Markets are sorted by `(step, market_id, rice_type)`. Each unique tuple receives a `segment_id`, starting at 1. Producer and consumer records are separately sorted by the same tuple and their agent ID, then receive independent `trade_id` sequences starting at 1. In the supplied dataset, segment 1 is `(0, M1, high)`.

| Source / destination | Conversion and purpose |
|---|---|
| `market_state` -> `market` | Observed price, traded volume, market, rice type, and step. |
| `producer_state` -> `producer_settlement` | Fixed sold quantity = production x observed market traded volume / total market supply; zero when supply is zero. |
| `consumer_state` -> `consumer_settlement` | Fixed purchased quantity from `actual_quantity`. |
| `revenue` | One row per segment, containing producer and consumer settlement sums; outputs initially NULL. |
| `volume_stats` | Independent observed-volume report; calculated output initially NULL. |

Prices and quantities use `DECIMAL(20,6)`, individual amounts use `DECIMAL(26,6)`, and revenue sums use `DECIMAL(30,6)`. Python converts floating-point inputs through `Decimal(str(value))` and rounds to six fractional digits using `ROUND_HALF_UP`. Producer quantities are calculated in Decimal before rounding. MySQL computes each amount with `ROUND(quantity * price, 6)`.

This explicit decimal model does not claim bit-for-bit equality with the original DOUBLE monetary outputs. The original Python `revenue` and `expenditure` values are not supplied as replay results; MySQL computes new amounts from stored quantities and prices.

Both settlement tables and `revenue` reference `market(segment_id)`. The configured clustering key is `market.segment_id`; the FK resolver connects the dependent tables to that key. `volume_stats` has a primary key but deliberately has no configured clustering key or FK to `market`.

## How the CALL workload is constructed

All input rows and NULL output rows are loaded before taking `initial.sql`. This is the common starting backup for every replay. The runner then generates the following ordered CALL sequence. Counts and GID ranges below refer to the supplied full dataset without `--prefix-call`.

| Procedure | Arguments and computation | CALLs | GIDs |
|---|---|---:|---|
| `SetMarketPrice` | `(1, original_price + 10)` updates the target segment's price incorrectly. This is the historical transaction removed by rollback. | 1 | 0 |
| `SettleProducer` | `(trade_id, segment_id)` reads the segment price and updates `amount = ROUND(quantity * price, 6)`. | 51,006 | 1-51,006 |
| `SettleConsumer` | `(trade_id, segment_id)` performs the same calculation for consumer expenditure. | 100,000 | 51,007-151,006 |
| `RefreshRevenue` | `(segment_id)` sums both settlement tables' amounts and updates the segment's two totals. | 4,000 | 151,007-155,006 |
| `RefreshVolumeStats` | `(segment_id)` computes `doubled_volume = observed_volume * 2` in an independent reporting table. | 4,000 | 155,007-159,006 |
| `CopyMarketVolume` | `(segment_id)` updates `market.volume_copy = market.volume`, an independent-column write on a keyed row. | 4,000 | 159,007-163,006 |
| **Total** | One CALL per transaction. | **163,007** | **0-163,006** |

The final two procedures are deliberate dependency controls: one measures column-based exclusion, and the other checks preservation of independent columns during whole-row replacement. Doubling the observed volume is a test/reporting calculation, not a new market-clearing model.

Each generated statement is wrapped as follows:

```sql
START TRANSACTION;
CALL SettleProducer(1, 1);
COMMIT;
```

The procedure reads its price from MySQL:

```sql
SELECT price INTO v_price FROM market WHERE segment_id = p_segment;
UPDATE producer_settlement
SET amount = ROUND(quantity * v_price, 6)
WHERE trade_id = p_trade AND segment_id = p_segment;
```

Only identifiers are passed to settlement CALLs; precomputed money is not passed in. As a result, changing the historical price changes the value read during replay and recomputes the dependent amount. `RefreshRevenue` then reads the recomputed amounts, establishing a transitive dependency.

For this dataset, the injected CALL is `SetMarketPrice(1, 128.480634)`. Removing it restores the initial price of `118.480634`. The default combined plan selects 8 producer settlements, 27 consumer settlements, `RefreshRevenue(1)`, and `CopyMarketVolume(1)`.

`procpatcher` adds an INSERT into the BLACKHOLE procedure-hint table. The runner saves unpatched procedure definitions under `procdef/` for `statelogd`. It checks the restored CALL count/order, verifies `market.price` in settlement read columns, and verifies both amount columns in the revenue CALL's reads. Reconstructed numeric argument text can differ from `scenario.sql` because of JSON/DOUBLE conversion; MySQL's declared DECIMAL parameters enforce the six-digit scale used by this workload.

```mermaid
flowchart LR
    P[Remove market.price change] --> S[Same-segment producer and consumer settlements]
    S --> R[Same-segment revenue sum]
    P -. Whole-row reconstruction .-> V[Same-segment volume_copy]
    X[Same settlement columns in other segments] --> RS[Skipped by row analysis]
    Y[Independent volume_stats columns] --> CS[Skipped by column analysis]
```

## Comparison modes and correctness checks

All modes use the same initial backup and statelog. Before each selective execution, the original demo DB is restored to the same corrupted final snapshot, `latest.sql`.

| Mode | Execution |
|---|---|
| `full` | `full-replay:rollback=<gid>` executes all CALLs except the erroneous one, sequentially. The resulting intermediate DB is the oracle. |
| `column` | `stateChange.disableRowPruning=true` disables row pruning of column-related candidates. |
| `combined` | Default planner: column analysis, row clustering, and the existing reconstruction fallback. |

The `column` mode is an ablation, not a new strictly column-only planner: it retains the existing row-reconstruction fallback for column-unrelated candidates. Both selective modes apply the actual Ultraverse replace queries to the source demo DB. Full replay produces the oracle intermediate DB; the baseline timing does not include a manual database replacement or rename.

Verification fails the run on any of the following checks:

- The injected price change must actually change the source settlement results.
- Independent Decimal formulas must validate the oracle's amounts, sums, and volume outputs.
- The combined selected GID set must exactly match target-segment settlement, aggregation, and reconstruction CALLs.
- Executed GID counts must match the plan; pre-replay transactions are counted separately.
- The complete primary-key set and every column of all five business tables must match the oracle, including NULLs and missing/extra rows.
- The fixture must satisfy `combined < column < full`, with a positive measured column-exclusion count.

Counts refer to CALL transactions/GIDs, not the number of SQL statements inside procedures. Selected transactions can produce unchanged values: in the measured target segment, 27 consumer CALLs are replayed but only five consumer amounts change. The selection is conservative, not a minimal value-change set.

| `selectionCounts` field | Meaning |
|---|---|
| `columnUnrelatedNoKeySkipped` | Column-unrelated candidate without a recognized cluster-key item; skipped. |
| `columnRelatedRowSkipped` | Column-related candidate in an unrelated row cluster; skipped. |
| `columnRelatedRowSelected` | Related columns and rows; selected. |
| `columnUnrelatedReconstructionSelected` | Column-unrelated candidate retained for row reconstruction. |
| `columnUnrelatedRowSkipped` | Column-unrelated candidate with key items outside the target cluster; skipped. |
| `columnRelatedNoKeySelected` | Column-related candidate without a recognized cluster-key item; retained conservatively. |
| `rowPruningDisabledSelected` | Column-related candidate selected without row pruning in the ablation. |
| `target` | Rollback or prepend target transactions handled separately. |

## Results and timing interpretation

The full local experiment measured 163,006 CALLs for full replay, 159,006 for the row-pruning-disabled comparison, and **37 for combined analysis**. All 163,006 business rows across five tables matched the oracle. See [measured results](results/README.md) and [raw reports](results/full.json).

Use `timings_wall_seconds` and add `*-prepare` to `*-replay` when comparing selective operation times. Replay process duration includes backup loading, pre-replay, worker/GC waiting, and applying results. Do not present `executionTime` alone as total operation time.

Combined prepare + replay took 17.389 seconds, versus 403.913 seconds for the full sequential baseline. The column ablation took 890.505 seconds: replay-graph management outweighed its modest CALL reduction. Thus the experiment demonstrates substantial benefit from row refinement; it does not demonstrate a wall-time improvement from column pruning alone.

Initial statelog creation (8.472 seconds) and cluster/index construction (38.571 seconds) are reported separately. Including both increases combined processing cost to about 64.4 seconds, excluding initial workload generation. Comparison-only snapshot restores are also reported separately. These are single local measurements, not repeated-run latency statistics or a concurrency speedup study.

## Generated artifacts

| Artifact | Contents |
|---|---|
| `results.json` | Mode-specific counts, exclusion reasons, table comparisons, and process wall times. |
| `transactions.jsonl` | Actual GID, CALL text, and column read/write sets. |
| `column-selected.json`, `combined-selected.json` | Actual selected CALL/GID lists. |
| `*-prepare.json`, `*-replay.json`, `full.json` | Native Ultraverse reports. |
| `*-diff.json` | Full-table comparison counts and mismatch examples. |
| `scenario.sql` | Generated ordered transaction/CALL sequence. |
| `initial.sql`, `latest.sql` | Initial input/NULL-output backup and corrupted final snapshot. |
| `procdef/`, patched procedures, helper SQL | Procedure definitions and hint instrumentation. |
| `*.ult*`, `*.log`, binlogs | Plans, dependency/state data, and diagnostic logs. |
| `input.json` | Source checksum, selection, and input/CALL counts. |
| `correction-example.json` | Actual changes from corrupted state to corrected oracle. |

## Scope and implementation notes

- Observed quantities are fixed. Cross-market allocation, rice substitution, and global weather coupling in the original simulator are outside this experiment; segment independence here does not imply independence in that simulator.
- The independent `volume_stats` table has no recognized cluster key. Its exclusion measures the column-analysis branch, not row partitioning; it does not prove arbitrary same-row/different-column minimal replay.
- `CopyMarketVolume(1)` remains selected because the application stage replaces complete rows. Skipping it unconditionally could erase a valid independent-column result.
- The experiment exposed missing SELECT/aggregate reads and incorrectly classified UPDATE right-hand columns in `ProcMatcher`. The fix reuses the ordinary SQL DML column visitor. Procedure variables can still appear as conservative synthetic columns; conditional row-analysis limitations remain.
- Old statelogs are not repaired automatically by extractor fixes. Regenerate statelogs/clusters; even `--resume` validates essential price and aggregate reads.
- Long replay exposed extremely slow repeated incidence-list searches during graph GC. RowGraph now uses `setS` edges and `listS` vertices, removing duplicate dependencies while preserving vertex descriptors. A 1,500-node dense-graph regression verifies GC and surviving execution order.
- Hash-Jumper is not wired into the execution path and contributes nothing to these results.
- The binlog reader concatenates paths, so the runner uses relative index paths and entries from the run directory. The backup loader omits the configured port; the generated `mysql-restore` adapter supplies the isolated port explicitly.
- A no-op UPDATE CALL can lack an independent XID in this ROW-binlog/BLACKHOLE-hint path. Exact CALL-count checks detect omissions; the prefix fixture moves a CALL instead of duplicating it.
- GC thread shutdown can add approximately 10 seconds per replay phase, or around 20 seconds when both pre-replay and main replay run. Measured wall times include this overhead.

The full experiment was resumed after the GC fix using the already completed sequential oracle, which does not use RowGraph. This history and the measured artifacts are preserved in [provenance](results/provenance.json).

## English PDF report

The [detailed English report](../../output/pdf/ultraverse_market_demo_report.pdf) covers input conversion, all six procedure definitions, CALL ordering, dependency decisions, correctness checks, and runtime accounting.

Regenerate it from the repository root:

```bash
uv run scripts/market_demo/build_report.py
```

This reads the archived measurements and writes `output/pdf/ultraverse_market_demo_report.pdf`; it does not rerun the benchmark. ReportLab and pypdf are pinned in the script's inline metadata. The renderer uses the system Lato and DejaVu Sans Mono fonts (`fonts-lato` and `fonts-dejavu-core` on Debian/Ubuntu).
