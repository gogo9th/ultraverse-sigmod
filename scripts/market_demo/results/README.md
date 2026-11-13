# Native Local Measurements - 13 November 2026

The experiment used local `build/src` binaries and MySQL 8.4.13, without Docker. The source DuckDB checksum was unchanged after the run. A separate MySQL instance was created for the experiment and shut down cleanly; the existing MySQL service was preserved.

## Full dataset

Inputs: 4,000 market rows, 51,006 producer rows, and 100,000 consumer rows. The original workload contains 163,007 CALL transactions. One erroneous historical price change is removed.

| Mode | Executed replay CALLs | Operation wall time | Correctness |
|---|---:|---:|---|
| Full sequential replay | 163,006 | 403.913 s | Independent Decimal checks passed; oracle DB |
| Row-pruning-disabled column comparison | 159,006 | 890.505 s | All five business tables match |
| Default column + row analysis | **37** | **17.389 s** | **All columns of all 163,006 rows match** |

Selective operation times include prepare + replay. Full replay creates the oracle intermediate database; its time excludes any manual database replacement/rename. Both selective modes apply their actual replace queries to the source database.

Combined replay reduces the CALL count by **99.9773%**. Actual planner branch counts are:

- **4,000** column-unrelated `volume_stats` CALLs without recognized cluster-key items are excluded.
- **158,969** column-related CALLs in unrelated row clusters are additionally excluded.
- **36** column-and-row-related CALLs are selected: 8 producer settlements, 27 consumer settlements, and 1 revenue aggregation.
- **1** independent-column update is retained to reconstruct the complete target row.

The column comparison uses `disableRowPruning=true` and retains the existing reconstruction fallback. This is not a demonstration of minimal cell-level replay that also skips `CopyMarketVolume(1)`.

These are single local measurements. The column comparison still routes most CALLs through a replay graph, and was slower than full sequential replay despite executing fewer CALLs. Combined processing was approximately **23.2 times faster** at the reported operation boundary. Its 17.389 seconds includes backup loading, result application, and roughly 10 seconds of GC shutdown waiting. The internal replay-phase report is 0.207 seconds; that is not the end-to-end duration.

## Separate setup and comparison costs

| Work | Wall time |
|---|---:|
| Initial execution of 163,007 CALLs | 364.839 s |
| Statelog generation | 8.472 s |
| Cluster/index generation | 38.571 s |
| Corrupted snapshot restore before column comparison | 2.266 s |
| Corrupted snapshot restore before combined mode | 1.747 s |

Including statelog and cluster creation brings combined processing to **about 64.4 seconds**. Initial workload creation and the comparison-only snapshot restores are separate costs. No steady-state throughput, repeated-trial confidence interval, or parallel scaling claim is made.

For segment 1, the price changes from **128.480634 to 118.480634**. Producer and consumer settlement totals each change from **357.477064 to 329.653644**. See [actual value changes](full-correction.json), [the selected 37 CALLs](full-selected.json), and [the complete report data](full.json).

## Additional validation and fixes

- Two steps, 305 original CALLs: **304 -> 296 -> 37** replay CALLs; all tables match. [Small-run results](small.json)
- One independent prefix CALL moved before the target, with one replay worker: main replay counts are **304 -> 295 -> 37**; selective modes also execute **one pre-replay transaction**. Total executed counts are therefore **304 / 296 / 38**. All tables match. [Prefix-run results](prefix.json)
- Fixed missing SELECT INTO/aggregate input reads and UPDATE right-hand columns incorrectly classified as writes. [Actual state-log evidence before and after the fix](column-extraction-regression.json)
- Fixed extremely slow linked-list incidence searches during long replay GC. RowGraph uses `setS` adjacency and `listS` vertices. A 1,500-node dense-graph test verifies removal of 1,498 completed nodes and the ordering of surviving nodes. [GC regression](gc-test.txt), [pre-fix debugger stack](gc-before-fix-backtrace.txt)
- **All 16 CTest suites passed.** [CTest log](ctest.txt)

The initial full-data column comparison was interrupted by the GC performance problem. The completed sequential oracle was preserved. After fixing GC, `--resume` regenerated clustering and reran selective modes and all comparisons using the same frozen input/statelog. Full sequential replay does not use RowGraph. Failed and debugging attempts are excluded from successful-operation timings. [Provenance, paths, versions, and checksums](provenance.json) records this history.

Raw SQL, binlogs, statelog, replay plans, successful logs, and failed-attempt logs remain under `/tmp/uv-market-full-01`. See the [demo guide](../README.md) for reproduction. This is **settlement recomputation with observed quantities held fixed**, not replay of the entire Python market simulation.
