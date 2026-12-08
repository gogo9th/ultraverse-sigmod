# Ultraverse Retail Loyalty Retroactive Operation Experiment (`scripts/retail_demo`)

Reproducible experiment suite and interactive web demo validating Ultraverse's 6-hop retroactive operations by combining [dunnhumby *The Complete Journey*](https://www.dunnhumby.com/source-files/) basket/coupon retail transactions with official monthly 5 kg retail rice prices across 84 Japanese cities (April 2024 – March 2025) from the Statistics Bureau of Japan's [e-Stat](https://www.e-stat.go.jp/en/stat-search/files?page=1&toukei=00200573) "Retail Price Survey (Trend Survey)" (小売物価統計調査[動向編]).

> **Source Attribution (e-Stat Terms of Use)**: 「小売物価統計調査(動向編)」(総務省統計局) を加工して作成 (Processed from the Retail Price Survey [Trend Survey], Statistics Bureau of Japan).  
> **No Redistribution of Raw Data**: Raw dunnhumby data and generated artifacts (`data*/`, `.venv/`, `runs/`, `web_state/`) are excluded via `.gitignore`.

## Files

- [`schema.sql`](schema.sql): 6 input tables (`products`, `price`, `bg_price`, `coupons`, `basket_input`, `coupon_presented`) + 6 derived tables (`basket_line`, `basket_total`, `points_ledger`, `member_tier`, `tier_coupon`, `manufacturer_claim`).
- [`procedures.sql`](procedures.sql): 7 stored procedures (`load_price`, `checkout`, `redeem_coupon`, `accrue_points`, `evaluate_tier`, `issue_tier_coupon`, `clear_claims`).
- [`fetch_data.py`](fetch_data.py): Downloads and parses e-Stat monthly Table 1 rice retail prices for 2024-04 – 2025-03 (`1001` Koshihikari 5 kg, `1002` Non-Koshihikari 5 kg) and verifies `completejourney_py`.
- [`prepare_dataset.py`](prepare_dataset.py): Builds the combined dunnhumby + e-Stat DuckDB dataset (`--households 120` by default; pass `--households 0` for all 2,467 active households).
- [`gen_workload.py`](gen_workload.py): Generates deterministic pre-checkpoint and post-checkpoint transaction histories for a single combined faulty DB containing all three scenarios (`S1`, `S2`, `S3`).
- [`oracle.py`](oracle.py): Pure-Python reference oracle independent of MySQL (integer JPY arithmetic and `FLOOR` tax/point calculation).
- [`dep_estimate.py`](dep_estimate.py): Formal transitive R/W dependency closure estimator over `.ultstatelog`.
- [`compare_states.py`](compare_states.py): Bit-exact row-by-row comparator across all 8 tracked tables, lineage aggregator, and 1-hop Direct SQL correction baseline.
- [`run.py`](run.py): End-to-end benchmark runner — launches an isolated MySQL 8.x instance, applies `procpatcher`, runs `statelogd` / `make_cluster` / `prepare-common` once on the combined faulty DB and reuses them across `S1`, `S2`, and `S3`, benchmarks `full-replay` vs. Ultraverse (`column_only`, `ultraverse`) with concurrent `LOAD BACKUP || prepare-unique`, and writes `report.json` & `report.md`.
- [`web_demo.py`](web_demo.py): Single-file interactive HTTP/HTTPS web demo server (EN / JA UI) for exploring the dataset, building/browsing the DB, and running `S1`–`S3` What-if analyses comparing `Ultraverse replay` and `full-replay`.

## Reproduction Steps

```bash
# 1. Create virtual environment (one-time)
python3 -m venv scripts/retail_demo/.venv
scripts/retail_demo/.venv/bin/pip install completejourney-py duckdb pyarrow pymysql protobuf xlrd pandas

# 2. Download and normalize e-Stat monthly rice prices
scripts/retail_demo/.venv/bin/python scripts/retail_demo/fetch_data.py

# 3. Generate combined dataset (e.g., 100 households; use --households 0 for all 2,467 households)
scripts/retail_demo/.venv/bin/python scripts/retail_demo/prepare_dataset.py --households 100

# 4. Run all 3 scenarios on the shared combined faulty DB and generate the report
scripts/retail_demo/.venv/bin/python scripts/retail_demo/run.py \
    --data-dir scripts/retail_demo/data \
    --output scripts/retail_demo/runs/exp_100hh \
    --threads 8
```

To launch the interactive web demo (after running `./install-webserver.sh` from the repository root):

```bash
# HTTP mode
scripts/retail_demo/.venv/bin/python scripts/retail_demo/web_demo.py --port 8080

# HTTPS mode
scripts/retail_demo/.venv/bin/python scripts/retail_demo/web_demo.py \
    --port 8443 --ssl-cert /path/to/cert.pem --ssl-priv /path/to/privkey.pem
```

## Scenarios & Replay Modes

All three faults (`S1`, `S2`, `S3`) coexist in a **single combined faulty DB**, allowing `statelogd`, `make_cluster`, and `prepare-common` to run **once** and be reused across all scenarios. Each scenario invokes `prepare-unique:<rollback/prepend>:replay` to overlap checkpoint loading (`LOAD BACKUP`) concurrently with `prepare-unique` before immediately executing `replay`.

- **S1 (Modify Specific Transaction — `rollback + prepend`)**: 2024-10-01 Store 367 Koshihikari price load omitted the October price update (retained the September price until a manual fix on Oct 15).
- **S2 (Add Specific Transaction — `prepend`)**: Manufacturer coupon discount misconfigured as 100 JPY instead of 50 JPY (`UPDATE coupons SET disc_amount = 50 WHERE coupon_upc = ...` prepended before `GID 0`).
- **S3 (Delete Specific Transaction — `rollback`)**: Fraudulent duplicate manufacturer coupon redemption on the same basket.
- **S4 (Applicability Boundary)**: Demand-response What-if scenarios alter customer input decisions themselves and therefore lie outside Ultraverse's retroactive operation scope.

Each scenario verifies Ultraverse's two selection modes bit-for-bit against `full-replay` (and the independent Python oracle when enabled):
1. `column_only`: Column-level pruning only (`disableRowPruning=true, transitiveRowSelection=false`).
2. `ultraverse`: Ultraverse multi-hop transitive row selection (`disableRowPruning=false, transitiveRowSelection=true`).
