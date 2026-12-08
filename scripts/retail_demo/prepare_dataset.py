"""Build the combined dunnhumby The Complete Journey + e-Stat rice retail dataset
into DuckDB (data/retail_dataset.duckdb) and store_city.csv.

Follows Sections 2, 3, and 4 of Ultraverse_retail_experiment_plan.docx.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import csv
from datetime import date, timedelta
import json
from pathlib import Path
import random
import re
import statistics

from completejourney_py import get_data
import duckdb
import pandas as pd

HERE = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = HERE / "data"

RICE_KOSHIHIKARI_ID = 9001001
RICE_OTHER_ID = 9001002
RICE_MANUFACTURER_ID = 90001

FOOD_DEPARTMENTS = {
    "GROCERY",
    "PRODUCE",
    "MEAT",
    "MEAT-PCKGD",
    "DELI",
    "PASTRY",
    "SEAFOOD",
    "SEAFOOD-PCKGD",
    "SALAD BAR",
    "NUTRITION",
    "DAIRY",
    "CHEF SHOPPE",
    "FROZEN GROCERY",
    "MEAT-WHSE",
    "PROD-WHS SALES",
    "DAIRY DELI",
    "RICE",
}

HIGH_INCOME_BRACKETS = {
    "75-99K",
    "100-124K",
    "125-149K",
    "150-174K",
    "175-199K",
    "200-249K",
    "250K+",
}

START_DATE = date(2024, 4, 1)
END_DATE = date(2025, 3, 31)
USD_TO_JPY = 150


def parse_household_size(raw: object) -> int:
    if raw is None or pd.isna(raw):
        return 2
    s = str(raw).strip()
    m = re.search(r"\d+", s)
    if not m:
        return 2
    return max(1, min(6, int(m.group(0))))


def prefers_koshihikari(hh_id: int, income: object) -> bool:
    if income is not None and not pd.isna(income):
        val = str(income).strip()
        if val in HIGH_INCOME_BRACKETS:
            return True
        if val and val != "Unknown":
            return False
    return (hh_id % 2) == 0


def next_month_ym(ym: str) -> str:
    y, m = int(ym[:4]), int(ym[5:7])
    if m == 12:
        return f"{y + 1:04d}-01"
    return f"{y:04d}-{m + 1:02d}"


def month_last_day(ym: str) -> str:
    y, m = int(ym[:4]), int(ym[5:7])
    if m == 12:
        nxt = date(y + 1, 1, 1)
    else:
        nxt = date(y, m + 1, 1)
    return (nxt - timedelta(days=1)).isoformat()


def make_tier_coupon_upc(hh_id: int, ym: str, kind: int) -> int:
    # Deterministic unique BIGINT UPC: 99 + YYYYMM (6 digits) + hh_id (5 digits) + kind (1: rice, 2: food)
    ym_num = int(ym.replace("-", ""))
    return 99_000000_00000_0 + ym_num * 1_000_000 + hh_id * 10 + kind


def build_dataset(data_dir: Path, max_households: int = 120, seed: int = 20241001) -> Path:
    cities_csv = data_dir / "cities_estat.csv"
    rice_csv = data_dir / "rice_price_estat.csv"
    if not cities_csv.exists() or not rice_csv.exists():
        raise FileNotFoundError("Run fetch_data.py first to obtain e-Stat rice prices.")

    print("[dataset] loading e-Stat cities and rice prices...", flush=True)
    cities_df = pd.read_csv(cities_csv, dtype={"city_code": str})
    rice_df = pd.read_csv(rice_csv, dtype={"city_code": str, "item_code": str})

    print("[dataset] loading dunnhumby completejourney-py tables...", flush=True)
    cj = get_data()
    tx_df = cj["transactions"].copy()
    prod_df = cj["products"].copy()
    demo_df = cj["demographics"].copy()
    coupons_df = cj["coupons"].copy()
    redemp_df = cj["coupon_redemptions"].copy()

    # Normalize IDs to ints
    for col in ("household_id", "store_id", "basket_id", "product_id"):
        tx_df[col] = pd.to_numeric(tx_df[col], errors="coerce").dropna().astype("int64")
    tx_df["quantity"] = pd.to_numeric(tx_df["quantity"], errors="coerce").fillna(1).astype("int64")
    # Exclude dunnhumby fuel pump milli-gallon rows (quantity up to ~80,000) and zero/negative qty
    tx_df = tx_df[(tx_df["quantity"] > 0) & (tx_df["quantity"] <= 50)].copy()

    # Map timestamps cleanly to 2024-04-01 .. 2025-03-31 (365 days)
    ts = pd.to_datetime(tx_df["transaction_timestamp"])
    min_ts = ts.min()
    max_ts = ts.max()
    total_span_days = max(1, (max_ts - min_ts).days)
    day_offsets = ((ts - min_ts).dt.days * 364 // total_span_days).clip(0, 364)
    tx_df["sale_date"] = [
        (START_DATE + timedelta(days=int(d))).isoformat() for d in day_offsets
    ]
    tx_df["ym"] = tx_df["sale_date"].str.slice(0, 7)

    # Map stores -> e-Stat cities (largest basket volume -> most populous city)
    store_baskets = (
        tx_df.groupby("store_id")["basket_id"]
        .nunique()
        .sort_values(ascending=False)
        .reset_index(name="basket_count")
    )
    city_rows = cities_df.sort_values("city_rank").to_dict("records")
    store_city_records = []
    store_to_city: dict[int, str] = {}
    for idx, row in store_baskets.iterrows():
        c = city_rows[idx % len(city_rows)]
        sid = int(row["store_id"])
        store_to_city[sid] = c["city_code"]
        store_city_records.append({
            "store_id": sid,
            "basket_count": int(row["basket_count"]),
            "city_code": c["city_code"],
            "city_name_jp": c["city_name_jp"],
            "city_name_en": c["city_name_en"],
            "region": c["region"],
        })

    store_city_csv = data_dir / "store_city.csv"
    with store_city_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=["store_id", "basket_count", "city_code", "city_name_jp", "city_name_en", "region"],
        )
        w.writeheader()
        w.writerows(store_city_records)
    print(f"[dataset] wrote {store_city_csv.name} ({len(store_city_records)} stores -> {len(city_rows)} cities)", flush=True)

    # Identify top Tokyo-mapped metro store S (rank 0 store = largest basket volume = Tokyo 13100)
    target_store_id = store_city_records[0]["store_id"]

    # Demographics lookup
    demo_map: dict[int, tuple[int, object]] = {}
    for row in demo_df.itertuples(index=False):
        try:
            hh = int(row.household_id)
        except Exception:
            continue
        demo_map[hh] = (parse_household_size(row.household_size), row.income)

    # Optionally select a representative subset of households when max_households > 0
    if max_households > 0:
        rng = random.Random(seed)
        # 1) Households who shop at target_store_id in 2024-10 (first half) & prefer Koshihikari
        #    Sort by proximity to the 20,000 / 50,000 yen tier boundaries so real tier-transition
        #    cascades (tiers 3->4->5) are exercised within the sampled households.
        oct_all = tx_df[tx_df["ym"] == "2024-10"].copy()
        oct_spend_est = (
            (pd.to_numeric(oct_all["sales_value"], errors="coerce").fillna(0.0) * USD_TO_JPY)
            .groupby(oct_all["household_id"])
            .sum()
            .to_dict()
        )
        oct_early = tx_df[
            (tx_df["store_id"] == target_store_id)
            & (tx_df["sale_date"] >= "2024-10-01")
            & (tx_df["sale_date"] <= "2024-10-14")
        ]
        s1_candidates = sorted(
            (int(h) for h in oct_early["household_id"].unique()
             if prefers_koshihikari(int(h), demo_map.get(int(h), (2, None))[1])),
            key=lambda h: (
                min(abs(oct_spend_est.get(h, 0.0) + 3500 - 20000), abs(oct_spend_est.get(h, 0.0) + 3500 - 50000)),
                h,
            ),
        )
        # Ensure we include ~25 Koshihikari buyers at target_store_id in Oct 1-14
        chosen: list[int] = s1_candidates[: min(30, max(15, max_households // 4))]
        chosen_set = set(chosen)

        # 2) Households who have coupon_redemptions in 2024-10..2025-03 (for S2/S3)
        redemp_hhs = sorted(
            int(h) for h in pd.to_numeric(redemp_df["household_id"], errors="coerce").dropna().unique()
        )
        for h in redemp_hhs:
            if len(chosen) >= min(max_households, len(chosen_set) + max_households // 3):
                break
            if h not in chosen_set:
                chosen.append(h)
                chosen_set.add(h)

        # 3) Fill remainder with diverse households from OTHER stores
        other_hhs = sorted(
            int(h) for h in tx_df[tx_df["store_id"] != target_store_id]["household_id"].unique()
            if int(h) not in chosen_set
        )
        rng.shuffle(other_hhs)
        for h in other_hhs:
            if len(chosen) >= max_households:
                break
            chosen.append(h)
            chosen_set.add(h)

        tx_df = tx_df[tx_df["household_id"].isin(chosen_set)].copy()
        print(
            f"[dataset] selected {len(chosen_set)} households "
            f"(target_store={target_store_id}, s1_candidates={min(30, len(s1_candidates))}, rows={len(tx_df):,})",
            flush=True,
        )

    # Deduplicate/aggregate duplicate (basket_id, product_id) within the same basket
    # and cap lines per basket cleanly (keep original products, sum quantity)
    tx_df["gross_usd"] = (
        pd.to_numeric(tx_df["sales_value"], errors="coerce").fillna(0.0)
        + pd.to_numeric(tx_df["retail_disc"], errors="coerce").fillna(0.0).abs()
        + pd.to_numeric(tx_df["coupon_disc"], errors="coerce").fillna(0.0).abs()
        + pd.to_numeric(tx_df["coupon_match_disc"], errors="coerce").fillna(0.0).abs()
    )
    tx_df["unit_jpy"] = (tx_df["gross_usd"] / tx_df["quantity"] * USD_TO_JPY).round().clip(lower=50).astype("int64")

    # Filter product catalog to used products + rice products
    used_prods = set(int(p) for p in tx_df["product_id"].unique())
    prod_df["product_id"] = pd.to_numeric(prod_df["product_id"], errors="coerce").fillna(-1).astype("int64")
    prod_df["manufacturer_id"] = pd.to_numeric(prod_df["manufacturer_id"], errors="coerce").fillna(1).astype("int64")
    prod_sub = prod_df[prod_df["product_id"].isin(used_prods)].copy()

    products_rows: list[tuple[int, int, str, str, int]] = []
    prod_tax_map: dict[int, str] = {}
    prod_mfg_map: dict[int, int] = {}
    prod_dept_map: dict[int, str] = {}
    for row in prod_sub.itertuples(index=False):
        pid = int(row.product_id)
        mfg = int(row.manufacturer_id) if row.manufacturer_id > 0 else 1
        dept = str(row.department or "GROCERY").strip()[:32] or "GROCERY"
        cat = str(row.product_category or "MISC").strip()[:64] or "MISC"
        is_food = 1 if dept.upper() in FOOD_DEPARTMENTS else 0
        products_rows.append((pid, mfg, dept, cat, is_food))
        prod_tax_map[pid] = "0.08" if is_food else "0.10"
        prod_mfg_map[pid] = mfg
        prod_dept_map[pid] = dept

    # Add missing products if any appeared in tx_df but not products
    for pid in sorted(used_prods - set(prod_tax_map.keys())):
        products_rows.append((pid, 1, "GROCERY", "MISC", 1))
        prod_tax_map[pid] = "0.08"
        prod_mfg_map[pid] = 1
        prod_dept_map[pid] = "GROCERY"

    # Add synthetic 5kg rice products (Section 3.3)
    products_rows.append((RICE_KOSHIHIKARI_ID, RICE_MANUFACTURER_ID, "RICE", "RICE", 1))
    products_rows.append((RICE_OTHER_ID, RICE_MANUFACTURER_ID, "RICE", "RICE", 1))
    prod_tax_map[RICE_KOSHIHIKARI_ID] = "0.08"
    prod_tax_map[RICE_OTHER_ID] = "0.08"
    prod_mfg_map[RICE_KOSHIHIKARI_ID] = RICE_MANUFACTURER_ID
    prod_mfg_map[RICE_OTHER_ID] = RICE_MANUFACTURER_ID
    prod_dept_map[RICE_KOSHIHIKARI_ID] = "RICE"
    prod_dept_map[RICE_OTHER_ID] = "RICE"

    # Build store-common background monthly prices (bg_price)
    bg_medians = (
        tx_df.groupby(["product_id", "ym"])["unit_jpy"]
        .median()
        .round()
        .astype("int64")
        .reset_index()
    )
    bg_price_rows = [
        (int(r.product_id), str(r.ym), max(50, int(r.unit_jpy)), prod_tax_map[int(r.product_id)])
        for r in bg_medians.itertuples(index=False)
    ]

    # Build basket metadata & lines (grouped by basket_id)
    basket_agg = (
        tx_df.groupby(["basket_id", "household_id", "store_id", "sale_date", "ym", "product_id"], as_index=False)["quantity"]
        .sum()
    )
    basket_meta_df = (
        basket_agg.groupby("basket_id", as_index=False)
        .agg(
            household_id=("household_id", "first"),
            store_id=("store_id", "first"),
            sale_date=("sale_date", "first"),
            ym=("ym", "first"),
        )
        .sort_values(["sale_date", "basket_id"])
    )

    # Group lines by basket_id
    lines_by_basket: dict[int, list[tuple[int, int]]] = defaultdict(list)
    for r in basket_agg.sort_values(["basket_id", "product_id"]).itertuples(index=False):
        lines_by_basket[int(r.basket_id)].append((int(r.product_id), int(r.quantity)))

    # Section 3.3: deterministic Japanese 5kg rice line assignment per household
    # Annual 50 kg / person -> daily rate = household_size * 50 / 365 kg/day.
    # Starting accumulated deficit = 5.0 kg so households buy rice from their first visit onward.
    baskets_by_hh: dict[int, list[tuple[int, int, str, str]]] = defaultdict(list)
    for r in basket_meta_df.itertuples(index=False):
        baskets_by_hh[int(r.household_id)].append(
            (int(r.basket_id), int(r.store_id), str(r.sale_date), str(r.ym))
        )

    rice_for_basket: dict[int, tuple[int, int]] = {}  # basket_id -> (rice_prod_id, qty)
    for hh_id, b_list in baskets_by_hh.items():
        hh_size, income = demo_map.get(hh_id, (2, None))
        rice_prod = RICE_KOSHIHIKARI_ID if prefers_koshihikari(hh_id, income) else RICE_OTHER_ID
        daily_kg = (hh_size * 50.0) / 365.0
        accum_kg = 5.0
        prev_date: date | None = None
        for b_id, _s_id, s_date_str, _ym in b_list:
            cur_date = date.fromisoformat(s_date_str)
            if prev_date is not None:
                accum_kg += max(0, (cur_date - prev_date).days) * daily_kg
            prev_date = cur_date
            if accum_kg >= 5.0:
                rice_for_basket[b_id] = (rice_prod, 1)
                accum_kg -= 5.0

    # Ensure target_store_id has a healthy set of Oct 1-14 Koshihikari rice baskets for S1/S1'
    s1_oct_baskets = [
        (int(r.basket_id), int(r.household_id))
        for r in basket_meta_df.itertuples(index=False)
        if int(r.store_id) == target_store_id
        and "2024-10-01" <= str(r.sale_date) <= "2024-10-14"
        and rice_for_basket.get(int(r.basket_id), (0, 0))[0] == RICE_KOSHIHIKARI_ID
    ]
    print(
        f"[dataset] generated {len(rice_for_basket):,} rice lines across {len(basket_meta_df):,} baskets "
        f"(store {target_store_id} Oct 1-14 Koshihikari baskets: {len(s1_oct_baskets)})",
        flush=True,
    )

    # Build store x month rice price schedule from e-Stat
    rice_price_lookup: dict[tuple[str, str, str], int] = {
        (str(r.city_code), str(r.ym), str(r.item_code)): int(r.yen)
        for r in rice_df.itertuples(index=False)
    }
    used_stores = sorted(int(s) for s in basket_meta_df["store_id"].unique())
    all_yms = sorted(str(y) for y in basket_meta_df["ym"].unique())
    rice_price_schedule: list[tuple[int, int, str, str, int, str]] = []
    for ym in all_yms:
        valid_from = f"{ym}-01"
        valid_to = month_last_day(ym)
        for sid in used_stores:
            city_code = store_to_city[sid]
            for item_code, prod_id in (("1001", RICE_KOSHIHIKARI_ID), ("1002", RICE_OTHER_ID)):
                yen = rice_price_lookup[(city_code, ym, item_code)]
                rice_price_schedule.append((sid, prod_id, valid_from, valid_to, yen, "0.08"))

    # Build manufacturer coupons & coupon_presented (matching real dunnhumby products in selected baskets)
    coupons_df["coupon_upc"] = pd.to_numeric(coupons_df["coupon_upc"], errors="coerce").fillna(-1).astype("int64")
    coupons_df["product_id"] = pd.to_numeric(coupons_df["product_id"], errors="coerce").fillna(-1).astype("int64")
    coupons_df["campaign_id"] = pd.to_numeric(coupons_df["campaign_id"], errors="coerce").fillna(1).astype("int64")

    # Keep coupon-product pairs whose product_id exists in our selected baskets
    c_sub = coupons_df[coupons_df["product_id"].isin(used_prods)].drop_duplicates(["coupon_upc", "product_id"])
    prod_to_coupons: dict[int, list[tuple[int, int, int]]] = defaultdict(list)
    coupon_rows_map: dict[tuple[int, int], tuple[int, int, int, int, int]] = {}
    for r in c_sub.itertuples(index=False):
        upc = int(r.coupon_upc)
        pid = int(r.product_id)
        cid = int(r.campaign_id)
        mfg = prod_mfg_map.get(pid, 1)
        disc = 100  # standard 100 yen manufacturer coupon (S2 corrects target coupon from 100 -> 50)
        prod_to_coupons[pid].append((upc, cid, mfg))
        coupon_rows_map[(upc, pid)] = (upc, pid, cid, mfg, disc)

    # Also build redemptions map from dunnhumby coupon_redemptions
    redemp_df["household_id"] = pd.to_numeric(redemp_df["household_id"], errors="coerce").fillna(-1).astype("int64")
    redemp_df["coupon_upc"] = pd.to_numeric(redemp_df["coupon_upc"], errors="coerce").fillna(-1).astype("int64")
    hh_redeemed_upcs: dict[int, set[int]] = defaultdict(set)
    for r in redemp_df.itertuples(index=False):
        hh_redeemed_upcs[int(r.household_id)].add(int(r.coupon_upc))

    # Attach manufacturer coupon presentations to baskets where the product appears
    # Prioritize real dunnhumby redeemed (household, upc) pairs, plus deterministic campaign coupon presentations
    coupon_presented_rows: list[tuple[int, int, int, int]] = []  # (basket_id, coupon_upc, household_id, is_tier)
    used_coupons: set[int] = set()
    presented_keys: set[tuple[int, int]] = set()
    mfg_coupon_baskets_by_upc: dict[int, list[tuple[int, int, str]]] = defaultdict(list)

    for r in basket_meta_df.itertuples(index=False):
        b_id = int(r.basket_id)
        hh_id = int(r.household_id)
        ym = str(r.ym)
        b_prods = [p for p, _q in lines_by_basket[b_id]]

        # 1) Try matching a dunnhumby-redeemed coupon UPC for this household first
        matched_upc = None
        for pid in b_prods:
            for upc, _cid, _mfg in prod_to_coupons.get(pid, []):
                if upc in hh_redeemed_upcs.get(hh_id, set()):
                    matched_upc = upc
                    break
            if matched_upc is not None:
                break

        # 2) Deterministically attach a campaign coupon to ~15% of baskets containing a couponed product
        if matched_upc is None and (b_id % 7 == 0):
            for pid in b_prods:
                cand = prod_to_coupons.get(pid)
                if cand:
                    matched_upc = cand[0][0]
                    break

        if matched_upc is not None and (b_id, matched_upc) not in presented_keys:
            presented_keys.add((b_id, matched_upc))
            coupon_presented_rows.append((b_id, matched_upc, hh_id, 0))
            used_coupons.add(matched_upc)
            mfg_coupon_baskets_by_upc[matched_upc].append((b_id, hh_id, ym))

    # Attach deterministic tier coupon presentations for month M+1:
    # - First rice basket of month M+1 presents month M's rice tier coupon (kind=1)
    # - First non-rice grocery basket of month M+1 presents month M's food 5% tier coupon (kind=2)
    prev_ym_map = {all_yms[i]: all_yms[i - 1] for i in range(1, len(all_yms))}
    for hh_id, b_list in baskets_by_hh.items():
        used_rice_ym: set[str] = set()
        used_food_ym: set[str] = set()
        for b_id, _s_id, _s_date, ym in b_list:
            prev_ym = prev_ym_map.get(ym)
            if not prev_ym:
                continue
            if b_id in rice_for_basket and ym not in used_rice_ym:
                upc = make_tier_coupon_upc(hh_id, prev_ym, 1)
                if (b_id, upc) not in presented_keys:
                    presented_keys.add((b_id, upc))
                    coupon_presented_rows.append((b_id, upc, hh_id, 1))
                    used_rice_ym.add(ym)
            has_grocery = any(prod_dept_map.get(p, "") == "GROCERY" for p, _q in lines_by_basket[b_id])
            if has_grocery and ym not in used_food_ym:
                upc = make_tier_coupon_upc(hh_id, prev_ym, 2)
                if (b_id, upc) not in presented_keys:
                    presented_keys.add((b_id, upc))
                    coupon_presented_rows.append((b_id, upc, hh_id, 1))
                    used_food_ym.add(ym)

    # Keep only coupon definitions that are actually used (keeps DB load crisp and fast)
    coupons_rows = [
        v for (upc, _pid), v in coupon_rows_map.items() if upc in used_coupons
    ]

    # Build basket_input rows
    basket_input_rows: list[tuple[int, int, int, int, str, str, int, int]] = []
    baskets_table_rows: list[tuple[int, int, int, str, str, int, int]] = []
    for r in basket_meta_df.itertuples(index=False):
        b_id = int(r.basket_id)
        hh_id = int(r.household_id)
        s_id = int(r.store_id)
        s_date = str(r.sale_date)
        ym = str(r.ym)
        r_prod, r_qty = rice_for_basket.get(b_id, (0, 0))
        baskets_table_rows.append((b_id, hh_id, s_id, s_date, ym, r_prod, r_qty))
        for line_no, (pid, qty) in enumerate(lines_by_basket[b_id], 1):
            basket_input_rows.append((b_id, line_no, hh_id, s_id, s_date, ym, pid, qty))

    # Write DuckDB dataset via DataFrame registration (fast bulk load)
    db_path = data_dir / "retail_dataset.duckdb"
    if db_path.exists():
        db_path.unlink()
    con = duckdb.connect(str(db_path))

    df_products = pd.DataFrame(products_rows, columns=["product_id", "manufacturer_id", "department", "product_category", "is_food"])
    df_bg_price = pd.DataFrame(bg_price_rows, columns=["product_id", "ym", "unit_price", "tax_rate"])
    df_rice_sched = pd.DataFrame(rice_price_schedule, columns=["store_id", "product_id", "valid_from", "valid_to", "unit_price", "tax_rate"])
    df_coupons = pd.DataFrame(coupons_rows, columns=["coupon_upc", "product_id", "campaign_id", "manufacturer_id", "disc_amount"])
    df_baskets = pd.DataFrame(baskets_table_rows, columns=["basket_id", "household_id", "store_id", "sale_date", "ym", "rice_product_id", "rice_quantity"])
    df_basket_input = pd.DataFrame(basket_input_rows, columns=["basket_id", "line_no", "household_id", "store_id", "sale_date", "ym", "product_id", "quantity"])
    df_coupon_pres = pd.DataFrame(coupon_presented_rows, columns=["basket_id", "coupon_upc", "household_id", "is_tier"])

    con.execute("CREATE TABLE products AS SELECT * FROM df_products")
    con.execute("CREATE TABLE bg_price AS SELECT * FROM df_bg_price")
    con.execute("CREATE TABLE rice_price_schedule AS SELECT * FROM df_rice_sched")
    con.execute("CREATE TABLE coupons AS SELECT * FROM df_coupons")
    con.execute("CREATE TABLE baskets AS SELECT * FROM df_baskets")
    con.execute("CREATE TABLE basket_input AS SELECT * FROM df_basket_input")
    con.execute("CREATE TABLE coupon_presented AS SELECT * FROM df_coupon_pres")
    con.close()

    # Pick a medium-scale S2 target manufacturer coupon in 2024-10..2025-03
    # (target ~30 post-checkpoint uses across multiple households so S2 tests
    # realistic multi-household 6-hop propagation without hitting ~45% of the entire DB).
    s2_target_uses_goal = 30
    s2_candidates = [
        (upc, [x for x in lst if x[2] >= "2024-10"])
        for upc, lst in mfg_coupon_baskets_by_upc.items()
    ]
    s2_candidates = [(upc, post_lst) for upc, post_lst in s2_candidates if post_lst]
    if s2_candidates:
        multi_hh = [
            (upc, post_lst, len({x[1] for x in post_lst}))
            for upc, post_lst in s2_candidates
            if len({x[1] for x in post_lst}) >= 5
        ]
        pool = multi_hh if multi_hh else [
            (upc, post_lst, len({x[1] for x in post_lst}))
            for upc, post_lst in s2_candidates
        ]
        pool.sort(key=lambda item: (abs(len(item[1]) - s2_target_uses_goal), -item[2], item[0]))
        s2_target_upc = pool[0][0]
        s2_target_uses = len(pool[0][1])
    else:
        s2_target_upc = next(iter(used_coupons)) if used_coupons else 0
        s2_target_uses = 0

    summary = {
        "max_households": max_households,
        "households": len(baskets_by_hh),
        "stores": len(used_stores),
        "baskets": len(baskets_table_rows),
        "non_rice_lines": len(basket_input_rows),
        "rice_lines": len(rice_for_basket),
        "products": len(products_rows),
        "bg_prices": len(bg_price_rows),
        "rice_price_schedule_rows": len(rice_price_schedule),
        "coupons": len(coupons_rows),
        "coupon_presented_rows": len(coupon_presented_rows),
        "target_store_id": target_store_id,
        "target_store_city": store_city_records[0]["city_name_en"],
        "s1_oct_early_koshihikari_baskets": len(s1_oct_baskets),
        "s2_target_coupon_upc": s2_target_upc,
        "s2_target_post_checkpoint_uses": s2_target_uses,
    }
    (data_dir / "dataset_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("[dataset] summary:", json.dumps(summary, indent=2), flush=True)
    return db_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--households", type=int, default=120, help="Number of households (0 = all 2,469)")
    parser.add_argument("--seed", type=int, default=20241001)
    args = parser.parse_args()
    build_dataset(args.data_dir, max_households=args.households, seed=args.seed)


if __name__ == "__main__":
    main()
