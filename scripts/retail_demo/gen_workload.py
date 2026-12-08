"""Generate chronological transaction histories and combined-DB S1, S2, S3 scenarios
from data/retail_dataset.duckdb (Sections 4 & 5 of Ultraverse_retail_experiment_plan.docx).

All three faults (S1 price error, S2 coupon discount error, S3 duplicate coupon redemption)
coexist in a single shared faulty post-checkpoint history so MySQL execution, statelogd,
and make_cluster run once and are reused across S1, S2, and S3.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
import json
from pathlib import Path
from typing import Any

import duckdb

from prepare_dataset import (
    RICE_KOSHIHIKARI_ID,
    RICE_OTHER_ID,
    make_tier_coupon_upc,
    month_last_day,
)

CHECKPOINT_YM = "2024-10"  # Pre-checkpoint: 2024-04..2024-09; Post-checkpoint: 2024-10..2025-03

Call = tuple[str, list[Any]]


@dataclass
class ScenarioSpec:
    name: str
    title: str
    pre_calls: list[Call]
    faulty_post_calls: list[Call]
    corrected_post_calls: list[Call]
    rollback_indices: list[int]  # 0-based indices into faulty_post_calls (= GIDs)
    prepend_index: int | None
    prepend_sql: str | None
    prepend_oracle_calls: list[Call]
    direct_fixed_baskets: set[int]
    seed_keys: dict[str, set[str]] = field(default_factory=dict)
    seed_columns: set[str] = field(default_factory=set)
    metadata: dict[str, Any] = field(default_factory=dict)


def prev_ym(ym: str) -> str:
    y, m = int(ym[:4]), int(ym[5:7])
    if m == 1:
        return f"{y - 1:04d}-12"
    return f"{y:04d}-{m - 1:02d}"


def next_month_last_day(ym: str) -> str:
    y, m = int(ym[:4]), int(ym[5:7])
    if m == 12:
        ny, nm = y + 1, 1
    else:
        ny, nm = y, m + 1
    return month_last_day(f"{ny:04d}-{nm:02d}")


def format_call_sql(proc: str, args: list[Any]) -> str:
    parts = []
    for a in args:
        if a is None:
            parts.append("NULL")
        elif isinstance(a, str):
            escaped = a.replace("'", "''")
            parts.append(f"'{escaped}'")
        else:
            parts.append(str(a))
    return f"CALL {proc}({', '.join(parts)})"


def build_base_months(db_path: Path) -> dict[str, Any]:
    con = duckdb.connect(str(db_path), read_only=True)
    rice_sched = con.execute(
        "SELECT store_id, product_id, valid_from, valid_to, unit_price, tax_rate "
        "FROM rice_price_schedule ORDER BY valid_from, store_id, product_id"
    ).fetchall()
    baskets = con.execute(
        "SELECT basket_id, household_id, store_id, sale_date, ym, rice_product_id, rice_quantity "
        "FROM baskets ORDER BY sale_date, basket_id"
    ).fetchall()
    presented = con.execute(
        "SELECT basket_id, coupon_upc, household_id, is_tier "
        "FROM coupon_presented ORDER BY basket_id, is_tier, coupon_upc"
    ).fetchall()
    coupons = con.execute(
        "SELECT coupon_upc, product_id, campaign_id, manufacturer_id, disc_amount FROM coupons"
    ).fetchall()
    basket_input = con.execute(
        "SELECT basket_id, product_id FROM basket_input"
    ).fetchall()
    con.close()

    presented_by_basket: dict[int, list[tuple[int, int, int]]] = defaultdict(list)
    for b_id, upc, hh_id, is_tier in presented:
        presented_by_basket[int(b_id)].append((int(upc), int(hh_id), int(is_tier)))

    coupon_mfg_map: dict[int, dict[int, int]] = defaultdict(dict)
    for upc, pid, _cid, mfg, _disc in coupons:
        coupon_mfg_map[int(upc)][int(pid)] = int(mfg)

    prods_by_basket: dict[int, set[int]] = defaultdict(set)
    for b_id, pid in basket_input:
        prods_by_basket[int(b_id)].add(int(pid))

    prices_by_ym: dict[str, list[tuple[int, int, str, str, int, str]]] = defaultdict(list)
    for row in rice_sched:
        ym = str(row[2])[:7]
        prices_by_ym[ym].append((int(row[0]), int(row[1]), str(row[2]), str(row[3]), int(row[4]), str(row[5])))

    baskets_by_ym: dict[str, list[tuple[int, int, int, str, str, int, int]]] = defaultdict(list)
    all_hhs: set[int] = set()
    for row in baskets:
        ym = str(row[4])
        all_hhs.add(int(row[1]))
        baskets_by_ym[ym].append((
            int(row[0]), int(row[1]), int(row[2]), str(row[3]), ym, int(row[5]), int(row[6])
        ))

    return {
        "yms": sorted(prices_by_ym.keys()),
        "all_hhs": sorted(all_hhs),
        "prices_by_ym": prices_by_ym,
        "baskets_by_ym": baskets_by_ym,
        "presented_by_basket": presented_by_basket,
        "coupon_mfg_map": coupon_mfg_map,
        "prods_by_basket": prods_by_basket,
    }


def _build_month_calls(
    ym: str,
    base: dict[str, Any],
    claim_counter: list[int],
    *,
    price_overrides: dict[tuple[int, int, str], tuple[int, str]] | None = None,
    mid_month_price: tuple[int, int, str, str, int, str] | None = None,
    duplicate_redeem_basket: tuple[int, int, int] | None = None,  # (basket_id, hh_id, coupon_upc)
) -> tuple[list[Call], dict[str, int]]:
    """Build deterministic calls for a single month `ym` and record marker indices."""
    calls: list[Call] = []
    markers: dict[str, int] = {}
    price_overrides = price_overrides or {}

    # 1) Month-start load_price
    for store_id, prod_id, vf, vt, yen, tax_rate in base["prices_by_ym"][ym]:
        ov = price_overrides.get((store_id, prod_id, vf))
        if ov is not None:
            yen, tax_rate = ov
            markers["faulty_load_price"] = len(calls)
        calls.append(("load_price", [store_id, prod_id, vf, vt, yen, tax_rate]))

    # 2) Daily baskets: checkout -> redeem_coupon -> accrue_points
    mid_inserted = False
    p_ym = prev_ym(ym)
    active_hhs: set[int] = set()
    mfg_claims_needed: list[tuple[int, int, int]] = []  # (mfg_id, basket_id, coupon_upc)

    for b_id, hh_id, store_id, sale_date, _ym, r_prod, r_qty in base["baskets_by_ym"][ym]:
        if mid_month_price is not None and not mid_inserted and sale_date >= mid_month_price[2]:
            calls.append(("load_price", list(mid_month_price)))
            mid_inserted = True

        active_hhs.add(hh_id)
        calls.append(("checkout", [b_id, hh_id, store_id, sale_date, ym, r_prod, r_qty]))

        for upc, cp_hh, is_tier in base["presented_by_basket"].get(b_id, []):
            calls.append(("redeem_coupon", [b_id, cp_hh, upc, is_tier]))
            if duplicate_redeem_basket is not None and (b_id, cp_hh, upc) == duplicate_redeem_basket and is_tier == 0:
                markers["dup_redeem_coupon"] = len(calls)
                calls.append(("redeem_coupon", [b_id, cp_hh, upc, is_tier]))

            if is_tier == 0:
                cmap = base["coupon_mfg_map"].get(upc, {})
                matching_pids = sorted(base["prods_by_basket"].get(b_id, set()) & set(cmap.keys()))
                if matching_pids:
                    mfg_id = cmap[matching_pids[0]]
                    mfg_claims_needed.append((mfg_id, b_id, upc))

        calls.append(("accrue_points", [b_id, hh_id, p_ym, ym]))

    if mid_month_price is not None and not mid_inserted:
        calls.append(("load_price", list(mid_month_price)))

    # 3) Month-end: evaluate_tier -> issue_tier_coupon -> clear_claims
    valid_to = next_month_last_day(ym)
    for hh_id in sorted(active_hhs):
        calls.append(("evaluate_tier", [hh_id, ym]))
        rice_upc = make_tier_coupon_upc(hh_id, ym, 1)
        food_upc = make_tier_coupon_upc(hh_id, ym, 2)
        calls.append(("issue_tier_coupon", [hh_id, ym, valid_to, rice_upc, food_upc]))

    for mfg_id, b_id, upc in mfg_claims_needed:
        claim_counter[0] += 1
        calls.append(("clear_claims", [claim_counter[0], mfg_id, ym, b_id, upc]))

    return calls, markers


def build_all_scenarios(data_dir: Path) -> list[ScenarioSpec]:
    db_path = data_dir / "retail_dataset.duckdb"
    summary = json.loads((data_dir / "dataset_summary.json").read_text())
    base = build_base_months(db_path)

    target_store = int(summary["target_store_id"])
    s2_upc = int(summary["s2_target_coupon_upc"])

    pre_yms = [y for y in base["yms"] if y < CHECKPOINT_YM]
    post_yms = [y for y in base["yms"] if y >= CHECKPOINT_YM]

    # Build shared pre-checkpoint calls (2024-04 .. 2024-09)
    pre_claim_counter = [0]
    pre_calls: list[Call] = []
    for ym in pre_yms:
        m_calls, _ = _build_month_calls(ym, base, pre_claim_counter)
        pre_calls.extend(m_calls)
    post_claim_start = pre_claim_counter[0]

    # Lookup Tokyo/store S Sept vs Oct Koshihikari price
    sep_price = next(
        yen for s, p, _vf, _vt, yen, _tr in base["prices_by_ym"]["2024-09"]
        if s == target_store and p == RICE_KOSHIHIKARI_ID
    )
    oct_price = next(
        yen for s, p, _vf, _vt, yen, _tr in base["prices_by_ym"]["2024-10"]
        if s == target_store and p == RICE_KOSHIHIKARI_ID
    )

    s1_direct_baskets = {
        b_id
        for b_id, _hh, s_id, s_date, _ym, r_prod, _rq in base["baskets_by_ym"]["2024-10"]
        if s_id == target_store and "2024-10-01" <= s_date <= "2024-10-14" and r_prod == RICE_KOSHIHIKARI_ID
    }

    # Helper to build post-checkpoint calls
    def build_post(
        *,
        oct_override: dict[tuple[int, int, str], tuple[int, str]] | None = None,
        oct_mid_price: tuple[int, int, str, str, int, str] | None = None,
        dup_redeem: tuple[int, int, int] | None = None,
    ) -> tuple[list[Call], dict[str, int]]:
        cc = [post_claim_start]
        post_calls: list[Call] = []
        all_markers: dict[str, int] = {}
        for ym in post_yms:
            offset = len(post_calls)
            m_calls, m_marks = _build_month_calls(
                ym,
                base,
                cc,
                price_overrides=oct_override if ym == "2024-10" else None,
                mid_month_price=oct_mid_price if ym == "2024-10" else None,
                duplicate_redeem_basket=dup_redeem if ym == "2024-10" else None,
            )
            post_calls.extend(m_calls)
            for k, v in m_marks.items():
                all_markers[k] = offset + v
        return post_calls, all_markers

    # ------------------------------------------------------------------
    # Pick S3 fraudulent duplicate manufacturer coupon redemption in 2024-10.
    # Prefer a basket disjoint from S1's Oct 1-14 Koshihikari baskets and S2's coupon UPC
    # so S1, S2, and S3 remain cleanly orthogonal inside the shared faulty DB.
    # ------------------------------------------------------------------
    s3_target: tuple[int, int, int] | None = None
    for strict in (True, False):
        for b_id, _hh_id, _st, _sd, _ym, _rp, _rq in base["baskets_by_ym"]["2024-10"]:
            if strict and b_id in s1_direct_baskets:
                continue
            for upc, cp_hh, is_tier in base["presented_by_basket"].get(b_id, []):
                if is_tier != 0:
                    continue
                if strict and upc == s2_upc:
                    continue
                cmap = base["coupon_mfg_map"].get(upc, {})
                if base["prods_by_basket"].get(b_id, set()) & set(cmap.keys()):
                    s3_target = (b_id, cp_hh, upc)
                    break
            if s3_target is not None:
                break
        if s3_target is not None:
            break
    if s3_target is None:
        raise RuntimeError("No manufacturer coupon redemption found in 2024-10 for S3")

    # ------------------------------------------------------------------
    # Build ONE shared faulty post-checkpoint history containing all 3 faults:
    #   - S1 fault: 2024-10-01 Koshihikari loaded at Sep price (fixed 2024-10-15)
    #   - S2 fault: coupons.disc_amount for s2_upc starts at 100 yen in checkpoint.sql
    #   - S3 fault: duplicate redeem_coupon for s3_target in 2024-10
    # ------------------------------------------------------------------
    mid_s1 = (target_store, RICE_KOSHIHIKARI_ID, "2024-10-15", "2024-10-31", oct_price, "0.08")
    s1_faulty_override = {(target_store, RICE_KOSHIHIKARI_ID, "2024-10-01"): (sep_price, "0.08")}
    s1_corrected_override = {(target_store, RICE_KOSHIHIKARI_ID, "2024-10-01"): (oct_price, "0.08")}

    shared_faulty_post, shared_marks = build_post(
        oct_override=s1_faulty_override,
        oct_mid_price=mid_s1,
        dup_redeem=s3_target,
    )
    s1_gid = shared_marks["faulty_load_price"]
    s3_gid = shared_marks["dup_redeem_coupon"]

    scenarios: list[ScenarioSpec] = []

    # ------------------------------------------------------------------
    # S1: Price file error (2024-10-01 Koshihikari loaded at Sep price, fixed 10-15)
    # Repairs ONLY S1 relative to shared_faulty_post.
    # ------------------------------------------------------------------
    s1_corrected, _ = build_post(
        oct_override=s1_corrected_override,
        oct_mid_price=mid_s1,
        dup_redeem=s3_target,
    )
    s1_prepend_sql = (
        f"INSERT INTO price (product_id, store_id, valid_from, valid_to, unit_price, tax_rate) "
        f"VALUES ({RICE_KOSHIHIKARI_ID}, {target_store}, '2024-10-01', '2024-10-31', {oct_price}, 0.08);\n"
    )
    scenarios.append(ScenarioSpec(
        name="S1",
        title="S1 가격 파일 오류 (2024-10 코시히카리 단가 누락)",
        pre_calls=pre_calls,
        faulty_post_calls=shared_faulty_post,
        corrected_post_calls=s1_corrected,
        rollback_indices=[s1_gid],
        prepend_index=s1_gid,
        prepend_sql=s1_prepend_sql,
        prepend_oracle_calls=[("load_price", [target_store, RICE_KOSHIHIKARI_ID, "2024-10-01", "2024-10-31", oct_price, "0.08"])],
        direct_fixed_baskets=s1_direct_baskets,
        metadata={
            "target_store": target_store,
            "product_id": RICE_KOSHIHIKARI_ID,
            "sep_price_yen": sep_price,
            "oct_price_yen": oct_price,
            "faulty_gid": s1_gid,
        },
    ))

    # ------------------------------------------------------------------
    # S2: Coupon definition error (coupon discount 100 yen -> 50 yen via prepend)
    # Repairs ONLY S2 relative to shared_faulty_post.
    # ------------------------------------------------------------------
    s2_corrected = [("__update_coupon_disc", [s2_upc, 50])] + list(shared_faulty_post)
    s2_direct_baskets = {
        b_id
        for ym in post_yms
        for b_id, _hh, _st, _sd, _ym, _rp, _rq in base["baskets_by_ym"][ym]
        if any(upc == s2_upc and is_tier == 0 for upc, _h, is_tier in base["presented_by_basket"].get(b_id, []))
    }
    s2_prepend_sql = f"UPDATE coupons SET disc_amount = 50 WHERE coupon_upc = {s2_upc};\n"
    scenarios.append(ScenarioSpec(
        name="S2",
        title="S2 쿠폰 정의 오류 (할인액 100엔 -> 50엔)",
        pre_calls=pre_calls,
        faulty_post_calls=shared_faulty_post,
        corrected_post_calls=s2_corrected,
        rollback_indices=[],
        prepend_index=0,
        prepend_sql=s2_prepend_sql,
        prepend_oracle_calls=[("__update_coupon_disc", [s2_upc, 50])],
        direct_fixed_baskets=s2_direct_baskets,
        seed_keys={"coupons.coupon_upc": {str(s2_upc)}},
        seed_columns={"coupons.disc_amount"},
        metadata={
            "coupon_upc": s2_upc,
            "wrong_disc_yen": 100,
            "correct_disc_yen": 50,
            "affected_baskets_direct": len(s2_direct_baskets),
        },
    ))

    # ------------------------------------------------------------------
    # S3: Fraudulent duplicate coupon redemption (rollback duplicate redeem_coupon)
    # Repairs ONLY S3 relative to shared_faulty_post.
    # ------------------------------------------------------------------
    s3_corrected, _ = build_post(
        oct_override=s1_faulty_override,
        oct_mid_price=mid_s1,
        dup_redeem=None,
    )
    scenarios.append(ScenarioSpec(
        name="S3",
        title="S3 부정 사용 삭제 (중복 쿠폰 제시 rollback)",
        pre_calls=pre_calls,
        faulty_post_calls=shared_faulty_post,
        corrected_post_calls=s3_corrected,
        rollback_indices=[s3_gid],
        prepend_index=None,
        prepend_sql=None,
        prepend_oracle_calls=[],
        direct_fixed_baskets={s3_target[0]},
        metadata={
            "fraud_basket_id": s3_target[0],
            "fraud_household_id": s3_target[1],
            "fraud_coupon_upc": s3_target[2],
            "rollback_gid": s3_gid,
        },
    ))

    return scenarios
