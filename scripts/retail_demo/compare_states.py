"""Bit-exact state comparator, lineage diff aggregator, and Direct SQL 1-hop baseline
for the Ultraverse Retail Loyalty Retroactive Operation experiment (Section 6 & 8).
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date
from decimal import Decimal
import hashlib
from typing import Any

from oracle import DERIVED_TABLES


def normalize_cell(val: Any) -> Any:
    if isinstance(val, Decimal):
        return val.quantize(Decimal("0.01"))
    if isinstance(val, date):
        return val.isoformat()
    return val


def normalize_snapshot(raw: dict[str, list[tuple[Any, ...]]]) -> dict[str, list[tuple[Any, ...]]]:
    out: dict[str, list[tuple[Any, ...]]] = {}
    for table in DERIVED_TABLES:
        rows = [tuple(normalize_cell(v) for v in r) for r in raw.get(table, [])]
        rows.sort()
        out[table] = rows
    return out


def snapshot_hashes(snap: dict[str, list[tuple[Any, ...]]]) -> dict[str, str]:
    norm = normalize_snapshot(snap)
    return {
        t: hashlib.sha256(repr(rows).encode("utf-8")).hexdigest()
        for t, rows in norm.items()
    }


def compare_snapshots(
    expected_raw: dict[str, list[tuple[Any, ...]]],
    actual_raw: dict[str, list[tuple[Any, ...]]],
) -> dict[str, Any]:
    expected = normalize_snapshot(expected_raw)
    actual = normalize_snapshot(actual_raw)

    per_table: dict[str, Any] = {}
    all_equal = True
    total_mismatches = 0

    for table in DERIVED_TABLES:
        e_rows = expected[table]
        a_rows = actual[table]
        e_set = set(e_rows)
        a_set = set(a_rows)
        only_expected = sorted(e_set - a_set)
        only_actual = sorted(a_set - e_set)
        mismatch_count = max(len(only_expected), len(only_actual))
        if len(e_rows) != len(a_rows) or mismatch_count > 0:
            all_equal = False
        total_mismatches += mismatch_count
        per_table[table] = {
            "expected_rows": len(e_rows),
            "actual_rows": len(a_rows),
            "only_in_expected": len(only_expected),
            "only_in_actual": len(only_actual),
            "mismatch_count": mismatch_count,
            "examples_expected": [list(map(str, r)) for r in only_expected[:5]],
            "examples_actual": [list(map(str, r)) for r in only_actual[:5]],
        }

    return {
        "all_equal": all_equal,
        "total_mismatches": total_mismatches,
        "tables": per_table,
    }


def compute_lineage_report(
    original_raw: dict[str, list[tuple[Any, ...]]],
    corrected_raw: dict[str, list[tuple[Any, ...]]],
) -> dict[str, Any]:
    orig = normalize_snapshot(original_raw)
    corr = normalize_snapshot(corrected_raw)

    # Basket totals diff (refund / surcharge per household)
    bt_orig = {r[0]: r for r in orig["basket_total"]}
    bt_corr = {r[0]: r for r in corr["basket_total"]}
    hh_delta: dict[int, int] = defaultdict(int)
    changed_baskets = 0
    for b_id in bt_orig.keys() | bt_corr.keys():
        o = bt_orig.get(b_id)
        c = bt_corr.get(b_id)
        if o != c:
            changed_baskets += 1
            hh = (c or o)[1]
            o_tot = o[8] if o else 0
            c_tot = c[8] if c else 0
            hh_delta[hh] += (c_tot - o_tot)

    total_refund_yen = sum(-d for d in hh_delta.values() if d < 0)
    total_surcharge_yen = sum(d for d in hh_delta.values() if d > 0)

    # Points diff
    pl_orig = {r[0]: r for r in orig["points_ledger"]}
    pl_corr = {r[0]: r for r in corr["points_ledger"]}
    changed_points_rows = 0
    total_points_delta = 0
    affected_hhs = set(hh_delta.keys())
    for b_id in pl_orig.keys() | pl_corr.keys():
        o = pl_orig.get(b_id)
        c = pl_corr.get(b_id)
        if o != c:
            changed_points_rows += 1
            hh = (c or o)[1]
            affected_hhs.add(hh)
            total_points_delta += ((c[3] if c else 0) - (o[3] if o else 0))

    # Member tier diff
    mt_orig = {(r[0], r[1]): r for r in orig["member_tier"]}
    mt_corr = {(r[0], r[1]): r for r in corr["member_tier"]}
    tier_spend_changed_rows = 0
    tier_rank_changed_hhs: set[int] = set()
    tier_transitions: list[dict[str, Any]] = []
    for key in sorted(mt_orig.keys() | mt_corr.keys()):
        o = mt_orig.get(key)
        c = mt_corr.get(key)
        if o != c:
            tier_spend_changed_rows += 1
            affected_hhs.add(key[0])
            if (o[2] if o else None) != (c[2] if c else None):
                tier_rank_changed_hhs.add(key[0])
                tier_transitions.append({
                    "household_id": key[0],
                    "ym": key[1],
                    "before_tier": o[2] if o else None,
                    "after_tier": c[2] if c else None,
                    "before_spend": o[3] if o else None,
                    "after_spend": c[3] if c else None,
                })

    # Tier coupon diff
    tc_orig = {r[0]: r for r in orig["tier_coupon"]}
    tc_corr = {r[0]: r for r in corr["tier_coupon"]}
    coupons_issued = len(tc_corr.keys() - tc_orig.keys())
    coupons_revoked = len(tc_orig.keys() - tc_corr.keys())
    coupons_modified = sum(
        1 for k in (tc_orig.keys() & tc_corr.keys()) if tc_orig[k] != tc_corr[k]
    )

    # Manufacturer claim diff
    mc_orig = {r[0]: r for r in orig["manufacturer_claim"]}
    mc_corr = {r[0]: r for r in corr["manufacturer_claim"]}
    claim_rows_changed = 0
    claim_amount_delta_yen = 0
    for cid in mc_orig.keys() | mc_corr.keys():
        o = mc_orig.get(cid)
        c = mc_corr.get(cid)
        if o != c:
            claim_rows_changed += 1
            claim_amount_delta_yen += ((c[5] if c else 0) - (o[5] if o else 0))

    # Row change counts per table
    row_changes_by_table = {}
    for table in DERIVED_TABLES:
        o_set = set(orig[table])
        c_set = set(corr[table])
        row_changes_by_table[table] = max(len(o_set - c_set), len(c_set - o_set))

    return {
        "affected_households": len(affected_hhs),
        "changed_baskets": changed_baskets,
        "total_refund_yen": total_refund_yen,
        "total_surcharge_yen": total_surcharge_yen,
        "net_customer_delta_yen": total_surcharge_yen - total_refund_yen,
        "changed_points_rows": changed_points_rows,
        "total_points_delta": total_points_delta,
        "tier_spend_changed_rows": tier_spend_changed_rows,
        "tier_rank_changed_households": len(tier_rank_changed_hhs),
        "tier_transitions": tier_transitions[:20],
        "coupons_issued": coupons_issued,
        "coupons_revoked": coupons_revoked,
        "coupons_modified": coupons_modified,
        "claim_rows_changed": claim_rows_changed,
        "claim_amount_delta_yen": claim_amount_delta_yen,
        "row_changes_by_table": row_changes_by_table,
    }


def compute_direct_sql_baseline(
    original_raw: dict[str, list[tuple[Any, ...]]],
    expected_raw: dict[str, list[tuple[Any, ...]]],
    direct_fixed_baskets: set[int],
) -> dict[str, Any]:
    """Simulate a manual 1-hop direct SQL correction (Section 5.1 & Section 6):
    Fixes `price` / `coupons` and recalculates ONLY the directly impacted baskets'
    `basket_line` and `basket_total`, leaving downstream tables (`points_ledger`,
    `member_tier`, `tier_coupon`, `manufacturer_claim`, and downstream cascading
    baskets) untouched. Counts residual mismatched rows per table.
    """
    orig = normalize_snapshot(original_raw)
    exp = normalize_snapshot(expected_raw)

    patched = {t: list(rows) for t, rows in orig.items()}
    # 1-hop manual fix: update price & coupons, plus directly affected baskets' lines & totals
    patched["price"] = list(exp["price"])
    patched["coupons"] = list(exp["coupons"])

    exp_bl_by_b = defaultdict(list)
    for r in exp["basket_line"]:
        exp_bl_by_b[r[0]].append(r)
    exp_bt_by_b = {r[0]: r for r in exp["basket_total"]}

    patched["basket_line"] = [
        r for r in orig["basket_line"] if r[0] not in direct_fixed_baskets
    ] + [
        r for b in direct_fixed_baskets for r in exp_bl_by_b.get(b, [])
    ]
    patched["basket_total"] = [
        r for r in orig["basket_total"] if r[0] not in direct_fixed_baskets
    ] + [
        exp_bt_by_b[b] for b in direct_fixed_baskets if b in exp_bt_by_b
    ]

    diff = compare_snapshots(exp, patched)
    residual_by_table = {
        t: diff["tables"][t]["mismatch_count"]
        for t in DERIVED_TABLES
    }
    return {
        "direct_fixed_baskets": len(direct_fixed_baskets),
        "residual_total_mismatches": diff["total_mismatches"],
        "residual_by_table": residual_by_table,
    }
