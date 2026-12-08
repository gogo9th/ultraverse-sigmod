"""Independent pure-Python oracle implementing the exact 7 retail loyalty procedures.

Used to verify bit-exact equivalence against MySQL execution, selective replay,
and full replay (Section 4 & Section 6 of Ultraverse_retail_experiment_plan.docx).
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

DERIVED_TABLES = [
    "price",
    "coupons",
    "basket_line",
    "basket_total",
    "points_ledger",
    "member_tier",
    "tier_coupon",
    "manufacturer_claim",
]


def dec2(val: str | Decimal | float) -> Decimal:
    return Decimal(str(val)).quantize(Decimal("0.01"))


@dataclass
class RetailOracle:
    # Static inputs
    products: dict[int, tuple[int, str, str, int]] = field(default_factory=dict)
    bg_price: dict[tuple[int, str], tuple[int, Decimal]] = field(default_factory=dict)
    basket_input: dict[int, list[tuple[int, int, int]]] = field(default_factory=dict)  # basket_id -> [(line_no, prod, qty)]
    coupon_presented: set[tuple[int, int, int]] = field(default_factory=set)  # (basket_id, coupon_upc, hh_id)

    # Mutable state (mirrored to MySQL tables)
    price: dict[tuple[int, int, str], tuple[str, int, Decimal]] = field(default_factory=dict)  # (prod, store, valid_from) -> (valid_to, unit_price, tax_rate)
    coupons: dict[tuple[int, int], tuple[int, int, int]] = field(default_factory=dict)  # (upc, prod) -> (campaign_id, mfg_id, disc_amount)
    basket_line: dict[tuple[int, int], list[Any]] = field(default_factory=dict)  # (basket_id, line_no) -> row list
    basket_total: dict[int, list[Any]] = field(default_factory=dict)  # basket_id -> row list
    points_ledger: dict[int, tuple[int, int, str, int]] = field(default_factory=dict)
    member_tier: dict[tuple[int, str], tuple[int, str, str, int]] = field(default_factory=dict)
    tier_coupon: dict[int, tuple[int, int, str, int | None, str | None, int, Decimal, str]] = field(default_factory=dict)
    manufacturer_claim: dict[int, tuple[int, int, str, int, int, int]] = field(default_factory=dict)

    # Auxiliary indexes for fast O(1) oracle execution
    _lines_by_basket: dict[int, list[int]] = field(default_factory=lambda: defaultdict(list))
    _coupons_by_upc: dict[int, dict[int, tuple[int, int, int]]] = field(default_factory=lambda: defaultdict(dict))
    _totals_by_hh_ym: dict[tuple[int, str], list[int]] = field(default_factory=lambda: defaultdict(list))
    _price_by_prod_store: dict[tuple[int, int], dict[str, tuple[str, int, Decimal]]] = field(default_factory=lambda: defaultdict(dict))

    def clone(self) -> "RetailOracle":
        """Fast clone that shares immutable static inputs and copies only mutable state."""
        cloned = RetailOracle(
            products=self.products,
            bg_price=self.bg_price,
            basket_input=self.basket_input,
            coupon_presented=self.coupon_presented,
            price=dict(self.price),
            coupons=dict(self.coupons),
            basket_line={k: list(v) for k, v in self.basket_line.items()},
            basket_total={k: list(v) for k, v in self.basket_total.items()},
            points_ledger=dict(self.points_ledger),
            member_tier=dict(self.member_tier),
            tier_coupon=dict(self.tier_coupon),
            manufacturer_claim=dict(self.manufacturer_claim),
            _lines_by_basket=defaultdict(list, {k: list(v) for k, v in self._lines_by_basket.items()}),
            _coupons_by_upc=defaultdict(dict, {k: dict(v) for k, v in self._coupons_by_upc.items()}),
            _totals_by_hh_ym=defaultdict(list, {k: list(v) for k, v in self._totals_by_hh_ym.items()}),
            _price_by_prod_store=defaultdict(dict, {k: dict(v) for k, v in self._price_by_prod_store.items()}),
        )
        return cloned

    @classmethod
    def from_duckdb(cls, db_path: Path) -> "RetailOracle":
        con = duckdb.connect(str(db_path), read_only=True)
        oracle = cls()
        for pid, mfg, dept, cat, is_food in con.execute("SELECT * FROM products").fetchall():
            oracle.products[int(pid)] = (int(mfg), str(dept), str(cat), int(is_food))
        for pid, ym, unit_price, tax_rate in con.execute("SELECT * FROM bg_price").fetchall():
            oracle.bg_price[(int(pid), str(ym))] = (int(unit_price), dec2(tax_rate))
        for b_id, line_no, _hh, _st, _sd, _ym, pid, qty in con.execute(
            "SELECT * FROM basket_input ORDER BY basket_id, line_no"
        ).fetchall():
            oracle.basket_input.setdefault(int(b_id), []).append((int(line_no), int(pid), int(qty)))
        for b_id, upc, hh_id, _is_tier in con.execute("SELECT * FROM coupon_presented").fetchall():
            oracle.coupon_presented.add((int(b_id), int(upc), int(hh_id)))
        for upc, pid, cid, mfg, disc in con.execute("SELECT * FROM coupons").fetchall():
            oracle.coupons[(int(upc), int(pid))] = (int(cid), int(mfg), int(disc))
            oracle._coupons_by_upc[int(upc)][int(pid)] = (int(cid), int(mfg), int(disc))
        con.close()
        return oracle

    def load_price(self, store_id: int, product_id: int, valid_from: str, valid_to: str, unit_price: int, tax_rate: str) -> None:
        p = int(product_id)
        s = int(store_id)
        vf = str(valid_from)
        entry = (str(valid_to), int(unit_price), dec2(tax_rate))
        self.price[(p, s, vf)] = entry
        self._price_by_prod_store[(p, s)][vf] = entry

    def update_coupon_discount(self, coupon_upc: int, new_disc: int) -> None:
        upc = int(coupon_upc)
        for pid, (cid, mfg, _old) in list(self._coupons_by_upc.get(upc, {}).items()):
            self.coupons[(upc, pid)] = (cid, mfg, int(new_disc))
            self._coupons_by_upc[upc][pid] = (cid, mfg, int(new_disc))

    def checkout(
        self,
        basket_id: int,
        hh_id: int,
        store_id: int,
        sale_date: str,
        ym: str,
        rice_prod: int,
        rice_qty: int,
    ) -> None:
        b_id = int(basket_id)
        hh = int(hh_id)
        st = int(store_id)
        sd = str(sale_date)
        ym_s = str(ym)
        r_prod = int(rice_prod)
        r_qty = int(rice_qty)

        in_lines = self.basket_input.get(b_id, [])
        for line_no, pid, qty in in_lines:
            unit_price, tax_rate = self.bg_price[(pid, ym_s)]
            dept = self.products[pid][1]
            row = [
                b_id, line_no, hh, st, ym_s, pid, dept, qty,
                unit_price, qty * unit_price, 0, 0, tax_rate,
            ]
            self.basket_line[(b_id, line_no)] = row
            self._lines_by_basket[b_id].append(line_no)

        if r_prod > 0:
            rice_line_no = len(in_lines) + 1
            # Effective price with highest valid_from <= sale_date <= valid_to
            best_vf = None
            best_val = None
            for vf, (vt, u_price, t_rate) in self._price_by_prod_store.get((r_prod, st), {}).items():
                if vf <= sd <= vt:
                    if best_vf is None or vf > best_vf:
                        best_vf = vf
                        best_val = (u_price, t_rate)
            if best_val is None:
                raise RuntimeError(f"Oracle missing price for product={r_prod}, store={st}, date={sd}")
            r_price, r_tax = best_val
            row = [
                b_id, rice_line_no, hh, st, ym_s, r_prod, "RICE", r_qty,
                r_price, r_qty * r_price, 0, 0, r_tax,
            ]
            self.basket_line[(b_id, rice_line_no)] = row
            self._lines_by_basket[b_id].append(rice_line_no)

        sub8 = 0
        sub10 = 0
        for ln in self._lines_by_basket[b_id]:
            row = self.basket_line[(b_id, ln)]
            if row[12] == Decimal("0.08"):
                sub8 += row[9]
            elif row[12] == Decimal("0.10"):
                sub10 += row[9]
        subtotal = sub8 + sub10
        tax = (sub8 * 8) // 100 + (sub10 * 10) // 100
        total = subtotal + tax
        self.basket_total[b_id] = [b_id, hh, st, sd, ym_s, subtotal, 0, tax, total]
        self._totals_by_hh_ym[(hh, ym_s)].append(b_id)

    def redeem_coupon(self, basket_id: int, hh_id: int, coupon_upc: int, is_tier: int) -> None:
        b_id = int(basket_id)
        hh = int(hh_id)
        upc = int(coupon_upc)
        if (b_id, upc, hh) not in self.coupon_presented:
            return

        apply_disc = 0
        if int(is_tier) == 1:
            tc = self.tier_coupon.get(upc)
            if tc is not None and tc[1] == hh:
                scope_dept = tc[4]
                disc_amount = tc[5]
                disc_rate = tc[6]
                matching_lines = [
                    ln for ln in self._lines_by_basket.get(b_id, [])
                    if self.basket_line[(b_id, ln)][6] == scope_dept
                ]
                if matching_lines:
                    target_ln = min(matching_lines)
                    row = self.basket_line[(b_id, target_ln)]
                    avail = row[9] - row[10]
                    if disc_amount > 0:
                        apply_disc = disc_amount
                    else:
                        pct = int((disc_rate * 100).to_integral_value())
                        apply_disc = (row[9] * pct) // 100
                    if apply_disc > avail:
                        apply_disc = avail
                    if apply_disc > 0:
                        row[10] += apply_disc
        else:
            cmap = self._coupons_by_upc.get(upc)
            if cmap:
                matching_lines = [
                    ln for ln in self._lines_by_basket.get(b_id, [])
                    if self.basket_line[(b_id, ln)][5] in cmap
                ]
                if matching_lines:
                    target_ln = min(matching_lines)
                    row = self.basket_line[(b_id, target_ln)]
                    _cid, mfg_id, disc_amount = cmap[row[5]]
                    avail = row[9] - row[10]
                    apply_disc = min(disc_amount, avail)
                    if apply_disc > 0:
                        row[10] += apply_disc
                        row[11] = mfg_id

        if apply_disc > 0:
            subtotal = 0
            total_disc = 0
            net8 = 0
            net10 = 0
            for ln in self._lines_by_basket[b_id]:
                row = self.basket_line[(b_id, ln)]
                subtotal += row[9]
                total_disc += row[10]
                net = row[9] - row[10]
                if row[12] == Decimal("0.08"):
                    net8 += net
                elif row[12] == Decimal("0.10"):
                    net10 += net
            tax = (net8 * 8) // 100 + (net10 * 10) // 100
            total = subtotal - total_disc + tax
            bt = self.basket_total[b_id]
            bt[6] = total_disc
            bt[7] = tax
            bt[8] = total

    def accrue_points(self, basket_id: int, hh_id: int, prev_ym: str, cur_ym: str) -> None:
        b_id = int(basket_id)
        hh = int(hh_id)
        total = self.basket_total[b_id][8]
        prev = self.member_tier.get((hh, str(prev_ym)))
        tier = prev[2] if prev is not None else "Bronze"
        rate_milli = 10 if tier == "Gold" else 5
        pts = (total * rate_milli) // 1000
        self.points_ledger[b_id] = (b_id, hh, str(cur_ym), pts)

    def evaluate_tier(self, hh_id: int, ym: str) -> None:
        hh = int(hh_id)
        ym_s = str(ym)
        spend = sum(self.basket_total[b_id][8] for b_id in self._totals_by_hh_ym.get((hh, ym_s), []))
        if spend >= 50000:
            tier = "Gold"
        elif spend >= 20000:
            tier = "Silver"
        else:
            tier = "Bronze"
        self.member_tier[(hh, ym_s)] = (hh, ym_s, tier, spend)

    def issue_tier_coupon(
        self,
        hh_id: int,
        ym: str,
        valid_to: str,
        rice_coupon_upc: int,
        food_coupon_upc: int,
    ) -> None:
        hh = int(hh_id)
        ym_s = str(ym)
        tier = self.member_tier[(hh, ym_s)][2]
        if tier == "Gold":
            self.tier_coupon[int(rice_coupon_upc)] = (
                int(rice_coupon_upc), hh, ym_s, None, "RICE", 300, Decimal("0.00"), str(valid_to)
            )
            self.tier_coupon[int(food_coupon_upc)] = (
                int(food_coupon_upc), hh, ym_s, None, "GROCERY", 0, Decimal("0.05"), str(valid_to)
            )
        elif tier == "Silver":
            self.tier_coupon[int(rice_coupon_upc)] = (
                int(rice_coupon_upc), hh, ym_s, None, "RICE", 150, Decimal("0.00"), str(valid_to)
            )

    def clear_claims(self, claim_id: int, manufacturer_id: int, ym: str, basket_id: int, coupon_upc: int) -> None:
        mfg = int(manufacturer_id)
        ym_s = str(ym)
        b_id = int(basket_id)
        amt = 0
        for ln in self._lines_by_basket.get(b_id, []):
            row = self.basket_line[(b_id, ln)]
            if row[11] == mfg and row[4] == ym_s:
                amt += row[10]
        if amt > 0:
            self.manufacturer_claim[int(claim_id)] = (int(claim_id), mfg, ym_s, b_id, int(coupon_upc), amt)

    def execute_call(self, proc_name: str, args: list[Any]) -> None:
        if proc_name == "load_price":
            self.load_price(*args)
        elif proc_name == "checkout":
            self.checkout(*args)
        elif proc_name == "redeem_coupon":
            self.redeem_coupon(*args)
        elif proc_name == "accrue_points":
            self.accrue_points(*args)
        elif proc_name == "evaluate_tier":
            self.evaluate_tier(*args)
        elif proc_name == "issue_tier_coupon":
            self.issue_tier_coupon(*args)
        elif proc_name == "clear_claims":
            self.clear_claims(*args)
        elif proc_name == "__update_coupon_disc":
            self.update_coupon_discount(*args)
        else:
            raise ValueError(f"Unknown oracle procedure: {proc_name}")

    def snapshot(self) -> dict[str, list[tuple[Any, ...]]]:
        return {
            "price": sorted(
                (p, s, vf, vt, up, tr)
                for (p, s, vf), (vt, up, tr) in self.price.items()
            ),
            "coupons": sorted(
                (upc, pid, cid, mfg, disc)
                for (upc, pid), (cid, mfg, disc) in self.coupons.items()
            ),
            "basket_line": sorted(tuple(row) for row in self.basket_line.values()),
            "basket_total": sorted(tuple(row) for row in self.basket_total.values()),
            "points_ledger": sorted(self.points_ledger.values()),
            "member_tier": sorted(self.member_tier.values()),
            "tier_coupon": sorted(self.tier_coupon.values()),
            "manufacturer_claim": sorted(self.manufacturer_claim.values()),
        }


def save_snapshot_duckdb(snapshot: dict[str, list[tuple[Any, ...]]], out_path: Path) -> None:
    if out_path.exists():
        out_path.unlink()
    con = duckdb.connect(str(out_path))
    schemas = {
        "price": "product_id INTEGER, store_id INTEGER, valid_from VARCHAR, valid_to VARCHAR, unit_price INTEGER, tax_rate VARCHAR",
        "coupons": "coupon_upc BIGINT, product_id INTEGER, campaign_id INTEGER, manufacturer_id INTEGER, disc_amount INTEGER",
        "basket_line": "basket_id BIGINT, line_no INTEGER, household_id INTEGER, store_id INTEGER, ym VARCHAR, product_id INTEGER, department VARCHAR, quantity INTEGER, unit_price INTEGER, line_amount INTEGER, coupon_disc INTEGER, claim_manufacturer_id INTEGER, tax_rate VARCHAR",
        "basket_total": "basket_id BIGINT, household_id INTEGER, store_id INTEGER, sale_date VARCHAR, ym VARCHAR, subtotal INTEGER, discount INTEGER, tax INTEGER, total INTEGER",
        "points_ledger": "basket_id BIGINT, household_id INTEGER, ym VARCHAR, points INTEGER",
        "member_tier": "household_id INTEGER, ym VARCHAR, tier VARCHAR, qualifying_spend INTEGER",
        "tier_coupon": "coupon_upc BIGINT, household_id INTEGER, ym VARCHAR, scope_product_id INTEGER, scope_department VARCHAR, disc_amount INTEGER, disc_rate VARCHAR, valid_to VARCHAR",
        "manufacturer_claim": "claim_id BIGINT, manufacturer_id INTEGER, ym VARCHAR, basket_id BIGINT, coupon_upc BIGINT, amount INTEGER",
    }
    for table, cols in schemas.items():
        con.execute(f"CREATE TABLE {table} ({cols})")
        rows = snapshot.get(table, [])
        if rows:
            import pandas as pd

            col_names = [c.strip().split()[0] for c in cols.split(",")]
            conv = [
                tuple(str(v) if isinstance(v, Decimal) else v for v in r)
                for r in rows
            ]
            df = pd.DataFrame(conv, columns=col_names)
            con.register("_tmp_snap_df", df)
            con.execute(f"INSERT INTO {table} SELECT * FROM _tmp_snap_df")
            con.unregister("_tmp_snap_df")
    con.close()
