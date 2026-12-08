"""Formal transitive dependency closure estimator over Ultraverse .ultstatelog
(Section 5.1 & Section 8 `형식 의존(추이적)`).
"""
from __future__ import annotations

from collections import defaultdict
from pathlib import Path
import struct
from typing import Any


def parse_statelog(statelog_path: Path, pb_module: Any) -> list[dict[str, Any]]:
    header_struct = struct.Struct("<QQiBBQ")
    txns: list[dict[str, Any]] = []
    with statelog_path.open("rb") as f:
        while data := f.read(header_struct.size):
            _, gid, _, _, _, end = header_struct.unpack(data)
            txn = pb_module.Transaction.FromString(f.read(end - f.tell()))
            read_cols: set[str] = set()
            write_cols: set[str] = set()
            read_keys: dict[str, set[str]] = defaultdict(set)
            write_keys: dict[str, set[str]] = defaultdict(set)
            calls: list[str] = []

            for q in txn.queries:
                stmt = q.statement.strip()
                if stmt.upper().startswith("CALL "):
                    calls.append(stmt)
                for c in q.read_columns:
                    read_cols.add(c.lower())
                for c in q.write_columns:
                    write_cols.add(c.lower())
                for item in q.read_set:
                    name = item.name.lower()
                    for v in _item_values(item):
                        read_keys[name].add(v)
                for item in q.write_set:
                    name = item.name.lower()
                    for v in _item_values(item):
                        write_keys[name].add(v)

            txns.append({
                "gid": gid,
                "call": calls[0] if calls else "",
                "read_columns": sorted(read_cols),
                "write_columns": sorted(write_cols),
                "read_keys": {k: sorted(v) for k, v in read_keys.items()},
                "write_keys": {k: sorted(v) for k, v in write_keys.items()},
            })
    return txns


def _item_values(item: Any) -> list[str]:
    if getattr(item, "function_type", 0) == 9:  # FUNCTION_WILDCARD
        return ["*"]
    vals: list[str] = []
    for d in getattr(item, "data_list", []):
        vals.append(_data_str(d))
    for arg in getattr(item, "arg_list", []):
        vals.extend(_item_values(arg))
    for sub in getattr(item, "sub_query_list", []):
        vals.extend(_item_values(sub))
    return vals


def _data_str(d: Any) -> str:
    which = d.WhichOneof("value")
    if which == "int_value":
        return str(d.int_value)
    if which == "uint_value":
        return str(d.uint_value)
    if which == "double_value":
        return str(d.double_value)
    if which == "string_value":
        v = d.string_value
        return v.decode("utf-8", "ignore") if isinstance(v, bytes) else str(v)
    return "*"


def estimate_formal_transitive_deps(
    txns: list[dict[str, Any]],
    target_gids: set[int],
    extra_seed_keys: dict[str, set[str]] | None = None,
    extra_seed_columns: set[str] | None = None,
    alias_map: dict[str, str] | None = None,
    composite_groups: list[tuple[str, ...]] | None = None,
    allowed_keys: set[str] | None = None,
) -> set[int]:
    """Compute exact formal transitive R/W dependency closure (column + key-level)
    forward in GID order starting from `target_gids`.
    """
    alias_map = alias_map or {}
    composite_groups = composite_groups or []
    composite_cols = {c for g in composite_groups for c in g}

    def canon(col: str) -> str:
        c = col.lower()
        return alias_map.get(c, c)

    tainted_cols: set[str] = set(extra_seed_columns or set())
    tainted_keys: dict[str, set[str]] = defaultdict(set)
    for k, vs in (extra_seed_keys or {}).items():
        ck = canon(k)
        if allowed_keys is None or ck in allowed_keys:
            tainted_keys[ck].update(vs)

    selected: set[int] = set()
    min_target = min(target_gids) if target_gids else 0

    for t in txns:
        gid = t["gid"]
        if gid < min_target:
            continue

        r_cols = set(t["read_columns"])
        w_cols = set(t["write_columns"])
        acc_cols = r_cols | w_cols

        r_keys: dict[str, set[str]] = defaultdict(set)
        for k, vs in t["read_keys"].items():
            ck = canon(k)
            if allowed_keys is None or ck in allowed_keys:
                r_keys[ck].update(vs)
        w_keys: dict[str, set[str]] = defaultdict(set)
        for k, vs in t["write_keys"].items():
            ck = canon(k)
            if allowed_keys is None or ck in allowed_keys:
                w_keys[ck].update(vs)

        if gid in target_gids:
            tainted_cols.update(w_cols)
            for k, vs in w_keys.items():
                tainted_keys[k].update(vs)
            continue

        # Must be column-related
        if not (acc_cols & tainted_cols):
            continue

        # Check key intersection (composite AND, independent OR)
        key_hit = False
        for group in composite_groups:
            if all(
                (r_keys.get(g, set()) | w_keys.get(g, set())) & tainted_keys.get(g, set())
                or ("*" in tainted_keys.get(g, set()) and bool(r_keys.get(g) or w_keys.get(g)))
                for g in group
            ):
                key_hit = True
                break

        if not key_hit:
            for k, vs in (list(r_keys.items()) + list(w_keys.items())):
                if k in composite_cols:
                    continue
                tk = tainted_keys.get(k)
                if not tk:
                    continue
                if "*" in tk or "*" in vs or (vs & tk):
                    key_hit = True
                    break

        if key_hit:
            selected.add(gid)
            tainted_cols.update(w_cols)
            for k, vs in w_keys.items():
                tainted_keys[k].update(vs)

    return selected
