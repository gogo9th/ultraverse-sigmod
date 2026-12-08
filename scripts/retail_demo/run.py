"""End-to-end runner for the Ultraverse Retail Loyalty Retroactive Operation Experiment.

Implements Sections 4, 5, 6, 7, and 8 of Ultraverse_retail_experiment_plan.docx:
- Isolated local MySQL 8.4 with ROW/FULL binlogs & BLACKHOLE procedure hints
- Bit-exact verification against independent pure-Python oracle (oracle.py)
- Two Ultraverse selection modes compared side-by-side:
    1) column_only (disableRowPruning=true,  transitiveRowSelection=false)
    2) ultraverse  (disableRowPruning=false, transitiveRowSelection=true)
- Full-replay timing and state comparison
- Formal transitive R/W dependency closure (dep_estimate.py)
- Lineage breakdown and Direct SQL 1-hop baseline (compare_states.py)
- Section 8 Markdown + JSON report generation
"""
from __future__ import annotations

import argparse
from collections import Counter
import copy
from dataclasses import dataclass
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import time
from typing import Any

import duckdb
import pymysql

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(HERE))

from compare_states import (
    compare_snapshots,
    compute_direct_sql_baseline,
    compute_lineage_report,
    snapshot_hashes,
)
from dep_estimate import estimate_formal_transitive_deps, parse_statelog
from gen_workload import ScenarioSpec, build_all_scenarios
from oracle import DERIVED_TABLES, RetailOracle, save_snapshot_duckdb

PASSWORD = "retail_demo_local_only"
DB_NAME = "retail_demo"

KEY_COLUMNS = [
    "price.store_id+price.product_id",
    "member_tier.household_id",
    "basket_total.basket_id",
    "coupons.coupon_upc",
]

# Ultraverse columnAliases format: alias_column -> [canonical_key_column]
COLUMN_ALIASES = {
    "basket_line.household_id": ["member_tier.household_id"],
    "basket_total.household_id": ["member_tier.household_id"],
    "points_ledger.household_id": ["member_tier.household_id"],
    "tier_coupon.household_id": ["member_tier.household_id"],
    "coupon_presented.household_id": ["member_tier.household_id"],
    "basket_line.basket_id": ["basket_total.basket_id"],
    "points_ledger.basket_id": ["basket_total.basket_id"],
    "coupon_presented.basket_id": ["basket_total.basket_id"],
    "manufacturer_claim.basket_id": ["basket_total.basket_id"],
    "tier_coupon.coupon_upc": ["coupons.coupon_upc"],
    "coupon_presented.coupon_upc": ["coupons.coupon_upc"],
}

FLAT_ALIAS_MAP = {
    alias.lower(): targets[0].lower()
    for alias, targets in COLUMN_ALIASES.items()
    if targets
}


def json_write(path: Path, data: Any) -> None:
    path.write_text(json.dumps(data, indent=2, default=str, ensure_ascii=False) + "\n", encoding="utf-8")


def extract_procdefs(proc_sql_path: Path, dst_dir: Path) -> None:
    dst_dir.mkdir(parents=True, exist_ok=True)
    text = proc_sql_path.read_text(encoding="utf-8")
    pattern = re.compile(r"CREATE\s+PROCEDURE\s+(\w+)(.*?)END\$\$", re.S | re.I)
    matches = pattern.findall(text)
    if len(matches) < 7:
        raise RuntimeError(f"Expected 7 procedures in {proc_sql_path}, found {len(matches)}")
    for name, body in matches:
        (dst_dir / f"{name}.sql").write_text(f"CREATE PROCEDURE {name}{body}END\n", encoding="utf-8")


def compute_oracle_states(
    db_path: Path,
    scenario: ScenarioSpec,
    pre_oracle: RetailOracle | None = None,
) -> tuple[dict[str, list[tuple[Any, ...]]], dict[str, list[tuple[Any, ...]]], int]:
    """Run independent Python oracle for faulty and corrected histories and count
    exact value-changed post-checkpoint transactions.
    """
    if pre_oracle is None:
        pre_oracle = RetailOracle.from_duckdb(db_path)
        for proc, args in scenario.pre_calls:
            pre_oracle.execute_call(proc, args)

    faulty_oracle = pre_oracle.clone()
    corr_oracle = pre_oracle.clone()

    # Execute prepend oracle calls at prepend_index == 0 when there is no rollback (S2)
    if scenario.prepend_index == 0 and not scenario.rollback_indices:
        for proc, args in scenario.prepend_oracle_calls:
            corr_oracle.execute_call(proc, args)

    rollback_set = set(scenario.rollback_indices)
    value_changed_tx = 0

    def tx_effect_key(oracle: RetailOracle, proc: str, args: list[Any]) -> Any:
        if proc == "load_price":
            return oracle.price.get((int(args[1]), int(args[0]), str(args[2])))
        if proc == "checkout":
            b = int(args[0])
            return (
                tuple(tuple(oracle.basket_line[(b, ln)]) for ln in oracle._lines_by_basket.get(b, [])),
                tuple(oracle.basket_total[b]) if b in oracle.basket_total else None,
            )
        if proc == "redeem_coupon":
            b = int(args[0])
            return (
                tuple(tuple(oracle.basket_line[(b, ln)]) for ln in oracle._lines_by_basket.get(b, [])),
                tuple(oracle.basket_total[b]) if b in oracle.basket_total else None,
            )
        if proc == "accrue_points":
            return oracle.points_ledger.get(int(args[0]))
        if proc == "evaluate_tier":
            return oracle.member_tier.get((int(args[0]), str(args[1])))
        if proc == "issue_tier_coupon":
            return (oracle.tier_coupon.get(int(args[3])), oracle.tier_coupon.get(int(args[4])))
        if proc == "clear_claims":
            return oracle.manufacturer_claim.get(int(args[0]))
        return None

    for idx, (proc, args) in enumerate(scenario.faulty_post_calls):
        faulty_oracle.execute_call(proc, args)
        if idx in rollback_set:
            if scenario.prepend_index == idx:
                for p2, a2 in scenario.prepend_oracle_calls:
                    corr_oracle.execute_call(p2, a2)
            continue
        if scenario.prepend_index == idx and idx != 0:
            for p2, a2 in scenario.prepend_oracle_calls:
                corr_oracle.execute_call(p2, a2)
        corr_oracle.execute_call(proc, args)
        if tx_effect_key(faulty_oracle, proc, args) != tx_effect_key(corr_oracle, proc, args):
            value_changed_tx += 1

    return faulty_oracle.snapshot(), corr_oracle.snapshot(), value_changed_tx


@dataclass
class SharedFaultyState:
    shared_dir: Path
    latest_sql: Path
    mysql_original: dict[str, list[tuple[Any, ...]]]
    txns: list[dict[str, Any]]
    faulty_post_calls: list[tuple[str, list[Any]]]
    faulty_exec_wall: float
    statelogd_wall: float
    make_cluster_wall: float
    prepare_common_time: float
    prepare_common_wall: float


class RetailRunner:
    def __init__(
        self,
        data_dir: Path,
        output_dir: Path,
        threads: int,
        keep_tmp: bool = False,
        skip_oracle: bool = False,
        modes: list[str] | None = None,
    ):
        self.data_dir = data_dir.resolve()
        self.output_dir = output_dir.resolve()
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.threads = threads
        self.keep_tmp = keep_tmp
        self.skip_oracle = skip_oracle
        self.enabled_modes = modes or ["column_only", "ultraverse"]

        # Keep MySQL runtime files in /tmp (AppArmor allows /tmp/**, short socket path < 100 chars)
        self.work_dir = Path(f"/tmp/ult_retail_{os.getpid()}")
        if self.work_dir.exists():
            shutil.rmtree(self.work_dir)
        self.work_dir.mkdir(parents=True)
        self.work_dir.chmod(0o700)

        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.socket_path = str(self.work_dir / "mysql.sock")
        self.env = dict(
            os.environ,
            GOTOOLCHAIN="go1.25.6",
            GOCACHE="/tmp/go-build-cache",
            GOMODCACHE="/tmp/go-mod-cache",
            GOPATH="/tmp/go",
            MYSQL_BIN_PATH="/usr/bin",
        )
        self.env.pop("MYSQL_TCP_PORT", None)
        self.server: subprocess.Popen[bytes] | None = None
        self.server_log = None
        self.conn: pymysql.Connection | None = None
        self.pb = None

    def cmd(self, name: str, argv: list[Any], *, cwd: Path | None = None, data: str | None = None, env: dict[str, str] | None = None, log_dir: Path | None = None) -> float:
        t0 = time.monotonic()
        ld = log_dir or self.work_dir
        log_path = ld / f"{name}.log"
        with log_path.open("w", encoding="utf-8") as log:
            res = subprocess.run(
                [str(x) for x in argv],
                cwd=str(cwd or self.work_dir),
                env=env or self.env,
                input=data,
                text=True,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        elapsed = time.monotonic() - t0
        if res.returncode != 0:
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-1500:]
            raise RuntimeError(f"Command {name} failed (rc={res.returncode}): {log_path}\n{tail}")
        return elapsed

    def query(self, sql: str, args: Any = None) -> tuple[tuple[Any, ...], ...]:
        assert self.conn is not None
        with self.conn.cursor() as c:
            c.execute(sql, args)
            rows = c.fetchall()
            while c.nextset():
                pass
            return rows

    def mysql_cli(self, name: str, sql: str, db: str | None = None, password: bool = True, log_dir: Path | None = None) -> float:
        env = dict(self.env)
        if password:
            env["MYSQL_PWD"] = PASSWORD
        argv = ["mysql", "--no-defaults", "-uroot", f"--socket={self.socket_path}"]
        if db:
            argv.append(db)
        return self.cmd(name, argv, data=sql, env=env, log_dir=log_dir)

    def dump_db(self, out_path: Path) -> None:
        env = dict(self.env, MYSQL_PWD=PASSWORD)
        with out_path.open("w", encoding="utf-8") as out:
            subprocess.run(
                [
                    "mysqldump", "--no-defaults", "-uroot", f"--socket={self.socket_path}",
                    "--routines", "--skip-comments", "--set-gtid-purged=OFF",
                    "--no-tablespaces", DB_NAME,
                ],
                env=env,
                stdout=out,
                check=True,
            )

    def start_mysql(self) -> None:
        datadir = self.work_dir / "mysql-data"
        datadir.mkdir()
        self.cmd(
            "mysql-init",
            ["/usr/sbin/mysqld", "--no-defaults", "--initialize-insecure", f"--datadir={datadir}"],
        )
        argv = [
            "/usr/sbin/mysqld", "--no-defaults",
            f"--datadir={datadir}",
            f"--socket={self.socket_path}",
            f"--port={self.port}",
            "--bind-address=127.0.0.1",
            "--mysqlx=OFF",
            f"--pid-file={self.work_dir / 'mysql.pid'}",
            "--server-id=9272",
            f"--log-bin={self.work_dir / 'server-binlog'}",
            "--binlog-format=ROW",
            "--binlog-row-metadata=FULL",
            "--binlog-row-image=FULL",
            "--binlog-checksum=NONE",
            "--binlog-rows-query-log-events=ON",
            "--log-bin-trust-function-creators=ON",
            "--innodb-flush-log-at-trx-commit=2",
            "--sync-binlog=0",
            "--innodb-buffer-pool-size=512M",
            "--max-allowed-packet=256M",
            "--character-set-server=utf8mb4",
            "--collation-server=utf8mb4_unicode_ci",
            f"--log-error={self.work_dir / 'mysql-error.log'}",
        ]
        self.server_log = (self.work_dir / "mysql-process.log").open("wb")
        self.server = subprocess.Popen(argv, stdout=self.server_log, stderr=subprocess.STDOUT)

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.server.poll() is not None:
                raise RuntimeError(f"mysqld exited early; see {self.work_dir / 'mysql-error.log'}")
            try:
                c = pymysql.connect(unix_socket=self.socket_path, user="root", password="", autocommit=True)
                c.close()
                break
            except pymysql.Error:
                time.sleep(0.2)
        else:
            raise TimeoutError("mysqld failed to become ready")

        self.mysql_cli(
            "mysql-setup",
            f"SET sql_log_bin=0;\n"
            f"ALTER USER 'root'@'localhost' IDENTIFIED BY '{PASSWORD}';\n"
            f"CREATE USER 'admin'@'localhost' IDENTIFIED BY '{PASSWORD}';\n"
            f"GRANT ALL PRIVILEGES ON *.* TO 'admin'@'localhost';\n"
            f"CREATE USER 'admin'@'127.0.0.1' IDENTIFIED BY '{PASSWORD}';\n"
            f"GRANT ALL PRIVILEGES ON *.* TO 'admin'@'127.0.0.1';\n"
            f"FLUSH PRIVILEGES;\n",
            password=False,
        )
        self.conn = pymysql.connect(
            host="127.0.0.1", port=self.port, user="root", password=PASSWORD, autocommit=True
        )
        self.query("SET sql_log_bin=0")
        engines = {r[0]: r[1] for r in self.query("SHOW ENGINES")}
        if engines.get("BLACKHOLE") not in ("YES", "DEFAULT"):
            self.query("INSTALL PLUGIN blackhole SONAME 'ha_blackhole.so'")
        self.query(f"CREATE DATABASE IF NOT EXISTS `{DB_NAME}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        self.query(f"USE `{DB_NAME}`")

        # Compile protobuf python bindings once
        proto_dir = ROOT / "src/mariadb/state/new/proto"
        self.cmd(
            "protoc",
            ["protoc", f"-I{proto_dir}", f"--python_out={self.work_dir}", proto_dir / "ultraverse_state.proto"],
        )
        spec = importlib.util.spec_from_file_location("ultraverse_state_pb2", self.work_dir / "ultraverse_state_pb2.py")
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        self.pb = mod

    def close(self) -> None:
        if self.server and self.server.poll() is None and self.conn:
            try:
                self.query("SHUTDOWN")
                self.server.wait(timeout=30)
            except Exception:
                pass
        if self.conn:
            try:
                self.conn.close()
            except Exception:
                pass
        if self.server and self.server.poll() is None:
            self.server.terminate()
            try:
                self.server.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.server.kill()
                self.server.wait()
        if self.server_log:
            self.server_log.close()
        if not self.keep_tmp and self.work_dir.exists():
            shutil.rmtree(self.work_dir, ignore_errors=True)

    def load_static_and_checkpoint(self, pre_calls: list[tuple[str, list[Any]]]) -> Path:
        print("[setup] loading schema, patched procedures, and static inputs...", flush=True)
        self.mysql_cli("schema", "SET sql_log_bin=0;\n" + (HERE / "schema.sql").read_text(), db=DB_NAME)

        patch_dir = self.work_dir / "procpatcher"
        patch_dir.mkdir(exist_ok=True)
        patched_sql = patch_dir / "procedures.patched.sql"
        helper_sql = patch_dir / "__ultraverse__helper.sql"
        self.cmd(
            "procpatcher",
            ["go", "run", ".", HERE / "procedures.sql", patched_sql],
            cwd=ROOT / "procpatcher",
        )
        assert helper_sql.exists(), "procpatcher did not emit __ultraverse__helper.sql"
        self.mysql_cli(
            "procedures",
            "SET sql_log_bin=0;\n" + helper_sql.read_text() + "\n" + patched_sql.read_text(),
            db=DB_NAME,
        )

        # Load static input tables from DuckDB
        con = duckdb.connect(str(self.data_dir / "retail_dataset.duckdb"), read_only=True)
        assert self.conn is not None
        self.query("SET sql_log_bin=0")
        for table, cols in [
            ("products", "product_id,manufacturer_id,department,product_category,is_food"),
            ("bg_price", "product_id,ym,unit_price,tax_rate"),
            ("coupons", "coupon_upc,product_id,campaign_id,manufacturer_id,disc_amount"),
            ("basket_input", "basket_id,line_no,household_id,store_id,sale_date,ym,product_id,quantity"),
            ("coupon_presented", "basket_id,coupon_upc,household_id,is_tier"),
        ]:
            rows = con.execute(f"SELECT {cols} FROM {table}").fetchall()
            if not rows:
                continue
            placeholders = ",".join(["%s"] * len(rows[0]))
            sql = f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"
            with self.conn.cursor() as c:
                for i in range(0, len(rows), 5000):
                    c.executemany(sql, rows[i : i + 5000])
        con.close()

        # Execute pre-checkpoint history (2024-04 .. 2024-09) with binlog disabled
        print(f"[setup] executing {len(pre_calls):,} pre-checkpoint CALLs (2024-04..2024-09)...", flush=True)
        t0 = time.monotonic()
        self.execute_calls(pre_calls, log_bin=False)
        print(f"[setup] pre-checkpoint completed in {time.monotonic() - t0:.2f}s", flush=True)

        checkpoint_sql = self.work_dir / "checkpoint.sql"
        self.dump_db(checkpoint_sql)
        return checkpoint_sql

    def execute_calls(self, calls: list[tuple[str, list[Any]]], *, log_bin: bool) -> float:
        assert self.conn is not None
        t0 = time.monotonic()
        self.query("SET sql_log_bin=1" if log_bin else "SET sql_log_bin=0")
        self.query("SET autocommit=0")
        with self.conn.cursor() as c:
            for i, (proc, args) in enumerate(calls):
                if proc == "__update_coupon_disc":
                    c.execute("START TRANSACTION")
                    c.execute("UPDATE coupons SET disc_amount = %s WHERE coupon_upc = %s", (args[1], args[0]))
                    c.execute("COMMIT")
                else:
                    placeholders = ",".join(["%s"] * len(args))
                    c.execute("START TRANSACTION")
                    c.execute(f"CALL {proc}({placeholders})", args)
                    while c.nextset():
                        pass
                    c.execute("COMMIT")
                if log_bin and i and i % 5000 == 0:
                    print(f"    committed {i:,} / {len(calls):,} CALLs...", flush=True)
        self.query("SET autocommit=1")
        self.query("SET sql_log_bin=0")
        return time.monotonic() - t0

    def snapshot_db(self, db_name: str = DB_NAME) -> dict[str, list[tuple[Any, ...]]]:
        snap: dict[str, list[tuple[Any, ...]]] = {}
        for t in DERIVED_TABLES:
            rows = self.query(f"SELECT * FROM `{db_name}`.`{t}`")
            snap[t] = list(rows)
        return snap

    def restore_dump(self, dump_path: Path, name: str, log_dir: Path) -> None:
        self.query("SET sql_log_bin=0")
        self.query(f"DROP DATABASE IF EXISTS `{DB_NAME}`")
        self.query(f"CREATE DATABASE `{DB_NAME}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        self.mysql_cli(name, "SET sql_log_bin=0;\n" + dump_path.read_text(encoding="utf-8"), db=DB_NAME, log_dir=log_dir)
        self.query(f"USE `{DB_NAME}`")

    def write_ultraverse_config(
        self,
        scen_dir: Path,
        filename: str,
        checkpoint_sql: Path,
        *,
        disable_row_pruning: bool,
        transitive_row_selection: bool,
        keep_intermediate: bool = False,
    ) -> Path:
        cfg = {
            "binlog": {"path": ".", "indexName": "workload.index"},
            "stateLog": {"path": ".", "name": "retail"},
            "keyColumns": KEY_COLUMNS,
            "columnAliases": COLUMN_ALIASES,
            "database": {
                "host": "127.0.0.1",
                "port": self.port,
                "name": DB_NAME,
                "username": "admin",
                "password": PASSWORD,
            },
            "statelogd": {
                "threadCount": 0,
                "oneshotMode": True,
                "procedureLogPath": "",
                "developmentFlags": [],
            },
            "stateChange": {
                "threadCount": self.threads,
                "backupFile": str(checkpoint_sql),
                "keepIntermediateDatabase": keep_intermediate,
                "rangeComparisonMethod": "eqonly",
                "disableRowPruning": disable_row_pruning,
                "transitiveRowSelection": transitive_row_selection,
            },
        }
        p = scen_dir / filename
        json_write(p, cfg)
        return p

    def run_db_state_change(self, scen_dir: Path, name: str, cfg_path: Path, action: str, replay_from: int | None = 0) -> tuple[dict[str, Any], float]:
        report_path = scen_dir / f"{name}.report.json"
        env = dict(self.env, ULTRAVERSE_REPORT_NAME=str(report_path))
        argv: list[Any] = [ROOT / "build/src/db_state_change"]
        if replay_from is not None:
            argv += ["--replay-from", str(replay_from)]
        argv += [cfg_path, action]
        wall = self.cmd(name, argv, cwd=scen_dir, env=env, log_dir=scen_dir)
        log_text = (scen_dir / f"{name}.log").read_text(encoding="utf-8", errors="replace")
        err_lines = [ln for ln in log_text.splitlines() if re.search(r"\[error\]|execution failed|exception occurred", ln, re.I)]
        if err_lines:
            print(f"    [{name}] ERROR LINES ({len(err_lines)}):\n" + "\n".join(err_lines[:15]), flush=True)
            raise RuntimeError(f"{name}: Ultraverse logged {len(err_lines)} error(s); inspect {scen_dir / (name + '.log')}")
        report = json.loads(report_path.read_text(encoding="utf-8"))
        return report, wall

    def build_shared_faulty_state(
        self,
        faulty_post_calls: list[tuple[str, list[Any]]],
        checkpoint_sql: Path,
    ) -> SharedFaultyState:
        """Execute the shared faulty post-checkpoint workload ONCE with binlog ON,
        then run statelogd and make_cluster ONCE so S1, S2, and S3 all reuse the
        exact same .ultstatelog, .ultindex, .ultcluster, and latest.sql.
        """
        print("\n==================== Shared Faulty DB Setup (S1 + S2 + S3) ====================", flush=True)
        shared_dir = self.work_dir / "shared"
        shared_dir.mkdir(parents=True, exist_ok=True)
        extract_procdefs(HERE / "procedures.sql", shared_dir / "procdef")

        # 1) Restore checkpoint and execute combined faulty post-checkpoint workload with binlog ON
        self.restore_dump(checkpoint_sql, "shared_restore_ckpt", shared_dir)
        self.query("FLUSH BINARY LOGS")
        try:
            binlog_file = self.query("SHOW BINARY LOG STATUS")[0][0]
        except Exception:
            binlog_file = self.query("SHOW MASTER STATUS")[0][0]
        print(f"[shared] executing {len(faulty_post_calls):,} faulty post-checkpoint CALLs (binlog={binlog_file})...", flush=True)
        faulty_exec_wall = self.execute_calls(faulty_post_calls, log_bin=True)
        self.query("FLUSH BINARY LOGS")
        print(f"[shared] faulty workload completed in {faulty_exec_wall:.2f}s", flush=True)

        # Copy binlog file into shared_dir and create workload.index
        shutil.copy2(self.work_dir / binlog_file, shared_dir / binlog_file)
        (shared_dir / "workload.index").write_text(f"{binlog_file}\n", encoding="utf-8")

        latest_sql = shared_dir / "latest.sql"
        self.dump_db(latest_sql)
        mysql_original = self.snapshot_db()

        # 2) Run statelogd ONCE & parse .ultstatelog
        cfg_base = self.write_ultraverse_config(
            shared_dir, "ultraverse.json", checkpoint_sql,
            disable_row_pruning=False, transitive_row_selection=False,
        )
        print("[shared] running statelogd (once for all scenarios)...", flush=True)
        statelogd_wall = self.cmd(
            "statelogd", [ROOT / "build/src/statelogd", "-c", cfg_base], cwd=shared_dir, log_dir=shared_dir
        )
        txns = parse_statelog(shared_dir / "retail.ultstatelog", self.pb)
        assert len(txns) == len(faulty_post_calls), (
            f"shared: statelogd txn count {len(txns)} != {len(faulty_post_calls)}"
        )
        print(f"[shared] statelogd completed: {len(txns):,} tx in {statelogd_wall:.2f}s", flush=True)

        # Free raw MySQL binlog copies once .ultstatelog is written
        if not self.keep_tmp:
            (shared_dir / binlog_file).unlink(missing_ok=True)
            try:
                try:
                    cur_binlog = self.query("SHOW BINARY LOG STATUS")[0][0]
                except Exception:
                    cur_binlog = self.query("SHOW MASTER STATUS")[0][0]
                self.query(f"PURGE BINARY LOGS TO '{cur_binlog}'")
            except Exception:
                pass

        # 3) Run make_cluster ONCE
        print("[shared] running db_state_change make_cluster (once for all scenarios)...", flush=True)
        _make_cluster_report, make_cluster_wall = self.run_db_state_change(
            shared_dir, "make_cluster", cfg_base, "make_cluster", replay_from=None
        )
        print(f"[shared] make_cluster completed in {make_cluster_wall:.2f}s", flush=True)

        # 4) Run prepare-common ONCE (.ultprepcommon reused across all scenarios and modes)
        print("[shared] running db_state_change prepare-common (once for all scenarios)...", flush=True)
        prep_common_report, prepare_common_wall = self.run_db_state_change(
            shared_dir, "prepare_common", cfg_base, "prepare-common", replay_from=None
        )
        prepare_common_time = float(prep_common_report.get("executionTime", prepare_common_wall))
        print(
            f"[shared] prepare-common completed in {prepare_common_time:.2f}s "
            f"(wall={prepare_common_wall:.2f}s, tx={prep_common_report.get('totalCount')})",
            flush=True,
        )

        return SharedFaultyState(
            shared_dir=shared_dir,
            latest_sql=latest_sql,
            mysql_original=mysql_original,
            txns=txns,
            faulty_post_calls=faulty_post_calls,
            faulty_exec_wall=faulty_exec_wall,
            statelogd_wall=statelogd_wall,
            make_cluster_wall=make_cluster_wall,
            prepare_common_time=prepare_common_time,
            prepare_common_wall=prepare_common_wall,
        )

    def run_scenario(
        self,
        scenario: ScenarioSpec,
        checkpoint_sql: Path,
        shared_state: SharedFaultyState,
        pre_oracle: RetailOracle | None = None,
    ) -> dict[str, Any]:
        print(f"\n==================== {scenario.title} ====================", flush=True)
        assert len(scenario.faulty_post_calls) == len(shared_state.faulty_post_calls), (
            f"{scenario.name}: faulty_post_calls mismatch with shared faulty state"
        )
        scen_dir = shared_state.shared_dir
        txns = shared_state.txns
        latest_sql = shared_state.latest_sql
        mysql_original = shared_state.mysql_original

        # 1) Independent Python Oracle for faulty and corrected states (optional via --skip-oracle)
        oracle_faulty: dict[str, list[tuple[Any, ...]]] | None = None
        oracle_expected: dict[str, list[tuple[Any, ...]]] | None = None
        value_changed_tx: int | None = None
        oracle_wall = 0.0
        if not self.skip_oracle:
            t_ora = time.monotonic()
            print(f"[{scenario.name}] running independent Python oracle...", flush=True)
            oracle_faulty, oracle_expected, value_changed_tx = compute_oracle_states(
                self.data_dir / "retail_dataset.duckdb", scenario, pre_oracle=pre_oracle
            )
            save_snapshot_duckdb(oracle_expected, self.output_dir / f"{scenario.name}_expected.duckdb")
            oracle_wall = time.monotonic() - t_ora
            print(f"[{scenario.name}] oracle completed in {oracle_wall:.2f}s (value_changed_tx={value_changed_tx})", flush=True)

            # Verify bit-exact parity: shared MySQL original == Python oracle faulty
            orig_oracle_cmp = compare_snapshots(oracle_faulty, mysql_original)
            if not orig_oracle_cmp["all_equal"]:
                json_write(self.output_dir / f"{scenario.name}_oracle_faulty_mismatch.json", orig_oracle_cmp)
                raise AssertionError(f"{scenario.name}: MySQL original != Python oracle faulty! See mismatch JSON.")
            print(f"[{scenario.name}] VERIFIED: shared MySQL original == Python oracle (bit-exact across all 8 tables!)", flush=True)

        # 2) Compute formal transitive dependency closure from shared .ultstatelog
        target_gids = set(scenario.rollback_indices)
        if scenario.prepend_index is not None and not target_gids:
            # S2: pure prepend before GID 0
            target_gids_for_formal: set[int] = set()
        else:
            target_gids_for_formal = target_gids
        canonical_keys = {
            "price.store_id",
            "price.product_id",
            "member_tier.household_id",
            "basket_total.basket_id",
            "coupons.coupon_upc",
        }
        formal_deps = estimate_formal_transitive_deps(
            txns,
            target_gids=target_gids_for_formal,
            extra_seed_keys=scenario.seed_keys,
            extra_seed_columns=scenario.seed_columns,
            alias_map=FLAT_ALIAS_MAP,
            composite_groups=[("price.store_id", "price.product_id")],
            allowed_keys=canonical_keys,
        )
        print(
            f"[{scenario.name}] reusing shared state log ({len(txns):,} tx), "
            f"formal_transitive_deps={len(formal_deps)}, value_changed_tx={value_changed_tx}",
            flush=True,
        )

        # Prepare action string & scenario-specific prepend SQL file if needed
        action_parts: list[str] = []
        if scenario.rollback_indices:
            action_parts.append("rollback=" + ",".join(map(str, scenario.rollback_indices)))
        if scenario.prepend_index is not None and scenario.prepend_sql is not None:
            prepend_file = scen_dir / f"prepend_{scenario.name}.sql"
            prepend_file.write_text(scenario.prepend_sql, encoding="utf-8")
            action_parts.append(f"prepend={scenario.prepend_index},{prepend_file.name}")
        prepare_action = ":".join(action_parts)

        # 3) Full replay baseline (ground-truth MySQL full execution from checkpoint)
        print(f"[{scenario.name}] running full-replay baseline...", flush=True)
        if scenario.prepend_sql is None:
            # Pure rollback (S3): native db_state_change full-replay:rollback=<gid>
            cfg_full = self.write_ultraverse_config(
                scen_dir, f"ultraverse.{scenario.name}.full.json", checkpoint_sql,
                disable_row_pruning=False, transitive_row_selection=False, keep_intermediate=True,
            )
            full_report, full_wall = self.run_db_state_change(
                scen_dir, f"{scenario.name}_full_replay", cfg_full, f"full-replay:{prepare_action}", replay_from=None
            )
            full_db = full_report["intermediateDBName"]
            full_snap = self.snapshot_db(full_db)
            self.query(f"DROP DATABASE IF EXISTS `{full_db}`")
            if oracle_expected is not None:
                full_cmp = compare_snapshots(oracle_expected, full_snap)
                assert full_cmp["all_equal"], f"{scenario.name}: native full-replay mismatch vs oracle!"
            full_exec_time = full_report["executionTime"]
            full_exec_count = full_report["executedGidCount"]
        else:
            # Rollback + prepend: execute full corrected history from checkpoint on MySQL
            self.restore_dump(checkpoint_sql, f"{scenario.name}_restore_full", scen_dir)
            full_exec_time = self.execute_calls(scenario.corrected_post_calls, log_bin=False)
            full_snap = self.snapshot_db()
            if oracle_expected is not None:
                full_cmp = compare_snapshots(oracle_expected, full_snap)
                assert full_cmp["all_equal"], f"{scenario.name}: corrected full-replay mismatch vs oracle!"
            full_wall = full_exec_time
            full_exec_count = len(scenario.corrected_post_calls)

        expected_snap = oracle_expected if oracle_expected is not None else full_snap
        faulty_snap = oracle_faulty if oracle_faulty is not None else mysql_original
        if oracle_expected is not None:
            print(f"[{scenario.name}] VERIFIED: full-replay == Python oracle expected (time={full_exec_time:.2f}s)", flush=True)
        else:
            print(f"[{scenario.name}] full-replay ground truth built on MySQL (time={full_exec_time:.2f}s, --skip-oracle)", flush=True)

        # 4) Run enabled Ultraverse selective replay modes (reusing shared .ultstatelog/.ultcluster)
        mode_results: dict[str, Any] = {}
        all_modes = [
            ("column_only", True, False),
            ("ultraverse", False, True),
        ]
        modes = [m for m in all_modes if m[0] in self.enabled_modes]
        for mode_name, disable_pruning, transitive in modes:
            print(f"[{scenario.name}] running mode={mode_name} ({prepare_action})...", flush=True)
            self.restore_dump(latest_sql, f"{scenario.name}_restore_{mode_name}", scen_dir)
            cfg_mode = self.write_ultraverse_config(
                scen_dir, f"ultraverse.{scenario.name}.{mode_name}.json", checkpoint_sql,
                disable_row_pruning=disable_pruning,
                transitive_row_selection=transitive,
                keep_intermediate=False,
            )
            (scen_dir / "retail.ultreplayplan").unlink(missing_ok=True)
            replay_report, replay_wall = self.run_db_state_change(
                scen_dir,
                f"{scenario.name}_{mode_name}_prepare_replay",
                cfg_mode,
                f"prepare-unique:{prepare_action}:replay",
                replay_from=0,
            )
            plan_pb = self.pb.StateChangeReplayPlan.FromString((scen_dir / "retail.ultreplayplan").read_bytes())
            selected_gids = list(plan_pb.gids)
            after_snap = self.snapshot_db()
            cmp = compare_snapshots(expected_snap, after_snap)

            selected_by_proc = Counter(
                re.search(r"CALL\s+`?(\w+)", txns[g]["call"], re.I).group(1)
                for g in selected_gids
                if g < len(txns) and re.search(r"CALL\s+`?(\w+)", txns[g]["call"], re.I)
            )
            prep_unique_time = float(replay_report.get("prepareUniqueTime", 0.0))
            sql_load_time = float(replay_report.get("sqlLoadTime", 0.0))
            overlap_wall_time = float(replay_report.get("overlapWallTime", 0.0))
            mode_results[mode_name] = {
                "selected_gids": len(selected_gids),
                "prepare_time": prep_unique_time,
                "prepare_unique_time": prep_unique_time,
                "sql_load_time": sql_load_time,
                "overlap_wall_time": overlap_wall_time,
                "replay_time": replay_report["executionTime"],
                "prepare_wall": prep_unique_time,
                "prepare_unique_wall": prep_unique_time,
                "replay_wall": replay_wall,
                "executed_gid_count": replay_report.get("executedGidCount"),
                "pre_replay_gid_count": replay_report.get("preReplayGidCount"),
                "selection_counts": replay_report.get("selectionCounts", {}),
                "selected_by_procedure": dict(selected_by_proc),
                "all_equal": cmp["all_equal"],
                "total_mismatches": cmp["total_mismatches"],
                "tables": cmp["tables"],
            }
            print(
                f"    [{mode_name}] selected={len(selected_gids)}, "
                f"prepare-unique={prep_unique_time:.3f}s || loadBackup={sql_load_time:.3f}s "
                f"(overlap={overlap_wall_time:.3f}s), replay={replay_report['executionTime']:.3f}s, "
                f"bit_exact={cmp['all_equal']} (mismatches={cmp['total_mismatches']})",
                flush=True,
            )

        # 5) Lineage & Direct SQL 1-hop baseline
        lineage = compute_lineage_report(faulty_snap, expected_snap)
        direct_sql = compute_direct_sql_baseline(faulty_snap, expected_snap, scenario.direct_fixed_baskets)

        return {
            "name": scenario.name,
            "title": scenario.title,
            "metadata": scenario.metadata,
            "prepare_action": prepare_action,
            "post_checkpoint_tx": len(txns),
            "formal_transitive_deps": len(formal_deps),
            "value_changed_tx": value_changed_tx,
            "oracle_wall": oracle_wall,
            "statelogd_wall": shared_state.statelogd_wall,
            "make_cluster_wall": shared_state.make_cluster_wall,
            "prepare_common_time": shared_state.prepare_common_time,
            "prepare_common_wall": shared_state.prepare_common_wall,
            "full_replay": {
                "executed_count": full_exec_count,
                "execution_time": full_exec_time,
                "wall_time": full_wall,
                "bit_exact": True,
            },
            "modes": mode_results,
            "lineage": lineage,
            "direct_sql_baseline": direct_sql,
            "expected_hashes": snapshot_hashes(expected_snap),
        }


def render_markdown_report(
    summary: dict[str, Any],
    results: list[dict[str, Any]],
    shared_setup: dict[str, Any] | None = None,
) -> str:
    lines: list[str] = [
        "# Ultraverse 소매 로열티 소급 연산 실험 보고서",
        "",
        "dunnhumby *The Complete Journey* 거래 데이터 형식과 e-Stat 「小売物価統計調査(動向編)」(総務省統計局) 2024년 4월~2025년 3월 도시별 쌀 소매가격을 결합하여 수행한 Ultraverse 소급 연산 검증 결과입니다.",
        "",
        f"- **데이터 규모**: {summary['households']:,} 가구 · {summary['stores']:,} 점포 · {summary['baskets']:,} 바구니 · {summary['non_rice_lines']:,} 비쌀 라인 · {summary['rice_lines']:,} 쌀 5kg 라인",
        f"- **주 타깃 점포(S)**: 점포 `{summary['target_store_id']}` (도쿄 배정, 2024-10-01~14 코시히카리 바구니 {summary['s1_oct_early_koshihikari_baskets']}건)",
        "- **단일 장애 DB 공유 & 동시 실행**: S1(단가 누락), S2(쿠폰 할인액 오류), S3(중복 쿠폰 사용) 오류가 모두 포함된 **하나의 운영 DB 이력**에서 `statelogd`·`make_cluster`·`prepare-common`을 **1회만 실행**하여 재활용하고, 각 시나리오 실행 시 체크포인트 백업 로딩(`LOAD BACKUP`)과 `prepare-unique`를 **동시에 병렬 실행**하여 `prepare-unique` 지연을 백업 로딩 시간 뒤에 숨겼습니다.",
        "- **출처 표기**: 「小売物価統計調査(動向編)」(総務省統計局) を加工して作成",
    ]
    if shared_setup is not None:
        lines.append(
            f"- **공유 사전 분석 1회 비용**: `statelogd` {shared_setup['statelogd_wall']:.2f}s · "
            f"`make_cluster` {shared_setup['make_cluster_wall']:.2f}s · "
            f"`prepare-common` {shared_setup['prepare_common_time']:.2f}s (wall {shared_setup['prepare_common_wall']:.2f}s) "
            f"(체크포인트 이후 {shared_setup['post_checkpoint_tx']:,} tx)"
        )
    has_col = any("column_only" in r["modes"] for r in results)
    lines += [
        "",
        "## 1. 핵심 측정 표 (계획서 8절)",
        "",
    ]
    if has_col:
        lines += [
            "| 시나리오 | 체크포인트 이후 tx | 형식 의존(추이적) | 값 변화 tx | 컬럼 모드 선택 | Ultraverse 선택 | 컬럼 prepare-unique / replay | Ultraverse prepare-unique / replay | full replay 시간 | 정확성 (컬럼 / Ultraverse) |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|",
        ]
    else:
        lines += [
            "| 시나리오 | 체크포인트 이후 tx | 형식 의존(추이적) | 값 변화 tx | Ultraverse 선택 | prepare-unique (‖ loadBackup → 합산) | Ultraverse replay 시간 | full replay 시간 | 배속 (replay) | 정확성 (Ultraverse) |",
            "|---|---:|---:|---:|---:|---|---:|---:|---:|---|",
        ]
    for r in results:
        mc = r["modes"].get("column_only")
        mt = r["modes"].get("ultraverse") or r["modes"].get("transitive")
        def fmt_acc(m: dict[str, Any] | None) -> str:
            if m is None:
                return "-"
            return "PASS" if m["all_equal"] else f"FAIL({m['total_mismatches']})"

        def fmt_sel(m: dict[str, Any] | None) -> str:
            return f"{m['selected_gids']:,}" if m is not None else "-"

        vchg = f"{r['value_changed_tx']:,}" if r["value_changed_tx"] is not None else "-"
        if has_col:
            c_rep = f"{mc['prepare_time']:.3f}s / {mc['replay_time']:.3f}s" if mc is not None else "-"
            t_rep = f"{mt['prepare_time']:.3f}s / {mt['replay_time']:.3f}s" if mt is not None else "-"
            acc = f"{fmt_acc(mc)} / {fmt_acc(mt)}"
            lines.append(
                f"| {r['title']} | {r['post_checkpoint_tx']:,} | {r['formal_transitive_deps']:,} | {vchg} | "
                f"{fmt_sel(mc)} | {fmt_sel(mt)} | "
                f"{c_rep} | {t_rep} | {r['full_replay']['execution_time']:.3f}s | {acc} |"
            )
        else:
            if mt is not None:
                t_prep = (
                    f"{mt['prepare_time']:.3f}s ‖ {mt.get('sql_load_time', 0.0):.2f}s → "
                    f"**{mt.get('overlap_wall_time', mt['prepare_time']):.2f}s**"
                )
            else:
                t_prep = "-"
            t_rep = f"{mt['replay_time']:.3f}s" if mt is not None else "-"
            speedup = (
                f"{r['full_replay']['execution_time'] / mt['replay_time']:.1f}x"
                if mt is not None and mt["replay_time"] > 0
                else "-"
            )
            lines.append(
                f"| {r['title']} | {r['post_checkpoint_tx']:,} | {r['formal_transitive_deps']:,} | {vchg} | "
                f"{fmt_sel(mt)} | {t_prep} | {t_rep} | {r['full_replay']['execution_time']:.3f}s | {speedup} | {fmt_acc(mt)} |"
            )

    lines += [
        "",
        "## 2. 보조 표 (a) — 리니지 집계 (정정이 누구에게 얼마를 바꿨는가)",
        "",
        "| 시나리오 | 영향 가구 수 | 변경 바구니 수 | 환불 합계(엔) | 추가청구 합계(엔) | 포인트 변경 행 | 포인트 순변동 | 등급 변동 가구 수 | 쿠폰 발행 / 취소 | 제조사 청구 정정(행 / 엔) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        lin = r["lineage"]
        lines.append(
            f"| {r['name']} | {lin['affected_households']:,} | {lin['changed_baskets']:,} | "
            f"{lin['total_refund_yen']:,} | {lin['total_surcharge_yen']:,} | "
            f"{lin['changed_points_rows']:,} | {lin['total_points_delta']:+,} | "
            f"{lin['tier_rank_changed_households']:,} | +{lin['coupons_issued']} / -{lin['coupons_revoked']} | "
            f"{lin['claim_rows_changed']} / {lin['claim_amount_delta_yen']:+,} |"
        )

    lines += [
        "",
        "## 3. 보조 표 (b) — Direct SQL 1단 보정 기준선 (남는 불일치 행 수)",
        "",
        "실무에서 흔히 수행하는 1단 수동 보정(`price`/`coupons` 및 직접 영향 바구니의 `basket_line`·`basket_total`만 보정) 이후 파생 테이블에 남는 불일치 행 수입니다.",
        "",
        "| 시나리오 | 1단 직접 보정 바구니 | 잔여 불일치 합계 | basket_line | basket_total | points_ledger | member_tier | tier_coupon | manufacturer_claim |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in results:
        ds = r["direct_sql_baseline"]
        bt = ds["residual_by_table"]
        lines.append(
            f"| {r['name']} | {ds['direct_fixed_baskets']:,} | {ds['residual_total_mismatches']:,} | "
            f"{bt['basket_line']:,} | {bt['basket_total']:,} | {bt['points_ledger']:,} | "
            f"{bt['member_tier']:,} | {bt['tier_coupon']:,} | {bt['manufacturer_claim']:,} |"
        )

    lines += [
        "",
        "## 4. 적용 경계 명시 — S4 (수요 반응 What-if 대비)",
        "",
        "- **질문**: \"2024년 10월 쌀값이 10% 낮았다면 가구들이 쌀을 더 많이 샀을까?\"",
        "- **경계**: 본 데이터베이스에서 장보기(누가·언제·어디서·무엇을·몇 개)와 쿠폰 제시는 사람의 **결정(입력)**이며 수요 함수가 DB 내부에 존재하지 않습니다. 따라서 Ultraverse는 결정이 불변인 장부 수리(S1·S2·S3)에 대해 6단 파급 반사실 상태를 비트 단위로 자동 재구성하지만, 수요 변화처럼 결정 자체가 바뀌는 What-if에는 적용할 수 없으며 별도의 행동 모델(SABM 등)이 결정을 재생성해야 합니다.",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=HERE / "data")
    parser.add_argument("--output", type=Path, default=HERE / "runs/latest")
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--scenarios", nargs="+", default=["S1", "S2", "S3"])
    parser.add_argument("--modes", nargs="+", default=["column_only", "ultraverse"])
    parser.add_argument("--skip-oracle", action="store_true", help="Use MySQL full-replay snapshot directly as ground truth")
    parser.add_argument("--keep-tmp", action="store_true")
    args = parser.parse_args()

    all_scenarios = build_all_scenarios(args.data_dir)
    selected = [s for s in all_scenarios if s.name in args.scenarios]
    if not selected:
        raise ValueError(f"No matching scenarios for {args.scenarios}")

    summary = json.loads((args.data_dir / "dataset_summary.json").read_text())
    pre_oracle: RetailOracle | None = None
    if not args.skip_oracle:
        t0 = time.monotonic()
        print(f"[setup] building shared pre-checkpoint Python oracle ({len(selected[0].pre_calls):,} CALLs)...", flush=True)
        pre_oracle = RetailOracle.from_duckdb(args.data_dir / "retail_dataset.duckdb")
        for proc, call_args in selected[0].pre_calls:
            pre_oracle.execute_call(proc, call_args)
        print(f"[setup] pre-checkpoint oracle ready in {time.monotonic() - t0:.2f}s", flush=True)

    runner = RetailRunner(
        args.data_dir,
        args.output,
        threads=args.threads,
        keep_tmp=args.keep_tmp,
        skip_oracle=args.skip_oracle,
        modes=args.modes,
    )
    try:
        runner.start_mysql()
        checkpoint_sql = runner.load_static_and_checkpoint(selected[0].pre_calls)
        shared_state = runner.build_shared_faulty_state(selected[0].faulty_post_calls, checkpoint_sql)
        results = [
            runner.run_scenario(s, checkpoint_sql, shared_state, pre_oracle=pre_oracle)
            for s in selected
        ]
    finally:
        runner.close()

    shared_setup = {
        "post_checkpoint_tx": len(shared_state.txns),
        "faulty_exec_wall": shared_state.faulty_exec_wall,
        "statelogd_wall": shared_state.statelogd_wall,
        "make_cluster_wall": shared_state.make_cluster_wall,
        "prepare_common_time": shared_state.prepare_common_time,
        "prepare_common_wall": shared_state.prepare_common_wall,
    }
    report_payload = {"dataset": summary, "shared_setup": shared_setup, "scenarios": results}
    json_write(args.output / "report.json", report_payload)
    md = render_markdown_report(summary, results, shared_setup=shared_setup)
    (args.output / "report.md").write_text(md, encoding="utf-8")
    print("\n" + md, flush=True)


if __name__ == "__main__":
    main()
