#!/usr/bin/env python3
"""Ultraverse: Retail Loyalty Retroactive Operation — Single-File Web Demo Server.

Demonstrates S1, S2, and S3 retroactive What-if operations comparing full-replay
and Ultraverse selective parallel replay over MySQL 8.x.

Usage:
    # HTTP mode
    scripts/retail_demo/.venv/bin/python scripts/retail_demo/web_demo.py --port 8080

    # HTTPS mode (both --ssl-cert and --ssl-priv required together)
    scripts/retail_demo/.venv/bin/python scripts/retail_demo/web_demo.py \
        --port 8443 --ssl-cert server.crt --ssl-priv server.key
"""
from __future__ import annotations

import argparse
import atexit
from dataclasses import dataclass, field
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
from typing import Any
from urllib.parse import parse_qs, urlparse

import duckdb
import pymysql

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
sys.path.insert(0, str(HERE))

from gen_workload import ScenarioSpec, build_all_scenarios

PASSWORD = "retail_demo_local_only"
DB_NAME = "retail_demo"

KEY_COLUMNS = [
    "price.store_id+price.product_id",
    "member_tier.household_id",
    "basket_total.basket_id",
    "coupons.coupon_upc",
]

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

def bi(en: str, ja: str) -> dict[str, str]:
    return {"en": en, "ja": ja}


ALL_TABLES: list[tuple[str, str, dict[str, str]]] = [
    ("products", "input", bi("Product master (manufacturer, department, food flag)", "商品マスタ（メーカー・部門・食品区分）")),
    ("price", "input", bi("Monthly 5kg rice price schedule per store (e-Stat)", "店舗別・月別コメ5kg価格表（e-Stat）")),
    ("bg_price", "input", bi("Monthly base prices for non-rice products (JPY)", "非コメ商品の月別基準価格（円換算）")),
    ("coupons", "input", bi("Manufacturer coupon definitions & discount amounts", "メーカークーポン定義および割引額")),
    ("basket_input", "input", bi("Raw customer basket items & quantities", "顧客バスケット品目・数量の元入力")),
    ("coupon_presented", "input", bi("Coupons presented by customers per basket", "バスケット別の顧客クーポン提示履歴")),
    ("basket_line", "derived", bi("Computed per-line unit price, discount & tax rate", "バスケット明細ごとの単価・割引・税率計算結果")),
    ("basket_total", "derived", bi("Basket totals (subtotal, discount, tax, grand total)", "バスケット合計（小計・割引・消費税・支払総額）")),
    ("points_ledger", "derived", bi("Loyalty points accrued per basket", "バスケット別の獲得ポイント台帳")),
    ("member_tier", "derived", bi("Monthly household spend & loyalty tier", "世帯別・月末累計支出額および会員ランク")),
    ("tier_coupon", "derived", bi("Next-month tier coupons issued at month-end", "月末ランク達成時に発行される翌月ランククーポン")),
    ("manufacturer_claim", "derived", bi("Manufacturer reimbursement claims for coupons", "メーカークーポン利用に伴うメーカー精算請求")),
]

ALLOWED_TABLE_NAMES = {t[0] for t in ALL_TABLES}

# Primary keys and full column lists for the 8 tracked tables (for fast exact SQL diffs)
DIFF_TABLE_SPECS: list[tuple[str, list[str], list[str]]] = [
    (
        "price",
        ["product_id", "store_id", "valid_from"],
        ["product_id", "store_id", "valid_from", "valid_to", "unit_price", "tax_rate"],
    ),
    (
        "coupons",
        ["coupon_upc", "product_id"],
        ["coupon_upc", "product_id", "campaign_id", "manufacturer_id", "disc_amount"],
    ),
    (
        "basket_line",
        ["basket_id", "line_no"],
        [
            "basket_id", "line_no", "household_id", "store_id", "ym",
            "product_id", "department", "quantity", "unit_price",
            "line_amount", "coupon_disc", "claim_manufacturer_id", "tax_rate",
        ],
    ),
    (
        "basket_total",
        ["basket_id"],
        [
            "basket_id", "household_id", "store_id", "sale_date", "ym",
            "subtotal", "discount", "tax", "total",
        ],
    ),
    (
        "points_ledger",
        ["basket_id"],
        ["basket_id", "household_id", "ym", "points"],
    ),
    (
        "member_tier",
        ["household_id", "ym"],
        ["household_id", "ym", "tier", "qualifying_spend"],
    ),
    (
        "tier_coupon",
        ["coupon_upc"],
        [
            "coupon_upc", "household_id", "ym", "scope_product_id",
            "scope_department", "disc_amount", "disc_rate", "valid_to",
        ],
    ),
    (
        "manufacturer_claim",
        ["claim_id"],
        ["claim_id", "manufacturer_id", "ym", "basket_id", "coupon_upc", "amount"],
    ),
]


def extract_procdefs(proc_sql_path: Path, dst_dir: Path) -> None:
    dst_dir.mkdir(parents=True, exist_ok=True)
    text = proc_sql_path.read_text(encoding="utf-8")
    pattern = re.compile(r"CREATE\s+PROCEDURE\s+(\w+)(.*?)END\$\$", re.S | re.I)
    matches = pattern.findall(text)
    if len(matches) < 7:
        raise RuntimeError(f"Expected 7 procedures in {proc_sql_path}, found {len(matches)}")
    for name, body in matches:
        (dst_dir / f"{name}.sql").write_text(f"CREATE PROCEDURE {name}{body}END\n", encoding="utf-8")


def fmt_val(v: Any) -> str:
    if v is None:
        return "NULL"
    return str(v)


@dataclass
class ScenarioRuntimeState:
    name: str
    status: str = "idle"  # idle | loading | loaded | replaying | error
    mode: str = "ultraverse"  # ultraverse | full-replay
    message: Any = ""
    stage: Any = ""
    current_tx: int = 0
    total_tx: int = 0
    percent: float = 0.0
    elapsed_sec: float = 0.0
    started_at: float = 0.0
    ckpt_db: str | None = None
    loaded_mode: str | None = None
    selected_tx: int = 0
    load_elapsed_sec: float = 0.0
    prepare_unique_sec: float = 0.0
    last_result: dict[str, Any] | None = None
    result_seq: int = 0
    error: str | None = None
    cancel_event: threading.Event = field(default_factory=threading.Event)
    active_procs: list[subprocess.Popen[Any]] = field(default_factory=list)


class DemoBackend:
    """Manages persistent MySQL instance, DB creation pipeline, table browser,
    and per-scenario What-if Load Checkpoint / Replay / Cancel lifecycle.
    """

    def __init__(
        self,
        data_dir: Path,
        state_dir: Path,
        mysql_dir: Path,
        threads: int = 8,
    ) -> None:
        self.data_dir = data_dir.resolve()
        self.state_dir = state_dir.resolve()
        self.mysql_dir = mysql_dir.resolve()
        self.threads = threads

        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.mysql_dir.mkdir(parents=True, exist_ok=True)
        self.mysql_dir.chmod(0o700)

        summary_path = self.data_dir / "dataset_summary.json"
        duckdb_path = self.data_dir / "retail_dataset.duckdb"
        if not summary_path.is_file() or not duckdb_path.is_file():
            raise FileNotFoundError(
                f"Dataset not found in {self.data_dir} "
                f"(missing dataset_summary.json or retail_dataset.duckdb). "
                f"Run './install-webserver.sh --skip-apt --skip-build' first."
            )
        self.summary: dict[str, Any] = json.loads(summary_path.read_text(encoding="utf-8"))
        self.scenarios_list: list[ScenarioSpec] = build_all_scenarios(self.data_dir)
        self.scenarios_by_name: dict[str, ScenarioSpec] = {s.name: s for s in self.scenarios_list}
        self.pre_tx_count = len(self.scenarios_list[0].pre_calls)
        self.post_tx_count = len(self.scenarios_list[0].faulty_post_calls)
        self.total_tx_count = self.pre_tx_count + self.post_tx_count

        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.socket_path = str(self.mysql_dir / "mysql.sock")

        self.env = dict(
            os.environ,
            GOTOOLCHAIN="go1.25.6",
            MYSQL_BIN_PATH=os.environ.get("MYSQL_BIN_PATH", "/usr/bin"),
        )
        # Never inherit host MySQL connection env vars (avoids colliding with any running system MySQL)
        for k in ("MYSQL_TCP_PORT", "MYSQL_UNIX_PORT", "MYSQL_HOST", "MYSQL_PWD", "MYSQL_HOME"):
            self.env.pop(k, None)
        self.mysqld_bin = shutil.which("mysqld") or "/usr/sbin/mysqld"

        self.server: subprocess.Popen[bytes] | None = None
        self.server_log = None
        self.pb = None
        self.boot_id = f"{os.getpid()}_{time.time_ns()}"

        self.lock = threading.RLock()
        self.db_status: dict[str, Any] = {
            "state": "not_created",  # not_created | creating | ready | error
            "stage_index": 0,
            "stage_total": 7,
            "stage_name": bi("Idle", "待機中"),
            "stage_detail": bi("Database has not been created yet.", "データベースはまだ作成されていません。"),
            "stage_current": 0,
            "stage_target": 0,
            "percent": 0.0,
            "elapsed_sec": 0.0,
            "started_at": 0.0,
            "error": None,
            "table_counts": {},
            "created_at": None,
            "timings": {},
            "logs": [],
        }
        self.whatif_states: dict[str, ScenarioRuntimeState] = {
            name: ScenarioRuntimeState(name=name)
            for name in ("S1", "S2", "S3")
        }
        self.whatif_busy_lock = threading.Lock()
        self.active_whatif_scenario: str | None = None

        self._compile_proto()
        self._start_mysql()
        self._check_existing_ready_state()

    def _compile_proto(self) -> None:
        proto_dir = ROOT / "src/mariadb/state/new/proto"
        out_dir = self.state_dir / "pb_gen"
        out_dir.mkdir(parents=True, exist_ok=True)
        pb_py = out_dir / "ultraverse_state_pb2.py"
        proto_file = proto_dir / "ultraverse_state.proto"
        if not pb_py.exists() or pb_py.stat().st_mtime < proto_file.stat().st_mtime:
            subprocess.run(
                ["protoc", f"-I{proto_dir}", f"--python_out={out_dir}", str(proto_file)],
                check=True,
                env=self.env,
            )
        spec = importlib.util.spec_from_file_location("ultraverse_state_pb2", pb_py)
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        self.pb = mod

    def _connect(self, db: str | None = None, autocommit: bool = True) -> pymysql.Connection:
        return pymysql.connect(
            host="127.0.0.1",
            port=self.port,
            user="root",
            password=PASSWORD,
            database=db,
            autocommit=autocommit,
            charset="utf8mb4",
        )

    def _mysql_exec(self, sql: str, db: str | None = None, password: bool = True) -> None:
        env = dict(self.env)
        if password:
            env["MYSQL_PWD"] = PASSWORD
        argv = ["mysql", "--no-defaults", "--protocol=SOCKET", "-uroot", f"--socket={self.socket_path}"]
        if db:
            argv.append(db)
        res = subprocess.run(
            argv,
            input=sql,
            text=True,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        if res.returncode != 0:
            raise RuntimeError(f"mysql failed (rc={res.returncode}): {res.stdout[-1200:]}")

    def _stop_stale_own_mysqld(self) -> None:
        """Stop only a stale mysqld previously spawned for THIS exact mysql_dir (never touches system MySQL)."""
        pid_file = self.mysql_dir / "mysql.pid"
        if not pid_file.is_file():
            return
        try:
            pid = int(pid_file.read_text(encoding="utf-8").strip())
            cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().decode("utf-8", errors="ignore")
            if "mysqld" in cmdline and str(self.mysql_dir) in cmdline:
                os.kill(pid, signal.SIGTERM)
                for _ in range(30):
                    if not Path(f"/proc/{pid}").exists():
                        break
                    time.sleep(0.2)
        except Exception:
            pass

    def _start_mysql(self) -> None:
        self._stop_stale_own_mysqld()
        datadir = self.mysql_dir / "mysql-data"
        tmpdir = self.mysql_dir / "tmp"
        tmpdir.mkdir(parents=True, exist_ok=True)
        fresh_init = not (datadir / "mysql").exists()
        root_flag = ["--user=root"] if os.geteuid() == 0 else []
        if fresh_init:
            if datadir.exists():
                shutil.rmtree(datadir)
            datadir.mkdir(parents=True)
            res = subprocess.run(
                [
                    self.mysqld_bin, "--no-defaults", *root_flag,
                    "--initialize-insecure",
                    f"--datadir={datadir}",
                    f"--tmpdir={tmpdir}",
                ],
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            if res.returncode != 0:
                raise RuntimeError(f"mysqld --initialize-insecure failed:\n{res.stdout[-1200:]}")

        for stale in ("mysql.sock", "mysql.sock.lock", "mysql.pid"):
            (self.mysql_dir / stale).unlink(missing_ok=True)

        # Launch a completely isolated MySQL instance dedicated to Ultraverse retroactive operations
        # (independent datadir, tmpdir, socket, pid-file, ephemeral port, mysqlx disabled, --no-defaults)
        # so it never conflicts with an already-running system MySQL server.
        argv = [
            self.mysqld_bin, "--no-defaults", *root_flag,
            f"--datadir={datadir}",
            f"--tmpdir={tmpdir}",
            f"--socket={self.socket_path}",
            f"--port={self.port}",
            "--bind-address=127.0.0.1",
            "--mysqlx=OFF",
            "--secure-file-priv=",
            "--general-log=0",
            "--slow-query-log=0",
            f"--pid-file={self.mysql_dir / 'mysql.pid'}",
            "--server-id=9273",
            f"--log-bin={self.mysql_dir / 'server-binlog'}",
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
            f"--log-error={self.mysql_dir / 'mysql-error.log'}",
        ]
        self.server_log = (self.mysql_dir / "mysql-process.log").open("wb")
        self.server = subprocess.Popen(argv, stdout=self.server_log, stderr=subprocess.STDOUT)

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.server.poll() is not None:
                err_tail = ""
                err_file = self.mysql_dir / "mysql-error.log"
                if err_file.exists():
                    err_tail = err_file.read_text(encoding="utf-8", errors="replace")[-1200:]
                raise RuntimeError(f"mysqld exited early:\n{err_tail}")
            try:
                if fresh_init:
                    c = pymysql.connect(unix_socket=self.socket_path, user="root", password="", autocommit=True)
                else:
                    c = pymysql.connect(unix_socket=self.socket_path, user="root", password=PASSWORD, autocommit=True)
                c.close()
                break
            except pymysql.Error:
                time.sleep(0.2)
        else:
            raise TimeoutError("mysqld failed to become ready")

        if fresh_init:
            self._mysql_exec(
                f"SET sql_log_bin=0;\n"
                f"ALTER USER 'root'@'localhost' IDENTIFIED BY '{PASSWORD}';\n"
                f"CREATE USER IF NOT EXISTS 'root'@'127.0.0.1' IDENTIFIED BY '{PASSWORD}';\n"
                f"GRANT ALL PRIVILEGES ON *.* TO 'root'@'127.0.0.1' WITH GRANT OPTION;\n"
                f"CREATE USER IF NOT EXISTS 'admin'@'localhost' IDENTIFIED BY '{PASSWORD}';\n"
                f"GRANT ALL PRIVILEGES ON *.* TO 'admin'@'localhost';\n"
                f"CREATE USER IF NOT EXISTS 'admin'@'127.0.0.1' IDENTIFIED BY '{PASSWORD}';\n"
                f"GRANT ALL PRIVILEGES ON *.* TO 'admin'@'127.0.0.1';\n"
                f"FLUSH PRIVILEGES;\n",
                password=False,
            )

        with self._connect() as conn:
            with conn.cursor() as c:
                c.execute("SET sql_log_bin=0")
                c.execute("SHOW ENGINES")
                engines = {r[0]: r[1] for r in c.fetchall()}
                if engines.get("BLACKHOLE") not in ("YES", "DEFAULT"):
                    c.execute("INSTALL PLUGIN blackhole SONAME 'ha_blackhole.so'")
                # Clean up any leftover temporary checkpoint DBs from interrupted runs
                c.execute("SHOW DATABASES LIKE 'ult_web_ckpt_%'")
                for (old_db,) in c.fetchall():
                    c.execute(f"DROP DATABASE IF EXISTS `{old_db}`")
                c.execute("SHOW DATABASES LIKE 'ult_intermediate_%'")
                for (old_db,) in c.fetchall():
                    c.execute(f"DROP DATABASE IF EXISTS `{old_db}`")
        print(
            f"[web_demo] Isolated Ultraverse MySQL ready on 127.0.0.1:{self.port} "
            f"(socket={self.socket_path}, datadir={datadir})",
            flush=True,
        )

    def close(self) -> None:
        # Cancel any running what-if operations first
        for name in list(self.whatif_states.keys()):
            try:
                self.cancel_whatif(name)
            except Exception:
                pass
        if self.server and self.server.poll() is None:
            try:
                with self._connect() as conn:
                    with conn.cursor() as c:
                        c.execute("SHUTDOWN")
                self.server.wait(timeout=30)
            except Exception:
                self.server.terminate()
                try:
                    self.server.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    self.server.kill()
                    self.server.wait()
        if self.server_log:
            try:
                self.server_log.close()
            except Exception:
                pass

    def _required_artifacts_present(self) -> bool:
        required = [
            "meta.json",
            "checkpoint.sql",
            "latest.sql",
            "retail.ultstatelog",
            "retail.ultindex",
            "retail.ultcluster",
            "retail.ultprepcommon",
        ]
        if not all((self.state_dir / f).exists() for f in required):
            return False
        if not (self.state_dir / "procdef").is_dir():
            return False
        return True

    def _fetch_table_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        with self._connect(db=DB_NAME) as conn:
            with conn.cursor() as c:
                for tbl, _, _ in ALL_TABLES:
                    c.execute(f"SELECT COUNT(*) FROM `{tbl}`")
                    counts[tbl] = int(c.fetchone()[0])
        return counts

    def _check_existing_ready_state(self) -> None:
        if not self._required_artifacts_present():
            return
        try:
            meta = json.loads((self.state_dir / "meta.json").read_text(encoding="utf-8"))
        except Exception:
            return
        if not meta.get("ready") or meta.get("data_dir") != str(self.data_dir):
            return

        # Verify retail_demo DB exists in MySQL; if /tmp mysql-data was wiped on reboot, rehydrate from latest.sql
        db_exists = False
        try:
            with self._connect() as conn:
                with conn.cursor() as c:
                    c.execute("SHOW DATABASES LIKE %s", (DB_NAME,))
                    if c.fetchone():
                        c.execute(f"SHOW TABLES FROM `{DB_NAME}`")
                        tbls = {r[0] for r in c.fetchall()}
                        if ALLOWED_TABLE_NAMES.issubset(tbls):
                            db_exists = True
        except Exception:
            db_exists = False

        if not db_exists:
            print("[web_demo] Existing Ultraverse artifacts found; restoring retail_demo from persisted latest.sql...", flush=True)
            self._restore_sql_file(self.state_dir / "latest.sql", DB_NAME)

        table_counts = self._fetch_table_counts()
        with self.lock:
            self.db_status.update({
                "state": "ready",
                "stage_index": 7,
                "stage_total": 7,
                "stage_name": bi("Ready (Reused Persisted Data)", "準備完了（既存データを再利用）"),
                "stage_detail": bi(
                    "MySQL DB and statelogd / make_cluster / prepare-common artifacts are ready.",
                    "MySQL DB および statelogd・make_cluster・prepare-common データが準備完了しています。",
                ),
                "stage_current": self.post_tx_count,
                "stage_target": self.post_tx_count,
                "percent": 100.0,
                "elapsed_sec": float(meta.get("total_elapsed_sec", 0.0)),
                "error": None,
                "table_counts": table_counts,
                "created_at": meta.get("created_at"),
                "timings": meta.get("timings", {}),
                "logs": [bi(
                    "Automatically loaded persisted DB and Ultraverse pre-analysis artifacts.",
                    "既存の構築済み DB および Ultraverse 事前分析データを自動的に読み込みました。",
                )],
            })
        print(f"[web_demo] Reused existing ready DB state from {self.state_dir}", flush=True)

    def _restore_sql_file(
        self,
        sql_path: Path,
        target_db: str,
        *,
        cancel_event: threading.Event | None = None,
        progress_cb: Any = None,
        proc_holder: list[subprocess.Popen[Any]] | None = None,
    ) -> float:
        t0 = time.monotonic()
        with self._connect() as conn:
            with conn.cursor() as c:
                c.execute("SET sql_log_bin=0")
                c.execute(f"DROP DATABASE IF EXISTS `{target_db}`")
                c.execute(f"CREATE DATABASE `{target_db}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")

        env = dict(self.env, MYSQL_PWD=PASSWORD)
        proc = subprocess.Popen(
            ["mysql", "--no-defaults", "--protocol=SOCKET", "-uroot", f"--socket={self.socket_path}", target_db],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            env=env,
        )
        if proc_holder is not None:
            proc_holder.append(proc)

        total_bytes = sql_path.stat().st_size
        sent_bytes = 0
        try:
            assert proc.stdin is not None
            proc.stdin.write(b"SET sql_log_bin=0;\n")
            with sql_path.open("rb") as f:
                while True:
                    if cancel_event is not None and cancel_event.is_set():
                        proc.terminate()
                        break
                    chunk = f.read(256 * 1024)
                    if not chunk:
                        break
                    proc.stdin.write(chunk)
                    sent_bytes += len(chunk)
                    if progress_cb is not None and total_bytes > 0:
                        progress_cb(sent_bytes, total_bytes)
            try:
                proc.stdin.close()
            except Exception:
                pass
            out = proc.stdout.read().decode("utf-8", errors="replace") if proc.stdout else ""
            rc = proc.wait()
            if cancel_event is not None and cancel_event.is_set():
                raise InterruptedError("cancelled")
            if rc != 0:
                raise RuntimeError(f"Failed loading {sql_path.name} into {target_db} (rc={rc}): {out[-1200:]}")
        finally:
            if proc_holder is not None and proc in proc_holder:
                proc_holder.remove(proc)
        return time.monotonic() - t0

    def _dump_db(self, db_name: str, out_path: Path) -> None:
        env = dict(self.env, MYSQL_PWD=PASSWORD)
        tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
        try:
            with tmp_path.open("wb") as out:
                res = subprocess.run(
                    [
                        "mysqldump", "--no-defaults", "--protocol=SOCKET", "-uroot", f"--socket={self.socket_path}",
                        "--routines", "--skip-comments", "--set-gtid-purged=OFF",
                        "--no-tablespaces", db_name,
                    ],
                    env=env,
                    stdout=out,
                    stderr=subprocess.PIPE,
                )
            if res.returncode != 0:
                tmp_path.unlink(missing_ok=True)
                raise RuntimeError(f"mysqldump failed: {res.stderr.decode('utf-8', errors='replace')[-1000:]}")
            os.replace(tmp_path, out_path)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

    def _write_ultraverse_config(
        self,
        filename: str,
        *,
        disable_row_pruning: bool = False,
        transitive_row_selection: bool = True,
        keep_intermediate: bool = True,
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
                "backupFile": str(self.state_dir / "checkpoint.sql"),
                "keepIntermediateDatabase": keep_intermediate,
                "rangeComparisonMethod": "eqonly",
                "disableRowPruning": disable_row_pruning,
                "transitiveRowSelection": transitive_row_selection,
            },
        }
        p = self.state_dir / filename
        p.write_text(json.dumps(cfg, indent=2) + "\n", encoding="utf-8")
        return p

    # ------------------------------------------------------------------
    # Dataset Description Payload
    # ------------------------------------------------------------------
    def get_dataset_description(self) -> dict[str, Any]:
        s = self.summary
        scenarios_meta = {}
        for sc in self.scenarios_list:
            scenarios_meta[sc.name] = {
                "metadata": sc.metadata,
            }
        return {
            "data_dir": str(self.data_dir),
            "summary": s,
            "pre_tx_count": self.pre_tx_count,
            "post_tx_count": self.post_tx_count,
            "total_tx_count": self.total_tx_count,
            "scenarios": scenarios_meta,
            "tables": [
                {"name": name, "kind": kind, "desc": desc}
                for name, kind, desc in ALL_TABLES
            ],
        }

    # ------------------------------------------------------------------
    # DB Creation Pipeline
    # ------------------------------------------------------------------
    def _detect_resume_stage(self) -> tuple[int, dict[str, str]] | None:
        """Detect the farthest completed milestone that can be resumed after an interruption."""
        def non_empty(name: str, min_bytes: int = 1) -> bool:
            p = self.state_dir / name
            return p.is_file() and p.stat().st_size >= min_bytes

        if non_empty("latest.sql", 10_000) and non_empty("retail.ultstatelog", 1):
            if non_empty("retail.ultcluster", 1) and non_empty("retail.ultindex", 1):
                return 72, bi("Stage 7/7 (prepare-common)", "ステージ 7/7 (prepare-common)")
            return 71, bi("Stage 7/7 (make_cluster & prepare-common)", "ステージ 7/7 (make_cluster・prepare-common)")
        if non_empty("checkpoint.sql", 10_000):
            return 5, bi("Stage 5/7 (from checkpoint.sql)", "ステージ 5/7 (checkpoint.sql から再開)")
        return None

    def get_db_status(self) -> dict[str, Any]:
        with self.lock:
            st = dict(self.db_status)
            if st["state"] == "creating" and st["started_at"] > 0:
                st["elapsed_sec"] = round(time.monotonic() - st["started_at"], 1)
            if st["state"] in ("not_created", "error"):
                res_info = self._detect_resume_stage()
                st["can_resume"] = res_info is not None
                st["resume_label"] = res_info[1] if res_info is not None else None
            else:
                st["can_resume"] = False
                st["resume_label"] = None
            return st

    def start_create_db(self, resume: bool = False) -> tuple[bool, dict[str, str]]:
        with self.lock:
            if self.db_status["state"] == "creating":
                return False, bi("DB creation is already in progress.", "DB作成はすでに実行中です。")
            if self.active_whatif_scenario is not None:
                return False, bi(
                    f"Scenario {self.active_whatif_scenario} is currently running. Please cancel it or wait for completion.",
                    f"現在 {self.active_whatif_scenario} の処理が実行中です。キャンセルするか完了をお待ちください。",
                )

            resume_from = 1
            resume_label: dict[str, str] | None = None
            if resume:
                if self.db_status["state"] == "ready":
                    return False, bi("Database is already ready.", "データベースはすでに準備完了しています。")
                detected = self._detect_resume_stage()
                if detected is None:
                    return False, bi(
                        "No resumable intermediate checkpoint found. Please click 'Create DB'.",
                        "再開可能な中間チェックポイントが見つかりません。「DB作成」を押してください。",
                    )
                resume_from, resume_label = detected

            # Clear any loaded what-if checkpoints before creating/resuming DB
            for sc_state in self.whatif_states.values():
                if sc_state.ckpt_db:
                    self._drop_db_quiet(sc_state.ckpt_db)
                    sc_state.ckpt_db = None
                sc_state.status = "idle"
                sc_state.loaded_mode = None
                sc_state.last_result = None
                sc_state.result_seq += 1
                sc_state.message = ""

            if resume and resume_label is not None:
                init_stage = bi(f"Resuming ({resume_label['en']})", f"再開中 ({resume_label['ja']})")
                init_detail = bi(
                    f"Resuming interrupted DB creation from {resume_label['en']}...",
                    f"中断された DB 作成を {resume_label['ja']} から再開しています...",
                )
                init_log = bi(
                    f"[Resume] Resuming DB creation from {resume_label['en']}.",
                    f"[再開] DB 作成を {resume_label['ja']} から再開します。",
                )
                init_pct = 40.0 if resume_from == 5 else (82.0 if resume_from == 71 else 90.0)
                init_idx = 5 if resume_from == 5 else 7
            else:
                init_stage = bi("Initializing", "初期化中")
                init_detail = bi("Cleaning previous artifacts and initializing database...", "既存ファイルを整理し、DB初期化を準備しています...")
                init_log = bi(
                    "[Start] Starting DB creation and Ultraverse pre-analysis pipeline.",
                    "[開始] DB作成および Ultraverse 事前分析パイプラインを開始します。",
                )
                init_pct = 1.0
                init_idx = 1

            self.db_status.update({
                "state": "creating",
                "stage_index": init_idx,
                "stage_total": 7,
                "stage_name": init_stage,
                "stage_detail": init_detail,
                "stage_current": 0,
                "stage_target": 0,
                "percent": init_pct,
                "elapsed_sec": 0.0,
                "started_at": time.monotonic(),
                "error": None,
                "table_counts": {},
                "logs": [init_log],
            })

        t = threading.Thread(target=self._run_create_db_worker, args=(resume_from,), daemon=True)
        t.start()
        if resume:
            return True, bi("Resumed DB creation.", "DB作成を再開しました。")
        return True, bi("Started DB creation.", "DB作成を開始しました。")

    def _update_db_progress(
        self,
        *,
        stage_index: int,
        stage_name: dict[str, str],
        stage_detail: dict[str, str],
        percent: float,
        stage_current: int = 0,
        stage_target: int = 0,
        log: dict[str, str] | None = None,
    ) -> None:
        with self.lock:
            self.db_status["stage_index"] = stage_index
            self.db_status["stage_name"] = stage_name
            self.db_status["stage_detail"] = stage_detail
            self.db_status["percent"] = round(min(100.0, max(0.0, percent)), 1)
            self.db_status["stage_current"] = stage_current
            self.db_status["stage_target"] = stage_target
            if log:
                self.db_status["logs"] = (self.db_status["logs"] + [log])[-40:]

    @staticmethod
    def _current_binlog_file(cursor: Any) -> str:
        # MySQL 8.4+ uses SHOW BINARY LOG STATUS; MySQL 8.0 uses SHOW MASTER STATUS.
        for stmt in ("SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"):
            try:
                cursor.execute(stmt)
                row = cursor.fetchone()
                if row:
                    return str(row[0])
            except pymysql.Error:
                continue
        raise RuntimeError("Failed to query active binary log filename (SHOW BINARY LOG STATUS / SHOW MASTER STATUS).")

    def _run_create_db_worker(self, resume_from: int = 1) -> None:
        t_all = time.monotonic()
        timings: dict[str, float] = {}
        pre_calls = self.scenarios_list[0].pre_calls
        post_calls = self.scenarios_list[0].faulty_post_calls
        try:
            # Clean only artifacts strictly downstream of resume_from
            if resume_from == 1:
                to_clean = (
                    "meta.json", "checkpoint.sql", "latest.sql", "workload.index",
                    "retail.ultstatelog", "retail.ultindex", "retail.ultcluster",
                    "retail.ultcolumns", "retail.ulttables", "retail.ultprepcommon",
                    "retail.ultreplayplan", "retail.ultchkpoint",
                )
                for old_bin in self.state_dir.glob("server-binlog.*"):
                    old_bin.unlink(missing_ok=True)
            elif resume_from == 5:
                to_clean = (
                    "meta.json", "latest.sql", "workload.index",
                    "retail.ultstatelog", "retail.ultindex", "retail.ultcluster",
                    "retail.ultcolumns", "retail.ulttables", "retail.ultprepcommon",
                    "retail.ultreplayplan", "retail.ultchkpoint",
                )
                for old_bin in self.state_dir.glob("server-binlog.*"):
                    old_bin.unlink(missing_ok=True)
            elif resume_from == 71:
                to_clean = (
                    "meta.json", "retail.ultindex", "retail.ultcluster",
                    "retail.ultcolumns", "retail.ulttables", "retail.ultprepcommon",
                    "retail.ultreplayplan",
                )
            else:
                to_clean = ("meta.json", "retail.ultprepcommon", "retail.ultreplayplan")

            for fname in to_clean:
                (self.state_dir / fname).unlink(missing_ok=True)

            if resume_from <= 1:
                # Stage 1: Schema & procpatcher
                self._update_db_progress(
                    stage_index=1,
                    stage_name=bi("1/7 Creating Schema & Patching Procedures (procpatcher)", "1/7 スキーマ作成およびストアドプロシージャパッチ (procpatcher)"),
                    stage_detail=bi("Creating tables and applying BLACKHOLE hint patches...", "テーブルスキーマ作成および BLACKHOLE ヒントパッチを適用中..."),
                    percent=3.0,
                    log=bi("[1/7] Creating schema and running procpatcher...", "[1/7] スキーマ作成および procpatcher を実行中..."),
                )
                t0 = time.monotonic()
                with self._connect() as conn:
                    with conn.cursor() as c:
                        c.execute("SET sql_log_bin=0")
                        c.execute(f"DROP DATABASE IF EXISTS `{DB_NAME}`")
                        c.execute(f"CREATE DATABASE `{DB_NAME}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
                self._mysql_exec("SET sql_log_bin=0;\n" + (HERE / "schema.sql").read_text(encoding="utf-8"), db=DB_NAME)

                extract_procdefs(HERE / "procedures.sql", self.state_dir / "procdef")
                patch_dir = self.state_dir / "procpatcher_out"
                patch_dir.mkdir(parents=True, exist_ok=True)
                patched_sql = patch_dir / "procedures.patched.sql"
                helper_sql = patch_dir / "__ultraverse__helper.sql"
                procpatcher_bin = ROOT / "procpatcher/procpatcher"
                procpatcher_cmd = (
                    [str(procpatcher_bin), str(HERE / "procedures.sql"), str(patched_sql)]
                    if procpatcher_bin.is_file() and os.access(procpatcher_bin, os.X_OK)
                    else ["go", "run", ".", str(HERE / "procedures.sql"), str(patched_sql)]
                )
                res = subprocess.run(
                    procpatcher_cmd,
                    cwd=str(ROOT / "procpatcher"),
                    env=self.env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                if res.returncode != 0 or not helper_sql.exists():
                    raise RuntimeError(f"procpatcher failed:\n{res.stdout[-1200:]}")
                self._mysql_exec(
                    "SET sql_log_bin=0;\n" + helper_sql.read_text(encoding="utf-8") + "\n" + patched_sql.read_text(encoding="utf-8"),
                    db=DB_NAME,
                )
                timings["schema_and_procs"] = round(time.monotonic() - t0, 2)

                # Stage 2: Load static tables from DuckDB
                self._update_db_progress(
                    stage_index=2,
                    stage_name=bi("2/7 Loading Static Input Tables (DuckDB → MySQL)", "2/7 静的入力テーブルのロード (DuckDB → MySQL)"),
                    stage_detail=bi("Loading products, bg_price, coupons, basket_input, coupon_presented...", "products, bg_price, coupons, basket_input, coupon_presented をロード中..."),
                    percent=8.0,
                    log=bi("[2/7] Loading source input tables from DuckDB into MySQL...", "[2/7] DuckDB の元入力テーブルを MySQL にロード中..."),
                )
                t0 = time.monotonic()
                con = duckdb.connect(str(self.data_dir / "retail_dataset.duckdb"), read_only=True)
                static_tables = [
                    ("products", "product_id,manufacturer_id,department,product_category,is_food"),
                    ("bg_price", "product_id,ym,unit_price,tax_rate"),
                    ("coupons", "coupon_upc,product_id,campaign_id,manufacturer_id,disc_amount"),
                    ("basket_input", "basket_id,line_no,household_id,store_id,sale_date,ym,product_id,quantity"),
                    ("coupon_presented", "basket_id,coupon_upc,household_id,is_tier"),
                ]
                with self._connect(db=DB_NAME, autocommit=False) as conn:
                    with conn.cursor() as c:
                        c.execute("SET sql_log_bin=0")
                        c.execute("SET unique_checks=0")
                        c.execute("SET foreign_key_checks=0")
                        try:
                            total_static_rows = sum(
                                int(con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
                                for tbl, _cols in static_tables
                            )
                            loaded_all = 0
                            batch_size = 10000
                            for idx, (tbl, cols) in enumerate(static_tables, 1):
                                tbl_total = int(con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
                                col_count = len(cols.split(","))
                                placeholders = ",".join(["%s"] * col_count)
                                sql = f"INSERT INTO {tbl} ({cols}) VALUES ({placeholders})"
                                duck_cur = con.execute(f"SELECT {cols} FROM {tbl}")
                                tbl_loaded = 0
                                while True:
                                    chunk = duck_cur.fetchmany(batch_size)
                                    if not chunk:
                                        break
                                    c.executemany(sql, chunk)
                                    conn.commit()
                                    tbl_loaded += len(chunk)
                                    loaded_all += len(chunk)
                                    tbl_pct = (tbl_loaded * 100.0 / max(1, tbl_total))
                                    self._update_db_progress(
                                        stage_index=2,
                                        stage_name=bi("2/7 Loading Static Input Tables (DuckDB → MySQL)", "2/7 静的入力テーブルのロード (DuckDB → MySQL)"),
                                        stage_detail=bi(
                                            f"Loading {tbl}: {tbl_loaded:,} / {tbl_total:,} rows ({tbl_pct:.1f}%) — {idx}/{len(static_tables)}",
                                            f"{tbl} ロード中: {tbl_loaded:,} / {tbl_total:,} 行 ({tbl_pct:.1f}%) — {idx}/{len(static_tables)}",
                                        ),
                                        percent=8.0 + (loaded_all / max(1, total_static_rows)) * 6.0,
                                        stage_current=loaded_all,
                                        stage_target=total_static_rows,
                                    )
                                self._update_db_progress(
                                    stage_index=2,
                                    stage_name=bi("2/7 Loading Static Input Tables (DuckDB → MySQL)", "2/7 静的入力テーブルのロード (DuckDB → MySQL)"),
                                    stage_detail=bi(
                                        f"Loaded {tbl} ({tbl_loaded:,} rows) — {idx}/{len(static_tables)}",
                                        f"{tbl} ロード完了 ({tbl_loaded:,} 行) — {idx}/{len(static_tables)}",
                                    ),
                                    percent=8.0 + (loaded_all / max(1, total_static_rows)) * 6.0,
                                    stage_current=loaded_all,
                                    stage_target=total_static_rows,
                                )
                        finally:
                            c.execute("SET foreign_key_checks=1")
                            c.execute("SET unique_checks=1")
                            conn.commit()
                con.close()
                timings["static_load"] = round(time.monotonic() - t0, 2)

                # Stage 3: Execute pre-checkpoint CALLs (2024-04 .. 2024-09)
                self._update_db_progress(
                    stage_index=3,
                    stage_name=bi("3/7 Executing Pre-Checkpoint Transactions (2024-04 ~ 2024-09)", "3/7 チェックポイント前トランザクション実行 (2024-04 ~ 2024-09)"),
                    stage_detail=bi(f"Executing 0 / {len(pre_calls):,} tx...", f"0 / {len(pre_calls):,} tx 実行中..."),
                    percent=14.0,
                    stage_current=0,
                    stage_target=len(pre_calls),
                    log=bi(f"[3/7] Executing {len(pre_calls):,} pre-checkpoint transactions...", f"[3/7] チェックポイント前の {len(pre_calls):,} 件のトランザクションを実行中..."),
                )
                t0 = time.monotonic()
                self._execute_calls_with_progress(
                    DB_NAME,
                    pre_calls,
                    log_bin=False,
                    progress_cb=lambda cur, tot: self._update_db_progress(
                        stage_index=3,
                        stage_name=bi("3/7 Executing Pre-Checkpoint Transactions (2024-04 ~ 2024-09)", "3/7 チェックポイント前トランザクション実行 (2024-04 ~ 2024-09)"),
                        stage_detail=bi(
                            f"{cur:,} / {tot:,} tx completed ({cur * 100.0 / max(1, tot):.1f}%)",
                            f"{cur:,} / {tot:,} tx 完了 ({cur * 100.0 / max(1, tot):.1f}%)",
                        ),
                        percent=14.0 + (cur / max(1, tot)) * 24.0,
                        stage_current=cur,
                        stage_target=tot,
                    ),
                )
                timings["pre_checkpoint"] = round(time.monotonic() - t0, 2)

                # Stage 4: Dump checkpoint.sql
                self._update_db_progress(
                    stage_index=4,
                    stage_name=bi("4/7 Creating Checkpoint Snapshot (checkpoint.sql)", "4/7 チェックポイントスナップショット作成 (checkpoint.sql)"),
                    stage_detail=bi("Dumping checkpoint backup as of 2024-10-01...", "2024-10-01 時点のチェックポイントバックアップをダンプ中..."),
                    percent=40.0,
                    log=bi(
                        f"[4/7] Pre-checkpoint done ({timings['pre_checkpoint']:.1f}s) → saving checkpoint.sql...",
                        f"[4/7] チェックポイント前完了 ({timings['pre_checkpoint']:.1f}s) → checkpoint.sql を保存中...",
                    ),
                )
                t0 = time.monotonic()
                checkpoint_sql = self.state_dir / "checkpoint.sql"
                self._dump_db(DB_NAME, checkpoint_sql)
                timings["checkpoint_dump"] = round(time.monotonic() - t0, 2)
            else:
                extract_procdefs(HERE / "procedures.sql", self.state_dir / "procdef")

            cfg_base = self._write_ultraverse_config(
                "ultraverse.base.json",
                disable_row_pruning=False,
                transitive_row_selection=True,
                keep_intermediate=True,
            )

            if resume_from <= 5:
                if resume_from == 5:
                    self._update_db_progress(
                        stage_index=5,
                        stage_name=bi("5/7 Restoring checkpoint.sql before resuming", "5/7 再開のため checkpoint.sql を復元中"),
                        stage_detail=bi("Restoring persisted checkpoint.sql into retail_demo...", "保存済み checkpoint.sql を retail_demo に復元中..."),
                        percent=41.0,
                        log=bi("[Resume 5/7] Skipping Stages 1-4; restoring checkpoint.sql...", "[再開 5/7] ステージ 1〜4 をスキップし checkpoint.sql を復元中..."),
                    )
                    t0 = time.monotonic()
                    self._restore_sql_file(
                        self.state_dir / "checkpoint.sql",
                        DB_NAME,
                        progress_cb=lambda sent, tot: self._update_db_progress(
                            stage_index=5,
                            stage_name=bi("5/7 Restoring checkpoint.sql before resuming", "5/7 再開のため checkpoint.sql を復元中"),
                            stage_detail=bi(
                                f"Restoring checkpoint.sql: {sent / (1024*1024):.1f} / {tot / (1024*1024):.1f} MB ({sent * 100.0 / max(1, tot):.1f}%)",
                                f"checkpoint.sql 復元中: {sent / (1024*1024):.1f} / {tot / (1024*1024):.1f} MB ({sent * 100.0 / max(1, tot):.1f}%)",
                            ),
                            percent=41.0 + (sent / max(1, tot)) * 3.0,
                        ),
                    )
                    timings["resume_restore_checkpoint"] = round(time.monotonic() - t0, 2)

                # Stage 5: Execute combined faulty post-checkpoint CALLs with binlog ON
                with self._connect(db=DB_NAME) as conn:
                    with conn.cursor() as c:
                        c.execute("FLUSH BINARY LOGS")
                        binlog_file = self._current_binlog_file(c)

                self._update_db_progress(
                    stage_index=5,
                    stage_name=bi("5/7 Executing Post-Checkpoint Faulty DB Transactions (Binlog ON)", "5/7 チェックポイント後・単一障害DBトランザクション実行 (Binlog ON)"),
                    stage_detail=bi(f"Executing 0 / {len(post_calls):,} tx (with S1/S2/S3 faults)...", f"0 / {len(post_calls):,} tx 実行中 (S1・S2・S3 の障害を含む)..."),
                    percent=44.0,
                    stage_current=0,
                    stage_target=len(post_calls),
                    log=bi(
                        f"[5/7] Executing {len(post_calls):,} post-checkpoint transactions (binlog={binlog_file})...",
                        f"[5/7] チェックポイント後の {len(post_calls):,} 件のトランザクションを実行中 (binlog={binlog_file})...",
                    ),
                )
                t0 = time.monotonic()
                self._execute_calls_with_progress(
                    DB_NAME,
                    post_calls,
                    log_bin=True,
                    progress_cb=lambda cur, tot: self._update_db_progress(
                        stage_index=5,
                        stage_name=bi("5/7 Executing Post-Checkpoint Faulty DB Transactions (Binlog ON)", "5/7 チェックポイント後・単一障害DBトランザクション実行 (Binlog ON)"),
                        stage_detail=bi(
                            f"{cur:,} / {tot:,} tx committed ({cur * 100.0 / max(1, tot):.1f}%)",
                            f"{cur:,} / {tot:,} tx コミット済 ({cur * 100.0 / max(1, tot):.1f}%)",
                        ),
                        percent=44.0 + (cur / max(1, tot)) * 28.0,
                        stage_current=cur,
                        stage_target=tot,
                    ),
                )
                with self._connect(db=DB_NAME) as conn:
                    with conn.cursor() as c:
                        c.execute("FLUSH BINARY LOGS")
                timings["faulty_post"] = round(time.monotonic() - t0, 2)

                # Copy binlog & dump latest.sql
                shutil.copy2(self.mysql_dir / binlog_file, self.state_dir / binlog_file)
                (self.state_dir / "workload.index").write_text(f"{binlog_file}\n", encoding="utf-8")
                self._dump_db(DB_NAME, self.state_dir / "latest.sql")

                # Stage 6: statelogd
                self._update_db_progress(
                    stage_index=6,
                    stage_name=bi("6/7 Running statelogd (Binlog → .ultstatelog)", "6/7 statelogd 実行 (Binlog → .ultstatelog)"),
                    stage_detail=bi(
                        f"Extracting state log (RW sets) for {len(post_calls):,} transactions...",
                        f"{len(post_calls):,} 件のトランザクションの状態ログ (RW set) を抽出中...",
                    ),
                    percent=76.0,
                    stage_current=0,
                    stage_target=len(post_calls),
                    log=bi(
                        f"[6/7] Faulty DB done ({timings['faulty_post']:.1f}s) → running statelogd...",
                        f"[6/7] 障害DB構築完了 ({timings['faulty_post']:.1f}s) → statelogd を実行中...",
                    ),
                )
                t0 = time.monotonic()
                self._run_ultraverse_cmd("statelogd", [str(ROOT / "build/src/statelogd"), "-c", str(cfg_base)])
                timings["statelogd"] = round(time.monotonic() - t0, 2)

                # Purge raw binlog after statelogd finishes
                (self.state_dir / binlog_file).unlink(missing_ok=True)
                try:
                    with self._connect() as conn:
                        with conn.cursor() as c:
                            cur_bin = self._current_binlog_file(c)
                            c.execute(f"PURGE BINARY LOGS TO '{cur_bin}'")
                except Exception:
                    pass
            else:
                # Resuming in Stage 7: make sure retail_demo is populated in MySQL
                db_ready_in_mysql = False
                try:
                    with self._connect() as conn:
                        with conn.cursor() as c:
                            c.execute("SHOW DATABASES LIKE %s", (DB_NAME,))
                            if c.fetchone():
                                c.execute(f"SHOW TABLES FROM `{DB_NAME}`")
                                tbls = {r[0] for r in c.fetchall()}
                                if ALLOWED_TABLE_NAMES.issubset(tbls):
                                    db_ready_in_mysql = True
                except Exception:
                    db_ready_in_mysql = False
                if not db_ready_in_mysql:
                    self._update_db_progress(
                        stage_index=7,
                        stage_name=bi("7/7 Restoring latest.sql before resuming", "7/7 再開のため latest.sql を復元中"),
                        stage_detail=bi("Restoring persisted latest.sql into retail_demo...", "保存済み latest.sql を retail_demo に復元中..."),
                        percent=82.0,
                        log=bi("[Resume 7/7] Restoring latest.sql into retail_demo...", "[再開 7/7] latest.sql を retail_demo に復元中..."),
                    )
                    self._restore_sql_file(self.state_dir / "latest.sql", DB_NAME)

            # Stage 7: make_cluster + prepare-common
            if resume_from <= 71:
                self._update_db_progress(
                    stage_index=7,
                    stage_name=bi("7/7 Running make_cluster & prepare-common", "7/7 make_cluster および prepare-common 実行"),
                    stage_detail=bi("Building key cluster indices (.ultcluster, .ultindex)...", "キークラスタインデックス (.ultcluster, .ultindex) を生成中..."),
                    percent=84.0,
                    stage_current=1,
                    stage_target=2,
                    log=bi(
                        "[7/7] Running make_cluster...",
                        "[7/7] make_cluster を実行中...",
                    ),
                )
                t0 = time.monotonic()
                self._run_ultraverse_cmd(
                    "make_cluster",
                    [str(ROOT / "build/src/db_state_change"), str(cfg_base), "make_cluster"],
                )
                timings["make_cluster"] = round(time.monotonic() - t0, 2)

            self._update_db_progress(
                stage_index=7,
                stage_name=bi("7/7 Running make_cluster & prepare-common", "7/7 make_cluster および prepare-common 実行"),
                stage_detail=bi("Generating scenario-independent summary (.ultprepcommon)...", "シナリオ共通の事前分析ファイル (.ultprepcommon) を生成中..."),
                percent=92.0,
                stage_current=2,
                stage_target=2,
                log=bi(
                    "[7/7] Running prepare-common...",
                    "[7/7] prepare-common を実行中...",
                ),
            )
            t0 = time.monotonic()
            self._run_ultraverse_cmd(
                "prepare_common",
                [str(ROOT / "build/src/db_state_change"), str(cfg_base), "prepare-common"],
            )
            timings["prepare_common"] = round(time.monotonic() - t0, 2)

            table_counts = self._fetch_table_counts()
            total_elapsed = round(time.monotonic() - t_all, 2)
            created_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            meta = {
                "ready": True,
                "data_dir": str(self.data_dir),
                "created_at": created_at,
                "pre_tx_count": len(pre_calls),
                "post_tx_count": len(post_calls),
                "total_elapsed_sec": total_elapsed,
                "timings": timings,
                "table_counts": table_counts,
            }
            (self.state_dir / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

            with self.lock:
                self.db_status.update({
                    "state": "ready",
                    "stage_index": 7,
                    "stage_total": 7,
                    "stage_name": bi("Completed", "作成完了"),
                    "stage_detail": bi(
                        f"Database and all Ultraverse pre-analysis artifacts are ready (total {total_elapsed:.1f}s).",
                        f"DB およびすべての Ultraverse 事前分析データの準備が完了しました（合計 {total_elapsed:.1f}秒）。",
                    ),
                    "stage_current": len(post_calls),
                    "stage_target": len(post_calls),
                    "percent": 100.0,
                    "elapsed_sec": total_elapsed,
                    "error": None,
                    "table_counts": table_counts,
                    "created_at": created_at,
                    "timings": timings,
                    "logs": (self.db_status["logs"] + [bi(
                        f"[Done] Full DB and pre-analysis pipeline completed in {total_elapsed:.1f}s.",
                        f"[完了] DB および事前分析パイプラインが {total_elapsed:.1f}秒で完了しました。",
                    )])[-40:],
                })
        except Exception as e:
            with self.lock:
                self.db_status["state"] = "error"
                self.db_status["error"] = str(e)
                self.db_status["stage_name"] = bi("Error", "エラー発生")
                self.db_status["stage_detail"] = bi(str(e), str(e))
                self.db_status["logs"] = (self.db_status["logs"] + [bi(f"[Error] {e}", f"[エラー] {e}")])[-40:]

    def _run_ultraverse_cmd(self, name: str, argv: list[str], extra_env: dict[str, str] | None = None) -> str:
        log_path = self.state_dir / f"{name}.log"
        env = dict(self.env)
        if extra_env:
            env.update(extra_env)
        with log_path.open("w", encoding="utf-8") as logf:
            res = subprocess.run(
                argv,
                cwd=str(self.state_dir),
                env=env,
                stdout=logf,
                stderr=subprocess.STDOUT,
            )
        text = log_path.read_text(encoding="utf-8", errors="replace")
        if res.returncode != 0:
            raise RuntimeError(f"{name} failed (rc={res.returncode}):\n{text[-1200:]}")
        return text

    def _execute_calls_with_progress(
        self,
        db_name: str,
        calls: list[tuple[str, list[Any]]],
        *,
        log_bin: bool,
        progress_cb: Any = None,
        cancel_event: threading.Event | None = None,
    ) -> float:
        t0 = time.monotonic()
        total = len(calls)
        with self._connect(db=db_name, autocommit=True) as conn:
            with conn.cursor() as c:
                c.execute("SET sql_log_bin=1" if log_bin else "SET sql_log_bin=0")
                c.execute("SET autocommit=0")
                last_report = time.monotonic()
                for i, (proc, args) in enumerate(calls, 1):
                    if cancel_event is not None and (i % 50 == 0) and cancel_event.is_set():
                        c.execute("ROLLBACK")
                        raise InterruptedError("cancelled")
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
                    if progress_cb is not None and (i == total or i % 200 == 0 or (time.monotonic() - last_report) >= 0.08):
                        progress_cb(i, total)
                        last_report = time.monotonic()
                c.execute("SET autocommit=1")
                c.execute("SET sql_log_bin=0")
        return time.monotonic() - t0

    # ------------------------------------------------------------------
    # Table Browser
    # ------------------------------------------------------------------
    def query_table_page(self, table: str, offset: int = 0, limit: int = 50) -> dict[str, Any]:
        if table not in ALLOWED_TABLE_NAMES:
            raise ValueError(f"Unknown table: {table}")
        with self.lock:
            if self.db_status["state"] != "ready":
                raise RuntimeError("Database is not ready yet.")
            total_count = int(self.db_status["table_counts"].get(table, 0))

        limit = max(1, min(limit, 200))
        offset = max(0, offset)
        with self._connect(db=DB_NAME) as conn:
            with conn.cursor() as c:
                c.execute(f"SELECT * FROM `{table}` LIMIT %s OFFSET %s", (limit, offset))
                cols = [d[0] for d in c.description]
                rows = [[fmt_val(v) for v in r] for r in c.fetchall()]
                if total_count == 0:
                    c.execute(f"SELECT COUNT(*) FROM `{table}`")
                    total_count = int(c.fetchone()[0])
        return {
            "table": table,
            "columns": cols,
            "rows": rows,
            "offset": offset,
            "limit": limit,
            "total_count": total_count,
            "has_more": (offset + len(rows)) < total_count,
        }

    # ------------------------------------------------------------------
    # What-if Analysis (Load Checkpoint / Replay / Cancel)
    # ------------------------------------------------------------------
    def _drop_db_quiet(self, db_name: str | None) -> None:
        if not db_name:
            return
        try:
            with self._connect() as conn:
                with conn.cursor() as c:
                    c.execute("SET sql_log_bin=0")
                    c.execute(f"DROP DATABASE IF EXISTS `{db_name}`")
        except Exception:
            pass

    def _prepare_action_for(self, scenario: ScenarioSpec) -> str:
        parts: list[str] = []
        if scenario.rollback_indices:
            parts.append("rollback=" + ",".join(map(str, scenario.rollback_indices)))
        if scenario.prepend_index is not None and scenario.prepend_sql is not None:
            pfile = self.state_dir / f"prepend_{scenario.name}.sql"
            pfile.write_text(scenario.prepend_sql, encoding="utf-8")
            parts.append(f"prepend={scenario.prepend_index},{pfile.name}")
        return ":".join(parts)

    def get_whatif_status(self, known_seq: dict[str, int] | None = None) -> dict[str, Any]:
        with self.lock:
            db_ready = self.db_status["state"] == "ready"
            out: dict[str, Any] = {
                "server_boot_id": self.boot_id,
                "db_ready": db_ready,
                "active_scenario": self.active_whatif_scenario,
                "scenarios": {},
            }
            for name, st in self.whatif_states.items():
                elapsed = st.elapsed_sec
                if st.status in ("loading", "replaying") and st.started_at > 0:
                    elapsed = round(time.monotonic() - st.started_at, 1)
                unchanged = (
                    known_seq is not None
                    and name in known_seq
                    and known_seq[name] == st.result_seq
                )
                entry: dict[str, Any] = {
                    "name": name,
                    "status": st.status,
                    "mode": st.mode,
                    "loaded_mode": st.loaded_mode,
                    "message": st.message,
                    "stage": st.stage,
                    "current_tx": st.current_tx,
                    "total_tx": st.total_tx,
                    "percent": round(st.percent, 1),
                    "elapsed_sec": elapsed,
                    "selected_tx": st.selected_tx,
                    "load_elapsed_sec": round(st.load_elapsed_sec, 3),
                    "prepare_unique_sec": round(st.prepare_unique_sec, 3),
                    "result_seq": st.result_seq,
                    "error": st.error,
                }
                if unchanged:
                    entry["last_result_unchanged"] = True
                else:
                    entry["last_result"] = st.last_result
                out["scenarios"][name] = entry
            return out

    def start_load_checkpoint(self, scenario_name: str, mode: str) -> tuple[bool, dict[str, str]]:
        if scenario_name not in self.whatif_states:
            return False, bi(f"Unknown scenario: {scenario_name}", f"不明なシナリオ: {scenario_name}")
        if mode not in ("ultraverse", "full-replay"):
            return False, bi(f"Unknown mode: {mode}", f"不明なモード: {mode}")

        with self.lock:
            if self.db_status["state"] != "ready":
                return False, bi(
                    "Database has not been created yet. Please create the DB first in the DB Creation tab.",
                    "データベースはまだ作成されていません。先に DB作成 タブで DB を作成してください。",
                )
            if self.active_whatif_scenario is not None:
                return False, bi(
                    f"Scenario {self.active_whatif_scenario} is currently running.",
                    f"現在 {self.active_whatif_scenario} の処理が実行中です。",
                )

            st = self.whatif_states[scenario_name]
            if st.ckpt_db:
                self._drop_db_quiet(st.ckpt_db)
                st.ckpt_db = None

            st.status = "loading"
            st.mode = mode
            st.loaded_mode = None
            st.stage = (
                bi("Loading Checkpoint (with concurrent prepare-unique)", "チェックポイント読込中（prepare-unique 同時実行）")
                if mode == "ultraverse"
                else bi("Loading Checkpoint", "チェックポイント読込中")
            )
            st.message = bi(
                "Loading checkpoint backup into temporary database...",
                "チェックポイントバックアップを一時 DB にロードしています...",
            )
            st.current_tx = 0
            st.total_tx = 0
            st.percent = 0.0
            st.elapsed_sec = 0.0
            st.started_at = time.monotonic()
            st.error = None
            st.cancel_event.clear()
            st.active_procs.clear()
            self.active_whatif_scenario = scenario_name

        t = threading.Thread(target=self._run_load_checkpoint_worker, args=(scenario_name, mode), daemon=True)
        t.start()
        return True, bi("Started loading checkpoint.", "チェックポイント読込を開始しました。")

    def _run_load_checkpoint_worker(self, scenario_name: str, mode: str) -> None:
        st = self.whatif_states[scenario_name]
        scenario = self.scenarios_by_name[scenario_name]
        ckpt_db = f"ult_web_ckpt_{scenario_name.lower()}_{int(time.time())}"
        t0 = time.monotonic()
        prep_err: list[Exception] = []
        prep_time_box: list[float] = [0.0]
        selected_count_box: list[int] = [len(scenario.corrected_post_calls)]

        try:
            with self.lock:
                st.ckpt_db = ckpt_db

            prep_thread: threading.Thread | None = None
            if mode == "ultraverse":
                prepare_action = self._prepare_action_for(scenario)
                cfg_mode = self._write_ultraverse_config(
                    f"ultraverse.{scenario_name}.web.json",
                    disable_row_pruning=False,
                    transitive_row_selection=True,
                    keep_intermediate=True,
                )
                (self.state_dir / "retail.ultreplayplan").unlink(missing_ok=True)
                report_path = self.state_dir / f"web_{scenario_name}_prep_unique.report.json"

                def run_prep_unique() -> None:
                    try:
                        env = dict(self.env, ULTRAVERSE_REPORT_NAME=str(report_path))
                        log_path = self.state_dir / f"web_{scenario_name}_prep_unique.log"
                        with log_path.open("w", encoding="utf-8") as logf:
                            proc = subprocess.Popen(
                                [
                                    str(ROOT / "build/src/db_state_change"),
                                    "--replay-from", "0",
                                    str(cfg_mode),
                                    f"prepare-unique:{prepare_action}",
                                ],
                                cwd=str(self.state_dir),
                                env=env,
                                stdout=logf,
                                stderr=subprocess.STDOUT,
                            )
                            with self.lock:
                                st.active_procs.append(proc)
                            try:
                                rc = proc.wait()
                            finally:
                                with self.lock:
                                    if proc in st.active_procs:
                                        st.active_procs.remove(proc)
                        if st.cancel_event.is_set():
                            return
                        if rc != 0:
                            tail = log_path.read_text(encoding="utf-8", errors="replace")[-1200:]
                            raise RuntimeError(f"prepare-unique failed (rc={rc}):\n{tail}")
                        rep = json.loads(report_path.read_text(encoding="utf-8"))
                        prep_time_box[0] = float(rep.get("executionTime", 0.0))
                        plan_pb = self.pb.StateChangeReplayPlan.FromString(
                            (self.state_dir / "retail.ultreplayplan").read_bytes()
                        )
                        selected_count_box[0] = len(plan_pb.gids)
                        # Copy scenario-specific plan so switching tabs cannot clobber it
                        shutil.copy2(
                            self.state_dir / "retail.ultreplayplan",
                            self.state_dir / f"retail.{scenario_name}.ultreplayplan",
                        )
                    except Exception as ex:
                        prep_err.append(ex)

                prep_thread = threading.Thread(target=run_prep_unique, daemon=True)
                prep_thread.start()

            def on_load_progress(sent: int, total: int) -> None:
                pct = min(99.0, (sent / max(1, total)) * 99.0)
                mb_sent = sent / (1024 * 1024)
                mb_tot = total / (1024 * 1024)
                with self.lock:
                    st.percent = pct
                    if sent >= total:
                        st.message = bi(
                            f"Finalizing checkpoint import ({mb_tot:.1f} MB)..."
                            + (" · waiting for prepare-unique" if mode == "ultraverse" else ""),
                            f"チェックポイントのインポートを完了処理中 ({mb_tot:.1f} MB)..."
                            + (" · prepare-unique 完了待ち" if mode == "ultraverse" else ""),
                        )
                    else:
                        st.message = bi(
                            f"Loading checkpoint.sql: {mb_sent:.1f} / {mb_tot:.1f} MB ({pct:.1f}%)"
                            + (" · running prepare-unique concurrently" if mode == "ultraverse" else ""),
                            f"checkpoint.sql 読込中: {mb_sent:.1f} / {mb_tot:.1f} MB ({pct:.1f}%)"
                            + (" · prepare-unique 同時実行中" if mode == "ultraverse" else ""),
                        )

            self._restore_sql_file(
                self.state_dir / "checkpoint.sql",
                ckpt_db,
                cancel_event=st.cancel_event,
                progress_cb=on_load_progress,
                proc_holder=st.active_procs,
            )

            if prep_thread is not None:
                prep_thread.join()
                if prep_err and not st.cancel_event.is_set():
                    raise prep_err[0]

            if st.cancel_event.is_set():
                raise InterruptedError("cancelled")

            elapsed = time.monotonic() - t0
            with self.lock:
                st.status = "loaded"
                st.loaded_mode = mode
                st.percent = 100.0
                st.elapsed_sec = round(elapsed, 2)
                st.load_elapsed_sec = elapsed
                st.prepare_unique_sec = prep_time_box[0]
                st.selected_tx = selected_count_box[0]
                st.total_tx = selected_count_box[0]
                st.current_tx = 0
                st.stage = bi("Checkpoint Loaded", "チェックポイント読込完了")
                if mode == "ultraverse":
                    st.message = bi(
                        f"Checkpoint loaded ({elapsed:.2f}s) · Ultraverse selected transactions: "
                        f"{selected_count_box[0]:,} / {self.post_tx_count:,}. Click 'Replay' to start.",
                        f"チェックポイント読込完了 ({elapsed:.2f}秒) · Ultraverse 選択トランザクション: "
                        f"{selected_count_box[0]:,} / {self.post_tx_count:,} 件。「リプレイ実行」ボタンを押してください。",
                    )
                else:
                    st.message = bi(
                        f"Checkpoint loaded ({elapsed:.2f}s) · full-replay target: "
                        f"{selected_count_box[0]:,} transactions. Click 'Replay' to start.",
                        f"チェックポイント読込完了 ({elapsed:.2f}秒) · full-replay 対象: "
                        f"{selected_count_box[0]:,} トランザクション。「リプレイ実行」ボタンを押してください。",
                    )
        except InterruptedError:
            self._drop_db_quiet(ckpt_db)
            with self.lock:
                st.ckpt_db = None
                st.status = "idle"
                st.loaded_mode = None
                st.stage = bi("Cancelled", "キャンセル済")
                st.message = bi("Checkpoint loading was cancelled.", "チェックポイント読込がキャンセルされました。")
                st.percent = 0.0
        except Exception as e:
            self._drop_db_quiet(ckpt_db)
            with self.lock:
                st.ckpt_db = None
                st.status = "idle"
                st.loaded_mode = None
                st.error = str(e)
                st.stage = bi("Load Error", "読込エラー")
                st.message = bi(f"Error: {e}", f"エラー: {e}")
        finally:
            with self.lock:
                if self.active_whatif_scenario == scenario_name:
                    self.active_whatif_scenario = None

    def start_replay(self, scenario_name: str) -> tuple[bool, dict[str, str]]:
        if scenario_name not in self.whatif_states:
            return False, bi(f"Unknown scenario: {scenario_name}", f"不明なシナリオ: {scenario_name}")
        with self.lock:
            st = self.whatif_states[scenario_name]
            if st.status != "loaded" or not st.ckpt_db or not st.loaded_mode:
                return False, bi(
                    "Please complete 'Load Checkpoint' before running Replay.",
                    "リプレイを実行する前に、まずチェックポイント読込を完了してください。",
                )
            if self.active_whatif_scenario is not None:
                return False, bi(
                    f"Scenario {self.active_whatif_scenario} is currently running.",
                    f"現在 {self.active_whatif_scenario} の処理が実行中です。",
                )

            mode_label = "Ultraverse replay" if st.loaded_mode == "ultraverse" else "full-replay"
            st.status = "replaying"
            st.stage = bi(f"Running {mode_label}", f"{mode_label} 実行中")
            st.current_tx = 0
            st.total_tx = st.selected_tx
            st.percent = 0.0
            st.elapsed_sec = 0.0
            st.started_at = time.monotonic()
            st.error = None
            st.cancel_event.clear()
            st.active_procs.clear()
            st.message = bi(
                f"Replaying 0 / {st.total_tx:,} transactions...",
                f"0 / {st.total_tx:,} トランザクションを実行中...",
            )
            self.active_whatif_scenario = scenario_name

        t = threading.Thread(target=self._run_replay_worker, args=(scenario_name,), daemon=True)
        t.start()
        return True, bi("Started replay.", "リプレイを開始しました。")

    def _run_replay_worker(self, scenario_name: str) -> None:
        st = self.whatif_states[scenario_name]
        scenario = self.scenarios_by_name[scenario_name]
        ckpt_db = st.ckpt_db
        mode = st.loaded_mode
        assert ckpt_db is not None and mode is not None

        t0 = time.monotonic()
        try:
            if mode == "ultraverse":
                # Ensure scenario's own replay plan is active at retail.ultreplayplan
                scen_plan = self.state_dir / f"retail.{scenario_name}.ultreplayplan"
                if scen_plan.exists():
                    shutil.copy2(scen_plan, self.state_dir / "retail.ultreplayplan")

                plan_pb = self.pb.StateChangeReplayPlan.FromString(
                    (self.state_dir / "retail.ultreplayplan").read_bytes()
                )
                total_to_replay = len(plan_pb.gids) + len(plan_pb.user_queries)
                with self.lock:
                    st.total_tx = total_to_replay

                cfg_mode = self._write_ultraverse_config(
                    f"ultraverse.{scenario_name}.web.json",
                    disable_row_pruning=False,
                    transitive_row_selection=True,
                    keep_intermediate=True,
                )
                report_path = self.state_dir / f"web_{scenario_name}_replay.report.json"
                log_path = self.state_dir / f"web_{scenario_name}_replay.log"
                env = dict(self.env, ULTRAVERSE_REPORT_NAME=str(report_path))

                # Run Ultraverse replay on already-loaded ckpt_db (--no-exec-replace-query keeps base retail_demo pristine!)
                proc = subprocess.Popen(
                    [
                        str(ROOT / "build/src/db_state_change"),
                        "--replay-from", "0",
                        "--use-intermediate-db", ckpt_db,
                        "--no-exec-replace-query",
                        str(cfg_mode),
                        "replay",
                    ],
                    cwd=str(self.state_dir),
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                )
                with self.lock:
                    st.active_procs.append(proc)

                replayed = 0
                last_ui_update = time.monotonic()
                try:
                    with log_path.open("w", encoding="utf-8") as logf:
                        assert proc.stdout is not None
                        for line in proc.stdout:
                            logf.write(line)
                            if st.cancel_event.is_set():
                                proc.terminate()
                                break
                            if "replaying transaction #" in line:
                                replayed += 1
                                now = time.monotonic()
                                if replayed == total_to_replay or replayed % 10 == 0 or (now - last_ui_update) >= 0.08:
                                    pct = min(99.0, (replayed / max(1, total_to_replay)) * 100.0)
                                    with self.lock:
                                        st.current_tx = min(replayed, total_to_replay)
                                        st.percent = pct
                                        st.message = bi(
                                            f"Ultraverse replay: executing {min(replayed, total_to_replay):,} / {total_to_replay:,} transactions ({pct:.1f}%)",
                                            f"Ultraverse replay: {min(replayed, total_to_replay):,} / {total_to_replay:,} トランザクション実行中 ({pct:.1f}%)",
                                        )
                                    last_ui_update = now
                    rc = proc.wait()
                finally:
                    with self.lock:
                        if proc in st.active_procs:
                            st.active_procs.remove(proc)

                if st.cancel_event.is_set():
                    raise InterruptedError("cancelled")
                if rc != 0:
                    tail = log_path.read_text(encoding="utf-8", errors="replace")[-1200:]
                    raise RuntimeError(f"Ultraverse replay failed (rc={rc}):\n{tail}")

                rep = json.loads(report_path.read_text(encoding="utf-8"))
                exec_time = float(rep.get("executionTime", time.monotonic() - t0))
                exec_count = int(rep.get("executedGidCount", total_to_replay))

                # Extract exact before -> after changed rows using replaceQuery predicates
                with self.lock:
                    st.stage = bi("Computing Changed Records", "変更レコードを集計中")
                    st.current_tx = exec_count
                    st.total_tx = max(total_to_replay, exec_count)
                    st.percent = 99.0
                diff_data = self._compute_diff_from_replace_queries(ckpt_db, list(plan_pb.replace_queries))

            else:
                # full-replay on already-loaded ckpt_db
                if scenario.prepend_sql is None:
                    # Pure rollback (S3): native db_state_change full-replay on ckpt_db
                    prepare_action = self._prepare_action_for(scenario)
                    cfg_full = self._write_ultraverse_config(
                        f"ultraverse.{scenario_name}.full.web.json",
                        disable_row_pruning=False,
                        transitive_row_selection=False,
                        keep_intermediate=True,
                    )
                    report_path = self.state_dir / f"web_{scenario_name}_full_replay.report.json"
                    log_path = self.state_dir / f"web_{scenario_name}_full_replay.log"
                    env = dict(self.env, ULTRAVERSE_REPORT_NAME=str(report_path))
                    total_to_replay = len(scenario.corrected_post_calls)
                    with self.lock:
                        st.total_tx = total_to_replay

                    proc = subprocess.Popen(
                        [
                            str(ROOT / "build/src/db_state_change"),
                            "--use-intermediate-db", ckpt_db,
                            str(cfg_full),
                            f"full-replay:{prepare_action}",
                        ],
                        cwd=str(self.state_dir),
                        env=env,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        bufsize=1,
                    )
                    with self.lock:
                        st.active_procs.append(proc)

                    try:
                        with log_path.open("w", encoding="utf-8") as logf:
                            assert proc.stdout is not None
                            for line in proc.stdout:
                                logf.write(line)
                                if st.cancel_event.is_set():
                                    proc.terminate()
                                    break
                                m = re.search(r"fullReplay\(\): executed (\d+) transactions", line)
                                if m:
                                    cur = int(m.group(1))
                                    pct = min(99.0, (cur / max(1, total_to_replay)) * 100.0)
                                    with self.lock:
                                        st.current_tx = cur
                                        st.percent = pct
                                        st.message = bi(
                                            f"full-replay: executing {cur:,} / {total_to_replay:,} transactions ({pct:.1f}%)",
                                            f"full-replay: {cur:,} / {total_to_replay:,} トランザクション実行中 ({pct:.1f}%)",
                                        )
                        rc = proc.wait()
                    finally:
                        with self.lock:
                            if proc in st.active_procs:
                                st.active_procs.remove(proc)

                    if st.cancel_event.is_set():
                        raise InterruptedError("cancelled")
                    if rc != 0:
                        tail = log_path.read_text(encoding="utf-8", errors="replace")[-1200:]
                        raise RuntimeError(f"full-replay failed (rc={rc}):\n{tail}")

                    rep = json.loads(report_path.read_text(encoding="utf-8"))
                    exec_time = float(rep.get("executionTime", time.monotonic() - t0))
                    exec_count = int(rep.get("executedGidCount", total_to_replay))
                else:
                    # Rollback+prepend or prepend (S1 / S2): execute full corrected CALLs directly on ckpt_db
                    total_to_replay = len(scenario.corrected_post_calls)
                    with self.lock:
                        st.total_tx = total_to_replay

                    def on_full_prog(cur: int, tot: int) -> None:
                        pct = min(99.0, (cur / max(1, tot)) * 100.0)
                        with self.lock:
                            st.current_tx = cur
                            st.percent = pct
                            st.message = bi(
                                f"full-replay: executing {cur:,} / {tot:,} transactions ({pct:.1f}%)",
                                f"full-replay: {cur:,} / {tot:,} トランザクション実行中 ({pct:.1f}%)",
                            )

                    exec_time = self._execute_calls_with_progress(
                        ckpt_db,
                        scenario.corrected_post_calls,
                        log_bin=False,
                        progress_cb=on_full_prog,
                        cancel_event=st.cancel_event,
                    )
                    exec_count = total_to_replay

                with self.lock:
                    st.stage = bi("Computing Changed Records", "変更レコードを集計中")
                    st.current_tx = exec_count
                    st.percent = 99.0
                diff_data = self._compute_full_sql_diff(ckpt_db)

            wall_time = time.monotonic() - t0
            self._drop_db_quiet(ckpt_db)

            total_changed_rows = sum(t["total_changes"] for t in diff_data)
            result_payload = {
                "scenario": scenario_name,
                "mode": mode,
                "replay_time_sec": round(exec_time, 3),
                "wall_time_sec": round(wall_time, 3),
                "executed_tx": exec_count,
                "post_checkpoint_tx": self.post_tx_count,
                "total_changed_rows": total_changed_rows,
                "tables": diff_data,
                "completed_at": datetime.now().strftime("%H:%M:%S"),
            }
            mode_label = "Ultraverse replay" if mode == "ultraverse" else "full-replay"
            with self.lock:
                st.ckpt_db = None
                st.loaded_mode = None
                st.status = "idle"
                st.current_tx = exec_count
                st.total_tx = exec_count
                st.percent = 100.0
                st.elapsed_sec = round(exec_time, 3)
                st.stage = bi("Replay Completed", "リプレイ完了")
                st.message = bi(
                    f"{mode_label} completed! Total time: {exec_time:.3f}s "
                    f"({exec_count:,} / {self.post_tx_count:,} tx executed, {total_changed_rows:,} rows changed)",
                    f"{mode_label} 完了！合計所要時間: {exec_time:.3f}秒 "
                    f"({exec_count:,} / {self.post_tx_count:,} tx 実行、変更レコード {total_changed_rows:,} 件)",
                )
                st.last_result = result_payload
                st.result_seq += 1
        except InterruptedError:
            self._drop_db_quiet(ckpt_db)
            with self.lock:
                st.ckpt_db = None
                st.loaded_mode = None
                st.status = "idle"
                st.stage = bi("Cancelled", "キャンセル済")
                st.message = bi(
                    "Replay was cancelled and all temporary work data was cleaned up.",
                    "リプレイがキャンセルされ、一時作業データをすべて削除しました。",
                )
                st.percent = 0.0
                st.current_tx = 0
        except Exception as e:
            self._drop_db_quiet(ckpt_db)
            with self.lock:
                st.ckpt_db = None
                st.loaded_mode = None
                st.status = "idle"
                st.error = str(e)
                st.stage = bi("Replay Error", "リプレイエラー")
                st.message = bi(f"Error: {e}", f"エラー: {e}")
        finally:
            with self.lock:
                if self.active_whatif_scenario == scenario_name:
                    self.active_whatif_scenario = None

    def cancel_whatif(self, scenario_name: str) -> tuple[bool, dict[str, str]]:
        if scenario_name not in self.whatif_states:
            return False, bi(f"Unknown scenario: {scenario_name}", f"不明なシナリオ: {scenario_name}")
        with self.lock:
            st = self.whatif_states[scenario_name]
            st.cancel_event.set()
            procs = list(st.active_procs)
            ckpt_db = st.ckpt_db
            was_loaded_only = st.status == "loaded"
        for p in procs:
            try:
                p.terminate()
            except Exception:
                pass
        if was_loaded_only:
            self._drop_db_quiet(ckpt_db)
            with self.lock:
                st.ckpt_db = None
                st.loaded_mode = None
                st.status = "idle"
                st.stage = bi("Cancelled", "キャンセル済")
                st.message = bi(
                    "Loaded checkpoint was cancelled and cleaned up.",
                    "読込済みのチェックポイントをキャンセル・削除しました。",
                )
                st.percent = 0.0
        return True, bi("Cancellation processed.", "キャンセル要求を処理しました。")

    # ------------------------------------------------------------------
    # Fast Exact Before -> After SQL Diffs (across all 8 tracked tables)
    # ------------------------------------------------------------------
    def _compute_diff_from_replace_queries(
        self,
        ckpt_db: str,
        replace_queries: list[str],
    ) -> list[dict[str, Any]]:
        """Extract exact WHERE predicates per table from Ultraverse replaceQueries
        and diff retail_demo (before) vs ckpt_db (after) on those predicates.
        """
        where_by_table: dict[str, list[str]] = {}
        full_table_scan: set[str] = set()
        pat = re.compile(
            r"^\s*DELETE\s+FROM\s+`?(\w+)`?(?:\s+WHERE\s+(.+))?\s*;?\s*$",
            re.I | re.S,
        )
        trunc_pat = re.compile(r"^\s*TRUNCATE(?:\s+TABLE)?\s+`?(\w+)`?\s*;?\s*$", re.I)
        for stmt in replace_queries:
            s = stmt.strip()
            tm = trunc_pat.match(s)
            if tm:
                full_table_scan.add(tm.group(1).lower())
                continue
            m = pat.match(s)
            if not m:
                continue
            tbl = m.group(1).lower()
            cond = m.group(2)
            if cond and cond.strip():
                where_by_table.setdefault(tbl, []).append(f"({cond.strip()})")
            else:
                full_table_scan.add(tbl)

        results: list[dict[str, Any]] = []
        with self._connect() as conn:
            for tbl, pk_cols, all_cols in DIFF_TABLE_SPECS:
                if tbl not in where_by_table and tbl not in full_table_scan:
                    continue
                if tbl in full_table_scan:
                    table_diff = self._diff_single_table_sql(conn, tbl, pk_cols, all_cols, ckpt_db)
                else:
                    # Fetch matching slice from retail_demo and ckpt_db and diff by PK in Python
                    where_sql = " OR ".join(where_by_table[tbl])
                    # Replace qualified `tbl.col` so it works seamlessly with USE or unqualified table
                    col_list = ", ".join(f"`{c}`" for c in all_cols)
                    pk_indices = [all_cols.index(pk) for pk in pk_cols]
                    with conn.cursor() as c:
                        c.execute(f"SELECT {col_list} FROM `{DB_NAME}`.`{tbl}` AS `{tbl}` WHERE {where_sql}")
                        before_map = {
                            tuple(fmt_val(r[i]) for i in pk_indices): [fmt_val(v) for v in r]
                            for r in c.fetchall()
                        }
                        c.execute(f"SELECT {col_list} FROM `{ckpt_db}`.`{tbl}` AS `{tbl}` WHERE {where_sql}")
                        after_map = {
                            tuple(fmt_val(r[i]) for i in pk_indices): [fmt_val(v) for v in r]
                            for r in c.fetchall()
                        }
                    table_diff = self._build_table_diff_from_maps(tbl, pk_cols, all_cols, before_map, after_map)
                if table_diff["total_changes"] > 0:
                    results.append(table_diff)
        return results

    def _compute_full_sql_diff(self, ckpt_db: str) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        with self._connect() as conn:
            for tbl, pk_cols, all_cols in DIFF_TABLE_SPECS:
                table_diff = self._diff_single_table_sql(conn, tbl, pk_cols, all_cols, ckpt_db)
                if table_diff["total_changes"] > 0:
                    results.append(table_diff)
        return results

    def _diff_single_table_sql(
        self,
        conn: pymysql.Connection,
        tbl: str,
        pk_cols: list[str],
        all_cols: list[str],
        ckpt_db: str,
    ) -> dict[str, Any]:
        non_pk = [c for c in all_cols if c not in pk_cols]
        join_on = " AND ".join(f"b.`{pk}` = a.`{pk}`" for pk in pk_cols)
        b_cols = ", ".join(f"b.`{c}`" for c in all_cols)
        a_cols = ", ".join(f"a.`{c}`" for c in all_cols)
        n = len(all_cols)

        changes: list[dict[str, Any]] = []
        updated_cnt = 0
        inserted_cnt = 0
        deleted_cnt = 0

        with conn.cursor() as c:
            if non_pk:
                neq_expr = " OR ".join(f"NOT (b.`{col}` <=> a.`{col}`)" for col in non_pk)
                c.execute(
                    f"SELECT {b_cols}, {a_cols} "
                    f"FROM `{DB_NAME}`.`{tbl}` b "
                    f"INNER JOIN `{ckpt_db}`.`{tbl}` a ON {join_on} "
                    f"WHERE {neq_expr}"
                )
                for row in c.fetchall():
                    before = [fmt_val(v) for v in row[:n]]
                    after = [fmt_val(v) for v in row[n:]]
                    changed_cols = [i for i in range(n) if before[i] != after[i]]
                    changes.append({
                        "kind": "UPDATE",
                        "before": before,
                        "after": after,
                        "changed_cols": changed_cols,
                    })
                    updated_cnt += 1

            # Deleted rows (present in before, absent in after)
            c.execute(
                f"SELECT {b_cols} "
                f"FROM `{DB_NAME}`.`{tbl}` b "
                f"LEFT JOIN `{ckpt_db}`.`{tbl}` a ON {join_on} "
                f"WHERE a.`{pk_cols[0]}` IS NULL"
            )
            for row in c.fetchall():
                changes.append({
                    "kind": "DELETE",
                    "before": [fmt_val(v) for v in row],
                    "after": None,
                    "changed_cols": list(range(n)),
                })
                deleted_cnt += 1

            # Inserted rows (present in after, absent in before)
            c.execute(
                f"SELECT {a_cols} "
                f"FROM `{ckpt_db}`.`{tbl}` a "
                f"LEFT JOIN `{DB_NAME}`.`{tbl}` b ON {join_on} "
                f"WHERE b.`{pk_cols[0]}` IS NULL"
            )
            for row in c.fetchall():
                changes.append({
                    "kind": "INSERT",
                    "before": None,
                    "after": [fmt_val(v) for v in row],
                    "changed_cols": list(range(n)),
                })
                inserted_cnt += 1

        return {
            "table": tbl,
            "columns": all_cols,
            "pk_columns": pk_cols,
            "updated": updated_cnt,
            "inserted": inserted_cnt,
            "deleted": deleted_cnt,
            "total_changes": len(changes),
            "changes": changes,
        }

    def _build_table_diff_from_maps(
        self,
        tbl: str,
        pk_cols: list[str],
        all_cols: list[str],
        before_map: dict[tuple[str, ...], list[str]],
        after_map: dict[tuple[str, ...], list[str]],
    ) -> dict[str, Any]:
        changes: list[dict[str, Any]] = []
        updated_cnt = 0
        inserted_cnt = 0
        deleted_cnt = 0
        n = len(all_cols)
        all_keys = sorted(set(before_map.keys()) | set(after_map.keys()))
        for k in all_keys:
            b = before_map.get(k)
            a = after_map.get(k)
            if b is not None and a is not None:
                if b != a:
                    changes.append({
                        "kind": "UPDATE",
                        "before": b,
                        "after": a,
                        "changed_cols": [i for i in range(n) if b[i] != a[i]],
                    })
                    updated_cnt += 1
            elif b is not None and a is None:
                changes.append({"kind": "DELETE", "before": b, "after": None, "changed_cols": list(range(n))})
                deleted_cnt += 1
            elif b is None and a is not None:
                changes.append({"kind": "INSERT", "before": None, "after": a, "changed_cols": list(range(n))})
                inserted_cnt += 1

        return {
            "table": tbl,
            "columns": all_cols,
            "pk_columns": pk_cols,
            "updated": updated_cnt,
            "inserted": inserted_cnt,
            "deleted": deleted_cnt,
            "total_changes": len(changes),
            "changes": changes,
        }


# ==============================================================================
# Embedded Single-Page Web Application (HTML + CSS + Vanilla JS)
# ==============================================================================

INDEX_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Ultraverse: Retail Loyalty Retroactive Demo</title>
<style>
  :root {
    --bg: #f4f6fa;
    --card: #ffffff;
    --border: #dde3ee;
    --text: #1c2434;
    --muted: #5a667a;
    --primary: #2563eb;
    --primary-dark: #1d4ed8;
    --danger: #dc2626;
    --danger-dark: #b91c1c;
    --success: #059669;
    --warn: #d97706;
    --soft-blue: #eff6ff;
    --soft-green: #ecfdf5;
    --soft-red: #fef2f2;
    --soft-amber: #fffbeb;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Noto Sans JP", "Hiragino Sans", "Yu Gothic", Roboto, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.55;
  }
  header {
    background: #0f172a;
    color: #fff;
    padding: 16px 28px 0 28px;
    border-bottom: 1px solid #1e293b;
  }
  .header-top {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 12px;
    padding-bottom: 14px;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 12px;
  }
  .brand-logo {
    width: 36px;
    height: 36px;
    border-radius: 9px;
    background: linear-gradient(135deg, #3b82f6, #10b981);
    display: flex;
    align-items: center;
    justify-content: center;
    font-weight: 800;
    font-size: 18px;
    color: #fff;
  }
  .brand h1 {
    margin: 0;
    font-size: 19px;
    font-weight: 700;
    letter-spacing: -0.2px;
  }
  .brand p {
    margin: 0;
    font-size: 12px;
    color: #94a3b8;
  }
  .status-pills {
    display: flex;
    gap: 8px;
    align-items: center;
  }
  .pill {
    padding: 4px 10px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
    background: #1e293b;
    color: #cbd5e1;
  }
  .pill.ready { background: #064e3b; color: #6ee7b7; }
  .pill.warn { background: #78350f; color: #fcd34d; }
  .pill.https { background: #1e3a8a; color: #93c5fd; }

  .top-tabs {
    display: flex;
    gap: 6px;
  }
  .top-tab {
    padding: 11px 22px;
    border: none;
    background: transparent;
    color: #94a3b8;
    font-size: 14px;
    font-weight: 600;
    cursor: pointer;
    border-bottom: 3px solid transparent;
    transition: all 0.15s;
  }
  .top-tab:hover { color: #e2e8f0; }
  .top-tab.active {
    color: #ffffff;
    border-bottom-color: #3b82f6;
  }

  main {
    max-width: 1320px;
    margin: 24px auto;
    padding: 0 22px 60px 22px;
  }
  .tab-panel { display: none; }
  .tab-panel.active { display: block; }

  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 22px 24px;
    margin-bottom: 20px;
    box-shadow: 0 1px 3px rgba(15, 23, 42, 0.04);
  }
  .card h2 {
    margin: 0 0 12px 0;
    font-size: 18px;
    font-weight: 700;
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .card h3 {
    margin: 18px 0 8px 0;
    font-size: 15px;
    font-weight: 700;
  }
  .muted { color: var(--muted); }

  .stat-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(175px, 1fr));
    gap: 12px;
    margin: 14px 0;
  }
  .stat-box {
    background: #f8fafc;
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px 16px;
  }
  .stat-label { font-size: 12px; color: var(--muted); margin-bottom: 4px; }
  .stat-val { font-size: 22px; font-weight: 800; color: var(--text); }
  .stat-sub { font-size: 11px; color: var(--muted); margin-top: 2px; }

  .callout {
    border-radius: 10px;
    padding: 14px 16px;
    margin: 12px 0;
    border-left: 4px solid var(--primary);
    background: var(--soft-blue);
    font-size: 14px;
  }
  .callout.warn {
    border-left-color: var(--warn);
    background: var(--soft-amber);
    color: #78350f;
  }
  .callout.success {
    border-left-color: var(--success);
    background: var(--soft-green);
    color: #065f46;
  }
  .callout.error {
    border-left-color: var(--danger);
    background: var(--soft-red);
    color: #991b1b;
  }

  .btn {
    padding: 10px 20px;
    border-radius: 8px;
    border: none;
    font-size: 14px;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.15s;
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }
  .btn:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }
  .btn-primary { background: var(--primary); color: #fff; }
  .btn-primary:hover:not(:disabled) { background: var(--primary-dark); }
  .btn-success { background: var(--success); color: #fff; }
  .btn-success:hover:not(:disabled) { background: #047857; }
  .btn-danger { background: var(--danger); color: #fff; }
  .btn-danger:hover:not(:disabled) { background: var(--danger-dark); }
  .btn-secondary {
    background: #eef2f7;
    color: var(--text);
    border: 1px solid var(--border);
  }
  .btn-secondary:hover:not(:disabled) { background: #e2e8f0; }

  .progress-wrap {
    margin-top: 14px;
    background: #f8fafc;
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 14px 16px;
  }
  .progress-header {
    display: flex;
    justify-content: space-between;
    font-size: 13px;
    font-weight: 600;
    margin-bottom: 8px;
  }
  .progress-bar-bg {
    height: 12px;
    background: #e2e8f0;
    border-radius: 999px;
    overflow: hidden;
  }
  .progress-bar-fill {
    height: 100%;
    width: 0%;
    background: linear-gradient(90deg, #2563eb, #10b981);
    transition: width 0.35s ease;
  }
  .progress-detail {
    margin-top: 8px;
    font-size: 13px;
    color: var(--muted);
    display: flex;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 8px;
  }
  .log-box {
    margin-top: 10px;
    background: #0f172a;
    color: #cbd5e1;
    font-family: var(--mono);
    font-size: 12px;
    padding: 10px 12px;
    border-radius: 8px;
    max-height: 160px;
    overflow-y: auto;
    white-space: pre-wrap;
  }

  .table-radio-grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(220px, 1fr));
    gap: 10px;
    margin-top: 12px;
  }
  .radio-card {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 10px 12px;
    border: 1px solid var(--border);
    border-radius: 8px;
    background: #fff;
    cursor: pointer;
    transition: all 0.12s;
  }
  .radio-card:hover:not(.disabled) {
    border-color: var(--primary);
    background: var(--soft-blue);
  }
  .radio-card.selected {
    border-color: var(--primary);
    background: var(--soft-blue);
    box-shadow: 0 0 0 1px var(--primary);
  }
  .radio-card.disabled {
    opacity: 0.5;
    cursor: not-allowed;
    background: #f8fafc;
  }
  .radio-card input { margin: 0; }
  .radio-title { font-family: var(--mono); font-size: 13px; font-weight: 700; }
  .radio-meta { font-size: 11px; color: var(--muted); }

  .data-table-wrap {
    overflow-x: auto;
    border: 1px solid var(--border);
    border-radius: 8px;
    margin-top: 12px;
    max-height: 520px;
    overflow-y: auto;
    overflow-anchor: none;
  }
  html, body, #tableViewerSection {
    overflow-anchor: none;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
  }
  th, td {
    padding: 8px 11px;
    border-bottom: 1px solid #edf1f7;
    text-align: left;
    white-space: nowrap;
  }
  th {
    background: #f1f5f9;
    font-weight: 700;
    position: sticky;
    top: 0;
    z-index: 1;
  }
  tr:hover td { background: #f8fafc; }

  .sub-tabs {
    display: flex;
    gap: 8px;
    margin-bottom: 16px;
    border-bottom: 2px solid var(--border);
    padding-bottom: 10px;
  }
  .sub-tab {
    padding: 9px 18px;
    border: 1px solid var(--border);
    border-radius: 8px;
    background: #fff;
    color: var(--text);
    font-size: 14px;
    font-weight: 600;
    cursor: pointer;
  }
  .sub-tab.active {
    background: var(--primary);
    color: #fff;
    border-color: var(--primary);
  }
  .badge {
    display: inline-block;
    padding: 3px 9px;
    border-radius: 6px;
    font-size: 12px;
    font-weight: 700;
  }
  .badge-mod { background: #dbeafe; color: #1e40af; }
  .badge-add { background: #d1fae5; color: #065f46; }
  .badge-del { background: #fee2e2; color: #991b1b; }
  .badge-input { background: #e2e8f0; color: #334155; }
  .badge-derived { background: #dbeafe; color: #1e40af; }

  .mode-row {
    display: flex;
    align-items: center;
    gap: 18px;
    flex-wrap: wrap;
    margin: 14px 0;
    padding: 12px 16px;
    background: #f8fafc;
    border: 1px solid var(--border);
    border-radius: 10px;
  }
  .mode-option {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    font-size: 14px;
    font-weight: 600;
    cursor: pointer;
  }
  .mode-option.disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }
  .db-not-created-box {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 6px 12px;
    border-radius: 7px;
    border: 1px solid #f59e0b;
    background: #fffbeb;
    color: #92400e;
    font-size: 13px;
    font-weight: 700;
  }
  .disabled-tip-wrap {
    position: relative;
    display: inline-flex;
    align-items: center;
  }
  .disabled-tip-wrap.is-disabled-tip {
    cursor: not-allowed;
  }
  .disabled-tip-wrap.is-disabled-tip:hover::after,
  .radio-card.disabled:hover::after,
  .mode-option.disabled:hover::after {
    content: attr(data-disabled-tip);
    position: absolute;
    bottom: calc(100% + 7px);
    left: 50%;
    transform: translateX(-50%);
    background: #1e293b;
    color: #fef3c7;
    border: 1px solid #f59e0b;
    padding: 5px 10px;
    border-radius: 6px;
    font-size: 12px;
    font-weight: 600;
    white-space: nowrap;
    z-index: 50;
    pointer-events: none;
    box-shadow: 0 4px 12px rgba(15, 23, 42, 0.25);
  }
  .radio-card.disabled,
  .mode-option.disabled {
    position: relative;
  }

  .diff-table-block {
    margin-top: 16px;
    border: 1px solid var(--border);
    border-radius: 10px;
    overflow: hidden;
  }
  .diff-table-head {
    background: #f1f5f9;
    padding: 10px 14px;
    font-weight: 700;
    font-size: 14px;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  .diff-cell-changed {
    background: #fef9c3 !important;
    font-weight: 600;
  }
  .diff-old { color: #b91c1c; text-decoration: line-through; }
  .diff-arrow { color: #475569; margin: 0 5px; font-weight: 800; }
  .diff-new { color: #047857; font-weight: 700; }
  .row-insert td { background: #ecfdf5; }
  .row-delete td { background: #fef2f2; }
  .flow-strip {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
    margin: 12px 0;
    font-size: 13px;
  }
  .flow-node {
    background: #eff6ff;
    border: 1px solid #bfdbfe;
    color: #1e3a8a;
    padding: 6px 11px;
    border-radius: 8px;
    font-weight: 600;
    font-family: var(--mono);
  }
  .flow-arrow { color: #64748b; font-weight: 800; }
  .code-inline {
    font-family: var(--mono);
    background: #eef2f7;
    padding: 2px 6px;
    border-radius: 4px;
    font-size: 12.5px;
  }
  a.ext-link {
    color: var(--primary);
    text-decoration: underline;
    text-underline-offset: 2px;
  }
  a.ext-link:hover {
    color: var(--primary-dark);
  }
  .lang-switch {
    display: inline-flex;
    background: #1e293b;
    border: 1px solid #334155;
    border-radius: 999px;
    padding: 2px;
    gap: 2px;
  }
  .lang-btn {
    border: none;
    background: transparent;
    color: #94a3b8;
    font-size: 12px;
    font-weight: 700;
    padding: 4px 10px;
    border-radius: 999px;
    cursor: pointer;
    transition: all 0.15s;
  }
  .lang-btn:hover { color: #e2e8f0; }
  .lang-btn.active {
    background: #2563eb;
    color: #ffffff;
  }
</style>
</head>
<body>
<header>
  <div class="header-top">
    <div class="brand">
      <div class="brand-logo">U</div>
      <div>
        <h1 id="brandTitle">Ultraverse: Retail Loyalty Retroactive Operation Demo</h1>
        <p id="brandSubtitle">Retroactive What-if Analysis on dunnhumby The Complete Journey × Japan e-Stat Retail Rice Prices</p>
      </div>
    </div>
    <div class="status-pills">
      <div class="lang-switch" role="group" aria-label="Language">
        <button type="button" class="lang-btn active" data-lang="en" onclick="setLang('en')">EN</button>
        <button type="button" class="lang-btn" data-lang="ja" onclick="setLang('ja')">日本語</button>
      </div>
      <span id="dbStatePill" class="pill warn">DB Not Created</span>
    </div>
  </div>
  <nav class="top-tabs">
    <button class="top-tab active" data-tab="dataset" id="navDataset" onclick="switchTopTab('dataset')">Dataset Description</button>
    <button class="top-tab" data-tab="db" id="navDb" onclick="switchTopTab('db')">DB Creation</button>
    <button class="top-tab" data-tab="whatif" id="navWhatif" onclick="switchTopTab('whatif')">What-if Analysis</button>
  </nav>
</header>

<main>
  <!-- ==================== 1. Dataset Description Tab ==================== -->
  <section id="tab-dataset" class="tab-panel active">
    <div class="card">
      <h2 id="dsOverviewTitle">Dataset Overview (dunnhumby × e-Stat)</h2>
      <p id="dsOverviewIntro"></p>
      <div class="stat-grid" id="datasetStats"></div>

      <h3 id="dsModelHeading">1. Data Integration &amp; Per-Household Rice Consumption Model</h3>
      <ul id="dsBullets"></ul>
      <div class="callout" id="dsAttribution"></div>
    </div>

    <div class="card">
      <h2 id="dsProcTitle">6-Hop Transaction Propagation (7 Stored Procedures)</h2>
      <p class="muted" id="dsProcSubtitle"></p>
      <div class="flow-strip">
        <span class="flow-node">1. load_price</span><span class="flow-arrow">→</span>
        <span class="flow-node">2. checkout</span><span class="flow-arrow">→</span>
        <span class="flow-node">3. redeem_coupon</span><span class="flow-arrow">→</span>
        <span class="flow-node">4. accrue_points</span><span class="flow-arrow">→</span>
        <span class="flow-node">5. evaluate_tier</span><span class="flow-arrow">→</span>
        <span class="flow-node">6. issue_tier_coupon</span><span class="flow-arrow">→</span>
        <span class="flow-node">7. clear_claims</span>
      </div>
      <div class="data-table-wrap" style="max-height:none;">
        <table>
          <thead>
            <tr>
              <th id="thProcName">Transaction (Procedure)</th>
              <th id="thProcWhen">Execution Timing</th>
              <th id="thProcTables">Read / Write Tables</th>
              <th id="thProcDesc">Description</th>
            </tr>
          </thead>
          <tbody id="procTableBody"></tbody>
        </table>
      </div>
    </div>
  </section>

  <!-- ==================== 2. DB Creation Tab ==================== -->
  <section id="tab-db" class="tab-panel">
    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:12px;">
        <div>
          <h2 id="dbCreateTitle" style="margin-bottom:4px;">Database &amp; Ultraverse Pre-Analysis Preparation</h2>
          <p id="dbCreateDesc" class="muted" style="margin:0;"></p>
        </div>
        <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap; margin-left:auto;">
          <button id="btnCreateDb" class="btn btn-primary" onclick="triggerCreateDb()">Create DB</button>
          <button id="btnResumeDb" class="btn btn-success" onclick="triggerResumeDb()" style="display:none;">Resume</button>
        </div>
      </div>

      <div class="progress-wrap" id="dbProgressBox">
        <div class="progress-header">
          <span id="dbStageName">Checking status...</span>
          <span id="dbPercentText">0%</span>
        </div>
        <div class="progress-bar-bg">
          <div class="progress-bar-fill" id="dbProgressBar"></div>
        </div>
        <div class="progress-detail">
          <span id="dbStageDetail">-</span>
          <span id="dbElapsedText">Elapsed: 0.0s</span>
        </div>
        <div class="log-box" id="dbLogBox" style="display:none;"></div>
      </div>
    </div>

    <div class="card">
      <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px;">
        <h2 id="tableExplorerTitle" style="margin:0;">MySQL Table Record Explorer</h2>
        <div id="tableNotCreatedBox" class="db-not-created-box" style="display:none;">DB is not created</div>
      </div>
      <p id="tableExplorerDesc" class="muted" style="margin-top:6px;"></p>
      <div class="table-radio-grid" id="tableRadioGrid"></div>

      <div id="tableViewerSection" style="display:none; margin-top:18px;">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;">
          <h3 id="tableViewerTitle" style="margin:0;"></h3>
          <span id="tableViewerMeta" class="muted" style="font-size:13px;"></span>
        </div>
        <div class="data-table-wrap">
          <table id="tableViewerGrid">
            <thead></thead>
            <tbody></tbody>
          </table>
        </div>
        <div style="margin-top:12px; display:flex; align-items:center; gap:12px;">
          <button id="btnTableMore" class="btn btn-secondary" onclick="loadMoreTableRows()" style="display:none;">More (+50 rows)</button>
          <span id="tableViewerLoading" class="muted" style="font-size:13px;"></span>
        </div>
      </div>
    </div>
  </section>

  <!-- ==================== 3. What-if Analysis Tab ==================== -->
  <section id="tab-whatif" class="tab-panel">
    <div id="whatifDbWarning" class="callout warn" style="display:none;"></div>

    <div class="card">
      <div class="sub-tabs">
        <button class="sub-tab active" data-scen="S1" id="subTabS1" onclick="switchScenarioTab('S1')">Scenario 1</button>
        <button class="sub-tab" data-scen="S2" id="subTabS2" onclick="switchScenarioTab('S2')">Scenario 2</button>
        <button class="sub-tab" data-scen="S3" id="subTabS3" onclick="switchScenarioTab('S3')">Scenario 3</button>
      </div>

      <div id="scenarioHeader"></div>

      <div class="mode-row">
        <span id="modeSelectLabel" style="font-size:13px; color:var(--muted); font-weight:700;">Execution Mode:</span>
        <label class="mode-option" id="modeOptUltraverse">
          <input type="radio" name="replayMode" value="ultraverse" checked onchange="onModeRadioChange(this.value)">
          Ultraverse replay
        </label>
        <label class="mode-option" id="modeOptFull">
          <input type="radio" name="replayMode" value="full-replay" onchange="onModeRadioChange(this.value)">
          full-replay
        </label>
        <div style="margin-left:auto; display:flex; align-items:center; gap:10px; flex-wrap:wrap;">
          <div id="whatifNotCreatedBox" class="db-not-created-box" style="display:none;">DB is not created</div>
          <span class="disabled-tip-wrap" id="btnWhatifTipWrap">
            <button id="btnWhatifAction" class="btn btn-primary" onclick="onWhatifActionClick()">Load Checkpoint</button>
          </span>
        </div>
      </div>

      <div class="progress-wrap" id="whatifProgressBox">
        <div class="progress-header">
          <span id="whatifStage">Idle</span>
          <span id="whatifElapsed">Elapsed: 0.0s</span>
        </div>
        <div class="progress-bar-bg">
          <div class="progress-bar-fill" id="whatifProgressBar"></div>
        </div>
        <div class="progress-detail">
          <span id="whatifMessage">Select a mode and click 'Load Checkpoint' to begin.</span>
          <span id="whatifTxCounter"></span>
        </div>
      </div>
    </div>

    <div id="whatifResultCard" class="card" style="display:none;">
      <h2 id="whatifResultTitle">Replay Results &amp; Changed Records (Before → After)</h2>
      <div class="stat-grid" id="whatifResultStats"></div>
      <div id="whatifDiffContainer"></div>
    </div>
  </section>
</main>

<script>
let currentLang = "en"; // Default language: English ("en" | "ja")

const I18N = {
  en: {
    pageTitle: "Ultraverse: Retail Loyalty Retroactive Operation Demo",
    brandTitle: "Ultraverse: Retail Loyalty Retroactive Operation Demo",
    brandSubtitle: "Retroactive What-if Analysis on dunnhumby The Complete Journey × Japan e-Stat Retail Rice Prices",
    navDataset: "Dataset Description",
    navDb: "DB Creation",
    navWhatif: "What-if Analysis",
    pillDbReady: "DB Ready",
    pillDbCreating: (pct) => `Creating DB (${pct}%)`,
    pillDbError: "DB Error",
    pillDbNotCreated: "DB Not Created",

    dsOverviewTitle: "Dataset Overview (dunnhumby × e-Stat)",
    dsOverviewIntro: `This demo database combines real US retail panel transaction data from <a class="ext-link" href="https://www.dunnhumby.com/source-files/" target="_blank" rel="noopener noreferrer"><strong>dunnhumby <em>The Complete Journey</em></strong></a> (2017 1-year panel of 2,500 households, mapped onto the 12-month calendar <strong>April 2024 – March 2025</strong>) with official monthly 5 kg retail rice prices across <strong>84 Japanese cities</strong> from the Statistics Bureau of Japan's <a class="ext-link" href="https://www.e-stat.go.jp/en/stat-search/files?page=1&toukei=00200573" target="_blank" rel="noopener noreferrer"><strong>e-Stat</strong></a> <strong>"Retail Price Survey (Trend Survey)" (小売物価統計調査[動向編])</strong> for <strong>April 2024 – March 2025</strong>, added as a staple food item.`,
    dsModelHeading: "1. Data Integration & Per-Household Rice Consumption Model",
    dsStats: (info) => {
      const s = info.summary;
      return `
        <div class="stat-box"><div class="stat-label">Active Households</div><div class="stat-val">${s.households.toLocaleString()}</div><div class="stat-sub">dunnhumby retail panel</div></div>
        <div class="stat-box"><div class="stat-label">Stores / Cities</div><div class="stat-val">${s.stores.toLocaleString()} / 84</div><div class="stat-sub">Mapped to 84 e-Stat cities</div></div>
        <div class="stat-box"><div class="stat-label">Total Baskets</div><div class="stat-val">${s.baskets.toLocaleString()}</div><div class="stat-sub">12 months (2024-04 ~ 2025-03)</div></div>
        <div class="stat-box"><div class="stat-label">Non-Rice / 5kg Rice Lines</div><div class="stat-val">${(s.non_rice_lines + s.rice_lines).toLocaleString()}</div><div class="stat-sub">Non-rice ${s.non_rice_lines.toLocaleString()} + Rice ${s.rice_lines.toLocaleString()}</div></div>
        <div class="stat-box"><div class="stat-label">Total Transactions</div><div class="stat-val">${info.total_tx_count.toLocaleString()}</div><div class="stat-sub">Pre ${info.pre_tx_count.toLocaleString()} + Post ${info.post_tx_count.toLocaleString()}</div></div>
      `;
    },
    dsBullets: (info) => {
      const s = info.summary;
      return `
        <li>
          <strong>Source Retail Transactions (dunnhumby, US 2017 real panel → mapped to 2024-04 ~ 2025-03)</strong>:
          Contains <strong>${s.households.toLocaleString()}</strong> active households, <strong>${s.stores.toLocaleString()}</strong> stores,
          <strong>${s.baskets.toLocaleString()}</strong> shopping baskets, <strong>${s.non_rice_lines.toLocaleString()}</strong> non-rice line items,
          <strong>${s.products.toLocaleString()}</strong> products, <strong>${s.coupons.toLocaleString()}</strong> manufacturer coupon definitions, and
          <strong>${s.coupon_presented_rows.toLocaleString()}</strong> coupon presentation events. USD prices are converted to integer JPY at <span class="code-inline">1 USD = 150 JPY</span> (<span class="code-inline">bg_price</span>).
        </li>
        <li>
          <strong>Japan Real Rice Prices &amp; Staple Items (e-Stat 「小売物価統計調査(動向編)」, 2024-04 ~ 2025-03)</strong>:
          Monthly 5 kg retail rice prices across <strong>84 Japanese cities</strong> for two staple varieties —
          <span class="code-inline">9001001</span> (Koshihikari 5 kg, Table 1 Item 1001) and
          <span class="code-inline">9001002</span> (Non-Koshihikari 5 kg, Table 1 Item 1002) — are assigned to all <strong>${s.stores.toLocaleString()}</strong> stores
          (<strong>${s.rice_price_schedule_rows.toLocaleString()}</strong> rows in <span class="code-inline">price</span>) and injected as staple food purchases into <strong>${s.rice_lines.toLocaleString()}</strong> baskets.
        </li>
        <li>
          <strong>Per-Household Rice Consumption Formula</strong>:
          Using Japan's per-capita annual rice consumption benchmark of <strong>50 kg / person / year</strong>, each household's daily consumption is computed as
          <span class="code-inline">household_size × 50 / 365 (kg/day)</span>. Starting with an initial 5.0 kg deficit, whenever accumulated consumption across shopping intervals reaches <strong>5.0 kg</strong>, one 5 kg bag of rice is deterministically added to that basket (Koshihikari vs. Non-Koshihikari assigned by household income/attributes) with Japan's <strong>8%</strong> reduced food tax rate (10% standard tax for non-food items).
        </li>
        <li>
          <strong>Checkpoint &amp; Total Transactions</strong>:
          With <span class="code-inline">2024-10-01</span> as the checkpoint boundary, the workload generates
          <strong>${info.pre_tx_count.toLocaleString()}</strong> pre-checkpoint transactions (<span class="code-inline">2024-04 ~ 2024-09</span>) and
          <strong>${info.post_tx_count.toLocaleString()}</strong> post-checkpoint transactions (<span class="code-inline">2024-10 ~ 2025-03</span>), totaling
          <strong>${info.total_tx_count.toLocaleString()}</strong> stored procedure transactions.
        </li>
      `;
    },
    dsAttribution: `<strong>Source Attribution (e-Stat Terms of Use)</strong>: 「小売物価統計調査(動向編)」(総務省統計局) を加工して作成 (Processed from the Retail Price Survey [Trend Survey], Statistics Bureau of Japan).`,
    dsProcTitle: "6-Hop Transaction Propagation (7 Stored Procedures)",
    dsProcSubtitle: "A retroactive change to price or coupon master data cascades across 6 hops: basket checkout → point accrual → month-end tier evaluation → next-month tier coupon issuance → next-month redemption → manufacturer claim clearing.",
    thProcName: "Transaction (Procedure)",
    thProcWhen: "Execution Timing",
    thProcTables: "Read / Write Tables",
    thProcDesc: "Description",
    procs: [
      {
        name: "load_price",
        when: "1st of each month (and manual fixes)",
        tables: 'W: <span class="code-inline">price</span>',
        desc: "Loads the monthly 5 kg rice unit price and 8% food tax rate per store and rice SKU into the price schedule."
      },
      {
        name: "checkout",
        when: "On each customer basket",
        tables: 'R: <span class="code-inline">basket_input</span>, <span class="code-inline">price</span>, <span class="code-inline">bg_price</span>, <span class="code-inline">products</span><br>W: <span class="code-inline">basket_line</span>, <span class="code-inline">basket_total</span>',
        desc: "Applies effective unit prices and tax rates to basket items and computes per-line amounts, subtotal, tax, and total."
      },
      {
        name: "redeem_coupon",
        when: "After checkout when a coupon is presented",
        tables: 'R: <span class="code-inline">coupons</span>, <span class="code-inline">tier_coupon</span>, <span class="code-inline">basket_line</span><br>W: <span class="code-inline">basket_line</span>, <span class="code-inline">basket_total</span>, <span class="code-inline">tier_coupon</span>',
        desc: "Applies manufacturer coupons or prior-month tier coupons and recalculates line discounts, tax, and final basket total."
      },
      {
        name: "accrue_points",
        when: "Immediately after basket payment",
        tables: 'R: <span class="code-inline">basket_total</span>, <span class="code-inline">member_tier</span><br>W: <span class="code-inline">points_ledger</span>',
        desc: "Awards loyalty points based on basket total and prior-month membership tier (Bronze 1% / Silver 1.5% / Gold 2%)."
      },
      {
        name: "evaluate_tier",
        when: "Month-end per household",
        tables: 'R: <span class="code-inline">basket_total</span><br>W: <span class="code-inline">member_tier</span>',
        desc: "Aggregates monthly household spend to determine next month's loyalty tier (Bronze / Silver ≥ 20,000 JPY / Gold ≥ 50,000 JPY)."
      },
      {
        name: "issue_tier_coupon",
        when: "Month-end right after tier evaluation",
        tables: 'R: <span class="code-inline">member_tier</span><br>W: <span class="code-inline">tier_coupon</span>',
        desc: "Issues next-month rice/food tier coupons to households reaching Silver or Gold tier."
      },
      {
        name: "clear_claims",
        when: "Month-end settlement",
        tables: 'R: <span class="code-inline">basket_line</span>, <span class="code-inline">coupons</span><br>W: <span class="code-inline">manufacturer_claim</span>',
        desc: "Aggregates manufacturer coupon discounts actually applied and generates reimbursement claim records per manufacturer."
      }
    ],

    dbCreateTitle: "Database & Ultraverse Pre-Analysis Preparation",
    dbCreateDesc: `Prepares the combined faulty DB (containing S1/S2/S3 faults), <span class="code-inline">checkpoint.sql</span>, <span class="code-inline">statelogd</span>, <span class="code-inline">make_cluster</span>, and <span class="code-inline">prepare-common</span> in one step. Persisted artifacts are automatically reused across server restarts.`,
    btnCreateDb: "Create DB",
    btnRecreateDb: "Re-create DB",
    btnCreatingDb: "Creating...",
    btnResumeDb: "Resume",
    resumeTip: (lbl) => `Resume from ${lbl}`,
    confirmRecreateDb: "Delete the existing database and all Ultraverse pre-analysis data and rebuild from scratch?",
    dbChecking: "Checking status...",
    elapsed: (sec) => `Elapsed: ${sec.toFixed(1)}s`,
    createdDone: (at, sec) => `Completed: ${at} (elapsed ${sec.toFixed(1)}s)`,
    tableExplorerTitle: "MySQL Table Record Explorer",
    tableExplorerDesc: `Once the database is ready, select any table radio button below to inspect live rows directly from MySQL <span class="code-inline">retail_demo</span>.`,
    badgeInput: "Input",
    badgeDerived: "Derived",
    rowUnit: (n) => `${n.toLocaleString()} rows`,
    tableTitle: (name) => `Table: ${name}`,
    tableLoadingFromDb: "Loading from MySQL...",
    tableLoadingMore: "Loading rows...",
    tableShowingRows: (cur, tot) => `Showing ${cur.toLocaleString()} / ${tot.toLocaleString()} rows`,
    btnTableMore: "More (+50 rows)",
    tableLoadError: (msg) => `Query error: ${msg}`,
    dbNotCreatedBox: "DB is not created",

    whatifDbWarning: `<strong>Database is not created yet.</strong> Please go to the <strong>DB Creation</strong> tab and click <strong>Create DB</strong> first to build the database and Ultraverse pre-analysis artifacts.`,
    subTabS1: "Scenario 1",
    subTabS2: "Scenario 2",
    subTabS3: "Scenario 3",
    modeSelectLabel: "Execution Mode:",
    btnLoadCheckpoint: "Load Checkpoint",
    btnReplay: "Replay",
    btnCancel: "Cancel",
    whatifStageNotCreated: "DB Not Created",
    whatifStageIdle: "Idle",
    whatifMsgNeedDb: "Please create the database first in the DB Creation tab.",
    whatifMsgIdle: "Select a mode and click 'Load Checkpoint' to load the checkpoint.",
    whatifMsgModeChanged: (m) => `Mode switched to '${m}'. Please click 'Load Checkpoint' again.`,
    whatifTxTarget: (n) => `Target: ${n.toLocaleString()} tx`,
    resultTitle: (scenLabel, modeLabel, at) => `${scenLabel} Results (${modeLabel}, completed ${at})`,
    statExecMode: "Execution Mode",
    statReplayTime: "Total Replay Time",
    statWallTime: (sec) => `Wall time ${sec.toFixed(2)}s`,
    statReplayedTx: "Replayed Transactions",
    statReplayedRatio: (tot, ratio) => `${ratio}% of ${tot.toLocaleString()} total`,
    statChangedRows: "Changed Records",
    statChangedRowsVal: (n) => `${n.toLocaleString()} rows`,
    statAffectedTables: (n) => `${n} table(s) affected`,
    noChangedRecords: "No table records were changed.",
    diffTableHead: (tbl, tot, upd, ins, del) => `<span class="code-inline">${tbl}</span> — ${tot.toLocaleString()} changed (Update ${upd}, Insert ${ins}, Delete ${del})`,
    diffShown: (cur, tot) => `Showing ${cur.toLocaleString()} / ${tot.toLocaleString()}`,
    diffColType: "Type",
    diffUpdate: "Update",
    diffInsert: "Insert",
    diffDelete: "Delete",
    btnMoreDiff: "More (+50 rows)",
  },
  ja: {
    pageTitle: "Ultraverse 小売ロイヤリティ遡及演算デモ",
    brandTitle: "Ultraverse 小売ロイヤリティ遡及演算デモ",
    brandSubtitle: "dunnhumby The Complete Journey × 総務省統計局 e-Stat コメ小売価格 結合データセット What-if 分析",
    navDataset: "データセット概要",
    navDb: "DB作成",
    navWhatif: "What-if分析",
    pillDbReady: "DB準備完了",
    pillDbCreating: (pct) => `DB作成中 (${pct}%)`,
    pillDbError: "DBエラー",
    pillDbNotCreated: "DB未作成",

    dsOverviewTitle: "データセット構築概要 (dunnhumby × e-Stat)",
    dsOverviewIntro: `本デモデータベースは、米国小売パネルの実取引データである <a class="ext-link" href="https://www.dunnhumby.com/source-files/" target="_blank" rel="noopener noreferrer"><strong>dunnhumby <em>The Complete Journey</em></strong></a>（2017年1年間・2,500世帯パネルの実取引を <strong>2024年4月〜2025年3月</strong> の12か月暦へマッピング）に、総務省統計局 <a class="ext-link" href="https://www.e-stat.go.jp/stat-search/files?page=1&toukei=00200573" target="_blank" rel="noopener noreferrer"><strong>e-Stat</strong></a><strong>「小売物価統計調査(動向編)」</strong>の <strong>2024年4月〜2025年3月・全国84都市の月別コメ5kg実小売価格</strong> を主食品目として結合し構築した小売ロイヤリティデータベースです。`,
    dsModelHeading: "1. データ結合および1世帯あたりコメ消費量算出モデル",
    dsStats: (info) => {
      const s = info.summary;
      return `
        <div class="stat-box"><div class="stat-label">総世帯数</div><div class="stat-val">${s.households.toLocaleString()}</div><div class="stat-sub">dunnhumby 実取引パネル</div></div>
        <div class="stat-box"><div class="stat-label">店舗数 / 都市数</div><div class="stat-val">${s.stores.toLocaleString()} / 84</div><div class="stat-sub">e-Stat 84都市へ割当</div></div>
        <div class="stat-box"><div class="stat-label">総バスケット数</div><div class="stat-val">${s.baskets.toLocaleString()}</div><div class="stat-sub">12か月 (2024-04〜2025-03)</div></div>
        <div class="stat-box"><div class="stat-label">非コメ / コメ5kg明細</div><div class="stat-val">${(s.non_rice_lines + s.rice_lines).toLocaleString()}</div><div class="stat-sub">非コメ ${s.non_rice_lines.toLocaleString()} + コメ ${s.rice_lines.toLocaleString()}</div></div>
        <div class="stat-box"><div class="stat-label">総トランザクション数</div><div class="stat-val">${info.total_tx_count.toLocaleString()}</div><div class="stat-sub">前 ${info.pre_tx_count.toLocaleString()} + 後 ${info.post_tx_count.toLocaleString()}</div></div>
      `;
    },
    dsBullets: (info) => {
      const s = info.summary;
      return `
        <li>
          <strong>元小売取引データ（dunnhumby、米国2017年実取引 → 2024-04〜2025-03 マッピング）</strong>：
          実取引履歴のある <strong>${s.households.toLocaleString()}</strong> 世帯、<strong>${s.stores.toLocaleString()}</strong> 店舗、
          <strong>${s.baskets.toLocaleString()}</strong> バスケット、<strong>${s.non_rice_lines.toLocaleString()}</strong> 件の非コメ商品明細、
          <strong>${s.products.toLocaleString()}</strong> 商品、<strong>${s.coupons.toLocaleString()}</strong> 件のメーカークーポン定義、および
          <strong>${s.coupon_presented_rows.toLocaleString()}</strong> 件のクーポン提示履歴を含みます。米ドル単価は <span class="code-inline">1 USD = 150 JPY</span> で整数円換算（<span class="code-inline">bg_price</span>）しています。
        </li>
        <li>
          <strong>日本の実コメ価格・品目の結合（e-Stat「小売物価統計調査(動向編)」、2024-04〜2025-03）</strong>：
          日本全国 <strong>84都市</strong> の月別コメ5kg小売価格2品目 —
          <span class="code-inline">9001001</span>（コシヒカリ5kg、表1品目1001）と
          <span class="code-inline">9001002</span>（コシヒカリ以外5kg、表1品目1002） — を全 <strong>${s.stores.toLocaleString()}</strong> 店舗に割り当て（<span class="code-inline">price</span> テーブル <strong>${s.rice_price_schedule_rows.toLocaleString()}</strong> 行）、
          主食品目として <strong>${s.rice_lines.toLocaleString()}</strong> 件のバスケットにコメ5kg明細を追加しました。
        </li>
        <li>
          <strong>1世帯あたりコメ消費量の計算式</strong>：
          日本の1人あたり年間コメ消費量基準である <strong>年間 50 kg / 人</strong> を適用し、
          各世帯の1日あたり消費量を <span class="code-inline">世帯人数 × 50 / 365 (kg/日)</span> として算出します。
          初期累積消費量 5.0 kg から開始し、来店間隔の累積消費量が <strong>5.0 kg</strong> に達するたびに当該バスケットへコメ5kg 1袋の購入を決定論的に追加し（世帯所得・属性に応じてコシヒカリ／コシヒカリ以外を割当）、食品軽減税率 <strong>8%</strong>（非食品は標準税率10%）を適用します。
        </li>
        <li>
          <strong>チェックポイントおよび総トランザクション数</strong>：
          <span class="code-inline">2024-10-01</span> をチェックポイントとし、
          チェックポイント前（<span class="code-inline">2024-04〜2024-09</span>）<strong>${info.pre_tx_count.toLocaleString()}</strong> 件と
          チェックポイント後（<span class="code-inline">2024-10〜2025-03</span>）<strong>${info.post_tx_count.toLocaleString()}</strong> 件の
          合計 <strong>${info.total_tx_count.toLocaleString()}</strong> 個のストアドプロシージャ・トランザクションを生成しました。
        </li>
      `;
    },
    dsAttribution: `<strong>出典表記（e-Stat 利用規約準拠）</strong>：「小売物価統計調査(動向編)」(総務省統計局) を加工して作成`,
    dsProcTitle: "6段階波及トランザクション構造（7つのストアドプロシージャ）",
    dsProcSubtitle: "価格・クーポンマスタの変更が、バスケット決済 → ポイント付与 → 月末会員ランク判定 → 翌月ランククーポン発行 → 翌月利用 → メーカー精算請求まで6段階で連鎖波及します。",
    thProcName: "トランザクション（プロシージャ名）",
    thProcWhen: "実行タイミング",
    thProcTables: "主な読取 / 書込テーブル",
    thProcDesc: "詳細説明",
    procs: [
      {
        name: "load_price",
        when: "毎月1日（および手動修正時）",
        tables: 'W: <span class="code-inline">price</span>',
        desc: "店舗・品目別の月間コメ5kg単価と消費税率（8%）を価格表に登録します。"
      },
      {
        name: "checkout",
        when: "顧客の買物発生時",
        tables: 'R: <span class="code-inline">basket_input</span>, <span class="code-inline">price</span>, <span class="code-inline">bg_price</span>, <span class="code-inline">products</span><br>W: <span class="code-inline">basket_line</span>, <span class="code-inline">basket_total</span>',
        desc: "バスケット品目に当日有効単価と税率を適用し、明細金額および小計・消費税・支払総額を計算します。"
      },
      {
        name: "redeem_coupon",
        when: "決済直後のクーポン提示時",
        tables: 'R: <span class="code-inline">coupons</span>, <span class="code-inline">tier_coupon</span>, <span class="code-inline">basket_line</span><br>W: <span class="code-inline">basket_line</span>, <span class="code-inline">basket_total</span>, <span class="code-inline">tier_coupon</span>',
        desc: "メーカークーポンまたは前月発行ランククーポンを適用し、割引額・消費税・最終支払額を再計算します。"
      },
      {
        name: "accrue_points",
        when: "決済完了直後",
        tables: 'R: <span class="code-inline">basket_total</span>, <span class="code-inline">member_tier</span><br>W: <span class="code-inline">points_ledger</span>',
        desc: "前月の会員ランク（Bronze 1% / Silver 1.5% / Gold 2%）に応じて支払総額基準のポイントを付与します。"
      },
      {
        name: "evaluate_tier",
        when: "毎月末日・世帯別",
        tables: 'R: <span class="code-inline">basket_total</span><br>W: <span class="code-inline">member_tier</span>',
        desc: "当月の世帯別累計支出額を集計し、翌月の会員ランク（Bronze / Silver ≥20,000円 / Gold ≥50,000円）を判定します。"
      },
      {
        name: "issue_tier_coupon",
        when: "毎月末日・ランク判定直後",
        tables: 'R: <span class="code-inline">member_tier</span><br>W: <span class="code-inline">tier_coupon</span>',
        desc: "Silver以上を達成した世帯に対し、翌月利用可能なコメ・食品専用ランククーポンを発行します。"
      },
      {
        name: "clear_claims",
        when: "毎月末日・精算時",
        tables: 'R: <span class="code-inline">basket_line</span>, <span class="code-inline">coupons</span><br>W: <span class="code-inline">manufacturer_claim</span>',
        desc: "メーカークーポンによる実割引額を集計し、メーカー別の精算請求レコードを生成します。"
      }
    ],

    dbCreateTitle: "DB および Ultraverse 事前データの準備",
    dbCreateDesc: `単一障害DB（S1・S2・S3 の障害を含む）、<span class="code-inline">checkpoint.sql</span>、<span class="code-inline">statelogd</span>、<span class="code-inline">make_cluster</span>、<span class="code-inline">prepare-common</span> を一括で準備します。Webサーバ再起動時は既存データをそのまま再利用します。`,
    btnCreateDb: "DB作成",
    btnRecreateDb: "DB再作成",
    btnCreatingDb: "作成中...",
    btnResumeDb: "再開",
    resumeTip: (lbl) => `${lbl} から再開`,
    confirmRecreateDb: "既存の DB および Ultraverse 事前データをすべて削除し、最初から再作成しますか？",
    dbChecking: "状態を確認中...",
    elapsed: (sec) => `経過時間: ${sec.toFixed(1)}秒`,
    createdDone: (at, sec) => `作成完了: ${at}（所要 ${sec.toFixed(1)}秒）`,
    tableExplorerTitle: "MySQL テーブルレコードブラウザ",
    tableExplorerDesc: `DBの準備が完了すると、下のテーブルラジオボタンを選択して MySQL <span class="code-inline">retail_demo</span> の実レコードを閲覧できます。`,
    badgeInput: "入力",
    badgeDerived: "派生",
    rowUnit: (n) => `${n.toLocaleString()} 行`,
    tableTitle: (name) => `テーブル: ${name}`,
    tableLoadingFromDb: "MySQL から読込中...",
    tableLoadingMore: "レコードを取得中...",
    tableShowingRows: (cur, tot) => `${cur.toLocaleString()} / 全 ${tot.toLocaleString()} 行を表示中`,
    btnTableMore: "さらに表示 (+50行)",
    tableLoadError: (msg) => `取得エラー: ${msg}`,
    dbNotCreatedBox: "DBが作成されていません",

    whatifDbWarning: `<strong>データベースはまだ作成されていません。</strong> 先に上部の <strong>DB作成</strong> タブへ移動し、<strong>DB作成</strong> ボタンを押して DB と Ultraverse 事前データを作成してください。`,
    subTabS1: "シナリオ 1",
    subTabS2: "シナリオ 2",
    subTabS3: "シナリオ 3",
    modeSelectLabel: "実行方式:",
    btnLoadCheckpoint: "チェックポイント読込",
    btnReplay: "リプレイ実行",
    btnCancel: "キャンセル",
    whatifStageNotCreated: "DB未作成",
    whatifStageIdle: "待機中",
    whatifMsgNeedDb: "先に DB作成 タブで DB を作成してください。",
    whatifMsgIdle: "モードを選択し、「チェックポイント読込」ボタンを押して開始してください。",
    whatifMsgModeChanged: (m) => `モードが '${m}' に変更されました。もう一度「チェックポイント読込」を押してください。`,
    whatifTxTarget: (n) => `対象: ${n.toLocaleString()} tx`,
    resultTitle: (scenLabel, modeLabel, at) => `${scenLabel} 実行結果（${modeLabel}、完了 ${at}）`,
    statExecMode: "実行モード",
    statReplayTime: "リプレイ所要時間",
    statWallTime: (sec) => `総経過時間 ${sec.toFixed(2)}秒`,
    statReplayedTx: "再実行トランザクション",
    statReplayedRatio: (tot, ratio) => `全 ${tot.toLocaleString()} 件中 ${ratio}%`,
    statChangedRows: "状態変更レコード",
    statChangedRowsVal: (n) => `${n.toLocaleString()} 行`,
    statAffectedTables: (n) => `${n} テーブルに影響`,
    noChangedRecords: "変更されたテーブルレコードはありません。",
    diffTableHead: (tbl, tot, upd, ins, del) => `<span class="code-inline">${tbl}</span> — 計 ${tot.toLocaleString()} 件変更（更新 ${upd}、追加 ${ins}、削除 ${del}）`,
    diffShown: (cur, tot) => `${cur.toLocaleString()} / ${tot.toLocaleString()} 件表示`,
    diffColType: "区分",
    diffUpdate: "更新",
    diffInsert: "追加",
    diffDelete: "削除",
    btnMoreDiff: "さらに表示 (+50件)",
  }
};

const SCENARIO_INFO = {
  S1: {
    badgeClass: "badge-mod",
    en: {
      label: "Scenario 1",
      title: "Price File Error Correction (Oct 2024 Koshihikari Unit Price)",
      actionType: "Modify Specific Transaction",
      detail: (meta) => `At store <b>${meta.target_store ?? 367}</b> (Tokyo), the 2024-10-01 Koshihikari 5 kg price load transaction (<span class="code-inline">GID ${meta.faulty_gid ?? 194}</span>) erroneously kept the September price (<b>${(meta.sep_price_yen ?? 3285).toLocaleString()} JPY</b>) until a manual fix on Oct 15, affecting 18 baskets. Retroactively modifying that transaction to the correct October price (<b>${(meta.oct_price_yen ?? 3787).toLocaleString()} JPY</b>) propagates across 6 hops: baskets, points, member tiers, tier coupons, and subsequent-month transactions.`
    },
    ja: {
      label: "シナリオ 1",
      title: "価格ファイル誤登録の修正（2024年10月 コシヒカリ単価漏れ）",
      actionType: "特定トランザクションの修正",
      detail: (meta) => `店舗 <b>${meta.target_store ?? 367}</b>（東京）の 2024-10-01 コシヒカリ5kg単価登録トランザクション（<span class="code-inline">GID ${meta.faulty_gid ?? 194}</span>）が誤って9月単価（<b>${(meta.sep_price_yen ?? 3285).toLocaleString()}円</b>）のまま登録され、10月15日の手動修正まで18バスケットに誤適用されました。当該トランザクションを正規の10月単価（<b>${(meta.oct_price_yen ?? 3787).toLocaleString()}円</b>）へ遡及修正し、バスケット・ポイント・会員ランク・ランククーポン・翌月取引まで6段階波及を自動再計算します。`
    }
  },
  S2: {
    badgeClass: "badge-add",
    en: {
      label: "Scenario 2",
      title: "Coupon Definition Error Correction (Manufacturer Discount 100 → 50 JPY)",
      actionType: "Add Specific Transaction",
      detail: (meta) => `Manufacturer coupon <span class="code-inline">${meta.coupon_upc ?? 10000089054}</span> was mistakenly registered with a <b>${meta.wrong_disc_yen ?? 100} JPY</b> discount instead of <b>${meta.correct_disc_yen ?? 50} JPY</b>, over-discounting <b>${meta.affected_baskets_direct ?? 33} baskets</b> after the checkpoint. Retroactively adding a corrective transaction <span class="code-inline">UPDATE coupons SET disc_amount = ${meta.correct_disc_yen ?? 50} WHERE coupon_upc = ${meta.coupon_upc ?? 10000089054}</span> right after the checkpoint (before <span class="code-inline">GID 0</span>) repairs downstream ledgers and manufacturer claims.`
    },
    ja: {
      label: "シナリオ 2",
      title: "クーポン定義誤りの修正（メーカークーポン割引額 100円 → 50円）",
      actionType: "特定トランザクションの追加",
      detail: (meta) => `メーカークーポン <span class="code-inline">${meta.coupon_upc ?? 10000089054}</span> の割引額が誤って <b>${meta.wrong_disc_yen ?? 100}円</b> で登録され、チェックポイント後の <b>${meta.affected_baskets_direct ?? 33} バスケット</b> に過大割引が適用されました。チェックポイント直後（<span class="code-inline">GID 0</span> の直前）に <span class="code-inline">UPDATE coupons SET disc_amount = ${meta.correct_disc_yen ?? 50} WHERE coupon_upc = ${meta.coupon_upc ?? 10000089054}</span> の修正トランザクションを遡及追加し、関連台帳およびメーカー精算請求を修復します。`
    }
  },
  S3: {
    badgeClass: "badge-del",
    en: {
      label: "Scenario 3",
      title: "Fraudulent Duplicate Coupon Redemption Removal",
      actionType: "Delete Specific Transaction",
      detail: (meta) => `Household <b>${meta.fraud_household_id ?? 2430}</b> fraudulently presented the same manufacturer coupon (<span class="code-inline">${meta.fraud_coupon_upc ?? 10000085361}</span>) twice on basket <span class="code-inline">${meta.fraud_basket_id ?? 33956762175}</span> (<span class="code-inline">GID ${meta.rollback_gid ?? 891}</span>). Retroactively deleting this fraudulent transaction restores basket totals, monthly spend, loyalty points, and manufacturer settlement claims.`
    },
    ja: {
      label: "シナリオ 3",
      title: "不正な重複クーポン利用の削除",
      actionType: "特定トランザクションの削除",
      detail: (meta) => `世帯 <b>${meta.fraud_household_id ?? 2430}</b> のバスケット <span class="code-inline">${meta.fraud_basket_id ?? 33956762175}</span> において、同一メーカークーポン（<span class="code-inline">${meta.fraud_coupon_upc ?? 10000085361}</span>）が重複提示された不正トランザクション（<span class="code-inline">GID ${meta.rollback_gid ?? 891}</span>）を遡及削除し、バスケット支払額・月末支出・ポイント・メーカー精算請求を正常状態へ復旧します。`
    }
  }
};

function T() { return I18N[currentLang] || I18N.en; }
function L(val) {
  if (val && typeof val === "object" && ("en" in val || "ja" in val)) {
    return val[currentLang] ?? val.en ?? "";
  }
  return val == null ? "" : String(val);
}

let datasetInfo = null;
let dbReady = false;
let lastDbStatus = null;
let currentTopTab = "dataset";
let currentScenario = "S1";
let selectedModeByScenario = { S1: "ultraverse", S2: "ultraverse", S3: "ultraverse" };
let whatifStatusSnapshot = null;

// Table browser state
let selectedTable = null;
let tableRowsLoaded = [];
let tableColumns = [];
let tableTotalCount = 0;
let tableHasMore = false;
let tableLoadSeq = 0;
let pendingTableClickScroll = null;
const knownResultSeqByScenario = { S1: -1, S2: -1, S3: -1 };
const cachedLastResultByScenario = { S1: null, S2: null, S3: null };
let lastServerBootId = null;
let dbPollReqSeq = 0;
let dbPollAppliedSeq = 0;
let whatifPollReqSeq = 0;
let whatifPollAppliedSeq = 0;

// Diff pagination state
let diffVisibleCountByTable = {};

function escapeHtml(s) {
  return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

function setLang(lang) {
  if (lang !== "en" && lang !== "ja") return;
  currentLang = lang;
  document.documentElement.lang = lang;
  document.querySelectorAll(".lang-btn").forEach(b => b.classList.toggle("active", b.dataset.lang === lang));
  applyStaticTranslations();
  renderDatasetTab();
  if (lastDbStatus) renderDbStatus(lastDbStatus, true);
  if (selectedTable) updateTableViewerLabels();
  renderScenarioHeader();
  lastRenderedResultKey = null;
  renderWhatifState();
}

function applyStaticTranslations() {
  const tr = T();
  document.title = tr.pageTitle;
  document.getElementById("brandTitle").textContent = tr.brandTitle;
  document.getElementById("brandSubtitle").textContent = tr.brandSubtitle;
  document.getElementById("navDataset").textContent = tr.navDataset;
  document.getElementById("navDb").textContent = tr.navDb;
  document.getElementById("navWhatif").textContent = tr.navWhatif;

  document.getElementById("dsOverviewTitle").textContent = tr.dsOverviewTitle;
  document.getElementById("dsOverviewIntro").innerHTML = tr.dsOverviewIntro;
  document.getElementById("dsModelHeading").textContent = tr.dsModelHeading;
  document.getElementById("dsAttribution").innerHTML = tr.dsAttribution;
  document.getElementById("dsProcTitle").textContent = tr.dsProcTitle;
  document.getElementById("dsProcSubtitle").textContent = tr.dsProcSubtitle;
  document.getElementById("thProcName").textContent = tr.thProcName;
  document.getElementById("thProcWhen").textContent = tr.thProcWhen;
  document.getElementById("thProcTables").textContent = tr.thProcTables;
  document.getElementById("thProcDesc").textContent = tr.thProcDesc;
  document.getElementById("procTableBody").innerHTML = tr.procs.map(p => `
    <tr>
      <td><span class="code-inline">${p.name}</span></td>
      <td>${p.when}</td>
      <td>${p.tables}</td>
      <td>${p.desc}</td>
    </tr>
  `).join("");

  document.getElementById("dbCreateTitle").textContent = tr.dbCreateTitle;
  document.getElementById("dbCreateDesc").innerHTML = tr.dbCreateDesc;
  document.getElementById("tableExplorerTitle").textContent = tr.tableExplorerTitle;
  document.getElementById("tableExplorerDesc").innerHTML = tr.tableExplorerDesc;
  document.getElementById("tableNotCreatedBox").textContent = tr.dbNotCreatedBox;
  document.getElementById("btnTableMore").textContent = tr.btnTableMore;

  document.getElementById("whatifDbWarning").innerHTML = tr.whatifDbWarning;
  document.getElementById("whatifNotCreatedBox").textContent = tr.dbNotCreatedBox;
  document.getElementById("subTabS1").textContent = tr.subTabS1;
  document.getElementById("subTabS2").textContent = tr.subTabS2;
  document.getElementById("subTabS3").textContent = tr.subTabS3;
  document.getElementById("modeSelectLabel").textContent = tr.modeSelectLabel;
}

function switchTopTab(tab) {
  currentTopTab = tab;
  document.querySelectorAll(".top-tab").forEach(b => b.classList.toggle("active", b.dataset.tab === tab));
  document.querySelectorAll(".tab-panel").forEach(p => p.classList.toggle("active", p.id === "tab-" + tab));
  if (tab === "db") pollDbStatus();
  if (tab === "whatif") { renderScenarioHeader(); pollWhatifStatus(); }
}

function switchScenarioTab(scen) {
  currentScenario = scen;
  document.querySelectorAll(".sub-tab").forEach(b => b.classList.toggle("active", b.dataset.scen === scen));
  const modeVal = selectedModeByScenario[scen] || "ultraverse";
  document.querySelectorAll('input[name="replayMode"]').forEach(r => { r.checked = (r.value === modeVal); });
  renderScenarioHeader();
  renderWhatifState();
}

function onModeRadioChange(val) {
  selectedModeByScenario[currentScenario] = val;
  renderWhatifState();
}

async function fetchJson(url, opts = {}, timeoutMs = 15000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, { ...opts, signal: controller.signal });
    const data = await res.json();
    if (!res.ok) {
      const errMsg = L(data.error || data.message) || `HTTP ${res.status}`;
      throw new Error(errMsg);
    }
    return data;
  } finally {
    clearTimeout(timer);
  }
}

// -------------------- Dataset Description --------------------
function renderDatasetTab() {
  if (!datasetInfo) return;
  const tr = T();
  document.getElementById("datasetStats").innerHTML = tr.dsStats(datasetInfo);
  document.getElementById("dsBullets").innerHTML = tr.dsBullets(datasetInfo);
}

async function loadDatasetInfo() {
  const info = await fetchJson("/api/dataset");
  datasetInfo = info;

  renderDatasetTab();
  renderTableRadios({});
  renderScenarioHeader();
}

// -------------------- DB Creation & Table Browser --------------------
function renderTableRadios(tableCounts) {
  if (!datasetInfo) return;
  const tr = T();
  const notCreatedBox = document.getElementById("tableNotCreatedBox");
  notCreatedBox.textContent = tr.dbNotCreatedBox;
  notCreatedBox.style.display = dbReady ? "none" : "inline-flex";
  const grid = document.getElementById("tableRadioGrid");
  grid.innerHTML = "";
  for (const t of datasetInfo.tables) {
    const cnt = tableCounts[t.name];
    const disabled = !dbReady;
    const isSel = selectedTable === t.name;
    const isInput = t.kind === "input";
    const kindLabel = isInput ? tr.badgeInput : tr.badgeDerived;
    const lbl = document.createElement("label");
    lbl.className = "radio-card" + (disabled ? " disabled" : "") + (isSel ? " selected" : "");
    if (disabled) {
      lbl.setAttribute("data-disabled-tip", tr.dbNotCreatedBox);
      lbl.title = tr.dbNotCreatedBox;
    }
    lbl.innerHTML = `
      <input type="radio" name="dbTableRadio" value="${t.name}" ${disabled ? "disabled" : ""} ${isSel ? "checked" : ""}>
      <div style="min-width:0;">
        <div class="radio-title">${t.name} <span class="badge ${isInput ? 'badge-input' : 'badge-derived'}" style="font-size:10px;padding:1px 5px;">${kindLabel}</span></div>
        <div class="radio-meta">${cnt !== undefined ? tr.rowUnit(cnt) : escapeHtml(L(t.desc))}</div>
      </div>
    `;
    const input = lbl.querySelector("input");
    lbl.addEventListener("pointerdown", () => {
      if (!disabled) {
        pendingTableClickScroll = { x: window.scrollX, y: window.scrollY };
      }
    });
    lbl.addEventListener("click", (e) => {
      if (disabled) return;
      // Prevent browser focus-scrolling when activating the radio button
      const sx = pendingTableClickScroll ? pendingTableClickScroll.x : window.scrollX;
      const sy = pendingTableClickScroll ? pendingTableClickScroll.y : window.scrollY;
      requestAnimationFrame(() => window.scrollTo(sx, sy));
    });
    input.addEventListener("change", () => {
      if (input.checked && dbReady) selectTable(t.name);
    });
    grid.appendChild(lbl);
  }
}

function updateTableViewerLabels() {
  if (!selectedTable) return;
  const tr = T();
  document.getElementById("tableViewerTitle").textContent = tr.tableTitle(selectedTable);
  document.getElementById("tableViewerMeta").textContent = tr.tableShowingRows(tableRowsLoaded.length, tableTotalCount);
  document.getElementById("btnTableMore").textContent = tr.btnTableMore;
}

async function selectTable(name) {
  const tr = T();
  const savedX = pendingTableClickScroll ? pendingTableClickScroll.x : window.scrollX;
  const savedY = pendingTableClickScroll ? pendingTableClickScroll.y : window.scrollY;
  pendingTableClickScroll = null;

  selectedTable = name;
  const mySeq = ++tableLoadSeq;
  document.querySelectorAll(".radio-card").forEach(c => {
    const inp = c.querySelector("input");
    c.classList.toggle("selected", inp && inp.value === name);
  });
  document.getElementById("tableViewerSection").style.display = "block";
  document.getElementById("tableViewerTitle").textContent = tr.tableTitle(name);
  document.getElementById("tableViewerMeta").textContent = tr.tableLoadingFromDb;
  window.scrollTo(savedX, savedY);
  await loadMoreTableRows(true, savedX, savedY, mySeq);
}

async function loadMoreTableRows(resetTable = false, savedX = null, savedY = null, reqSeq = null) {
  if (!selectedTable) return;
  const tr = T();
  const mySeq = reqSeq !== null ? reqSeq : tableLoadSeq;
  const keepX = savedX !== null ? savedX : window.scrollX;
  const keepY = savedY !== null ? savedY : window.scrollY;
  const btn = document.getElementById("btnTableMore");
  const loadingEl = document.getElementById("tableViewerLoading");
  btn.disabled = true;
  loadingEl.textContent = tr.tableLoadingMore;
  try {
    const offset = resetTable ? 0 : tableRowsLoaded.length;
    const targetTable = selectedTable;
    const data = await fetchJson(`/api/db/table?name=${encodeURIComponent(targetTable)}&offset=${offset}&limit=50`);
    if (mySeq !== tableLoadSeq || selectedTable !== targetTable) return;

    tableColumns = data.columns;
    tableTotalCount = data.total_count;
    tableHasMore = data.has_more;

    const thead = document.querySelector("#tableViewerGrid thead");
    const tbody = document.querySelector("#tableViewerGrid tbody");
    const frag = document.createDocumentFragment();
    data.rows.forEach((row, idx) => {
      const trEl = document.createElement("tr");
      trEl.innerHTML = `<td class="muted">${(offset + idx + 1).toLocaleString()}</td>` +
        row.map(v => `<td>${escapeHtml(v)}</td>`).join("");
      frag.appendChild(trEl);
    });

    if (resetTable) {
      thead.innerHTML = "<tr><th>#</th>" + tableColumns.map(c => `<th>${escapeHtml(c)}</th>`).join("") + "</tr>";
      tbody.replaceChildren(frag);
      tableRowsLoaded = data.rows.slice();
      const wrap = document.querySelector("#tableViewerSection .data-table-wrap");
      if (wrap) {
        wrap.scrollTop = 0;
        wrap.scrollLeft = 0;
      }
    } else {
      if (offset === 0) {
        thead.innerHTML = "<tr><th>#</th>" + tableColumns.map(c => `<th>${escapeHtml(c)}</th>`).join("") + "</tr>";
      }
      tbody.appendChild(frag);
      tableRowsLoaded = tableRowsLoaded.concat(data.rows);
    }

    updateTableViewerLabels();
    btn.style.display = tableHasMore ? "inline-flex" : "none";
    btn.disabled = false;
    loadingEl.textContent = "";
    window.scrollTo(keepX, keepY);
    requestAnimationFrame(() => window.scrollTo(keepX, keepY));
  } catch (e) {
    if (mySeq !== tableLoadSeq) return;
    loadingEl.textContent = T().tableLoadError(e.message);
    btn.disabled = false;
  }
}

async function triggerCreateDb() {
  const tr = T();
  const btn = document.getElementById("btnCreateDb");
  const resumeBtn = document.getElementById("btnResumeDb");
  if (dbReady) {
    if (!confirm(tr.confirmRecreateDb)) return;
  }
  btn.disabled = true;
  resumeBtn.disabled = true;
  selectedTable = null;
  document.getElementById("tableViewerSection").style.display = "none";
  try {
    await fetchJson("/api/db/create", { method: "POST" });
    await pollDbStatus();
  } catch (e) {
    alert(e.message);
    btn.disabled = false;
    resumeBtn.disabled = false;
  }
}

async function triggerResumeDb() {
  const btn = document.getElementById("btnCreateDb");
  const resumeBtn = document.getElementById("btnResumeDb");
  btn.disabled = true;
  resumeBtn.disabled = true;
  selectedTable = null;
  document.getElementById("tableViewerSection").style.display = "none";
  try {
    await fetchJson("/api/db/resume", { method: "POST" });
    await pollDbStatus();
  } catch (e) {
    alert(e.message);
    btn.disabled = false;
    resumeBtn.disabled = false;
  }
}

let lastDbReadyForRadios = null;
function renderDbStatus(st, forceRadios = false) {
  const tr = T();
  const wasReady = dbReady;
  dbReady = (st.state === "ready");

  const pill = document.getElementById("dbStatePill");
  if (st.state === "ready") {
    pill.textContent = tr.pillDbReady;
    pill.className = "pill ready";
  } else if (st.state === "creating") {
    pill.textContent = tr.pillDbCreating((st.percent || 0).toFixed(0));
    pill.className = "pill warn";
  } else if (st.state === "error") {
    pill.textContent = tr.pillDbError;
    pill.className = "pill";
  } else {
    pill.textContent = tr.pillDbNotCreated;
    pill.className = "pill warn";
  }

  const btn = document.getElementById("btnCreateDb");
  const resumeBtn = document.getElementById("btnResumeDb");
  if (st.state === "creating") {
    btn.textContent = tr.btnCreatingDb;
    btn.disabled = true;
    resumeBtn.style.display = "none";
  } else if (st.state === "ready") {
    btn.textContent = tr.btnRecreateDb;
    btn.disabled = false;
    resumeBtn.style.display = "none";
  } else {
    btn.textContent = tr.btnCreateDb;
    btn.disabled = false;
    if (st.can_resume) {
      resumeBtn.style.display = "inline-flex";
      resumeBtn.disabled = false;
      resumeBtn.textContent = tr.btnResumeDb;
      resumeBtn.title = st.resume_label ? tr.resumeTip(L(st.resume_label)) : tr.btnResumeDb;
    } else {
      resumeBtn.style.display = "none";
    }
  }

  document.getElementById("dbStageName").textContent = L(st.stage_name) || "-";
  document.getElementById("dbPercentText").textContent = `${(st.percent || 0).toFixed(1)}%`;
  document.getElementById("dbProgressBar").style.width = `${st.percent || 0}%`;
  document.getElementById("dbStageDetail").textContent = L(st.stage_detail) || "-";
  document.getElementById("dbElapsedText").textContent =
    st.state === "ready" && st.created_at
      ? tr.createdDone(st.created_at, st.elapsed_sec || 0)
      : tr.elapsed(st.elapsed_sec || 0);

  const logBox = document.getElementById("dbLogBox");
  if (st.logs && st.logs.length > 0 && (st.state === "creating" || st.state === "error" || st.state === "ready")) {
    logBox.style.display = "block";
    const nextLogText = st.logs.map(L).join("\n");
    if (logBox.textContent !== nextLogText) {
      logBox.textContent = nextLogText;
      if (st.state === "creating") logBox.scrollTop = logBox.scrollHeight;
    }
  } else {
    logBox.style.display = "none";
  }

  if (
    forceRadios ||
    lastDbReadyForRadios !== dbReady ||
    (dbReady && Object.keys(st.table_counts || {}).length > 0 && document.querySelectorAll('#tableRadioGrid input:disabled').length > 0)
  ) {
    lastDbReadyForRadios = dbReady;
    renderTableRadios(st.table_counts || {});
  }
  if (wasReady !== dbReady) {
    renderWhatifState();
  }
}

async function pollDbStatus() {
  const myReq = ++dbPollReqSeq;
  try {
    const st = await fetchJson("/api/db/status", {}, 5000);
    if (myReq < dbPollAppliedSeq) return;
    dbPollAppliedSeq = myReq;
    lastDbStatus = st;
    renderDbStatus(st, false);
  } catch (e) {
    console.error("pollDbStatus error:", e);
  }
}

// -------------------- What-if Analysis --------------------
function renderScenarioHeader() {
  const sc = SCENARIO_INFO[currentScenario];
  const info = sc[currentLang] || sc.en;
  const meta = (datasetInfo && datasetInfo.scenarios && datasetInfo.scenarios[currentScenario]?.metadata) || {};
  document.getElementById("scenarioHeader").innerHTML = `
    <div style="display:flex; align-items:center; gap:10px; flex-wrap:wrap; margin-bottom:8px;">
      <span class="badge ${sc.badgeClass}">${info.actionType}</span>
      <h2 style="margin:0;">${info.label}: ${info.title}</h2>
    </div>
    <p style="margin:0; font-size:14px;">${info.detail(meta)}</p>
  `;
}

async function pollWhatifStatus() {
  const myReq = ++whatifPollReqSeq;
  try {
    // Only send known_seq when our local cache is guaranteed consistent with it
    const seqParam = Object.entries(knownResultSeqByScenario)
      .map(([k, v]) => {
        const usable = (v === 0) || (v > 0 && cachedLastResultByScenario[k] !== null);
        return `${k}:${usable ? v : -1}`;
      })
      .join(",");
    const snap = await fetchJson(`/api/whatif/status?known_seq=${encodeURIComponent(seqParam)}`, {}, 5000);
    // Drop stale out-of-order responses (critical over remote/high-latency links)
    if (myReq < whatifPollAppliedSeq) return;
    whatifPollAppliedSeq = myReq;

    if (snap.server_boot_id && lastServerBootId && snap.server_boot_id !== lastServerBootId) {
      for (const k of Object.keys(knownResultSeqByScenario)) {
        knownResultSeqByScenario[k] = -1;
        cachedLastResultByScenario[k] = null;
      }
      lastRenderedResultKey = null;
    }
    if (snap.server_boot_id) lastServerBootId = snap.server_boot_id;

    if (snap && snap.scenarios) {
      for (const [scName, scSt] of Object.entries(snap.scenarios)) {
        const srvSeq = typeof scSt.result_seq === "number" ? scSt.result_seq : 0;
        if (scSt.last_result_unchanged) {
          if (srvSeq > 0 && cachedLastResultByScenario[scName] === null) {
            // Self-heal: force full result fetch on the next 0.1s poll
            knownResultSeqByScenario[scName] = -1;
          }
          scSt.last_result = cachedLastResultByScenario[scName] ?? null;
        } else {
          cachedLastResultByScenario[scName] = scSt.last_result ?? null;
          knownResultSeqByScenario[scName] = srvSeq;
        }
      }
    }
    whatifStatusSnapshot = snap;
    dbReady = whatifStatusSnapshot.db_ready;
    renderWhatifState();
  } catch (e) {
    console.error("pollWhatifStatus error:", e);
  }
}

function renderWhatifState() {
  const tr = T();
  const warn = document.getElementById("whatifDbWarning");
  warn.style.display = dbReady ? "none" : "block";
  const whatifNotCreatedBox = document.getElementById("whatifNotCreatedBox");
  whatifNotCreatedBox.textContent = tr.dbNotCreatedBox;
  whatifNotCreatedBox.style.display = dbReady ? "none" : "inline-flex";

  const st = whatifStatusSnapshot?.scenarios?.[currentScenario];
  const activeOther = whatifStatusSnapshot?.active_scenario && whatifStatusSnapshot.active_scenario !== currentScenario;
  const btn = document.getElementById("btnWhatifAction");
  const btnTipWrap = document.getElementById("btnWhatifTipWrap");
  const radios = document.querySelectorAll('input[name="replayMode"]');
  const modeOpts = [document.getElementById("modeOptUltraverse"), document.getElementById("modeOptFull")];

  if (!dbReady) {
    btn.textContent = tr.btnLoadCheckpoint;
    btn.className = "btn btn-primary";
    btn.disabled = true;
    btnTipWrap.classList.add("is-disabled-tip");
    btnTipWrap.setAttribute("data-disabled-tip", tr.dbNotCreatedBox);
    btnTipWrap.title = tr.dbNotCreatedBox;
    radios.forEach(r => r.disabled = true);
    modeOpts.forEach(opt => {
      opt.classList.add("disabled");
      opt.setAttribute("data-disabled-tip", tr.dbNotCreatedBox);
      opt.title = tr.dbNotCreatedBox;
    });
    document.getElementById("whatifStage").textContent = tr.whatifStageNotCreated;
    document.getElementById("whatifElapsed").textContent = tr.elapsed(0);
    document.getElementById("whatifProgressBar").style.width = "0%";
    document.getElementById("whatifMessage").textContent = tr.whatifMsgNeedDb;
    document.getElementById("whatifTxCounter").textContent = "";
    document.getElementById("whatifResultCard").style.display = "none";
    return;
  }

  btnTipWrap.classList.remove("is-disabled-tip");
  btnTipWrap.removeAttribute("data-disabled-tip");
  btnTipWrap.removeAttribute("title");
  modeOpts.forEach(opt => {
    opt.classList.remove("disabled");
    opt.removeAttribute("data-disabled-tip");
    opt.removeAttribute("title");
  });

  const status = st ? st.status : "idle";
  const selectedMode = selectedModeByScenario[currentScenario] || "ultraverse";
  const effectiveStatus = (status === "loaded" && st.loaded_mode !== selectedMode) ? "idle" : status;

  if (effectiveStatus === "loading" || effectiveStatus === "replaying") {
    btn.textContent = tr.btnCancel;
    btn.className = "btn btn-danger";
    btn.disabled = false;
    radios.forEach(r => r.disabled = true);
  } else if (effectiveStatus === "loaded") {
    btn.textContent = tr.btnReplay;
    btn.className = "btn btn-success";
    btn.disabled = !!activeOther;
    radios.forEach(r => r.disabled = !!activeOther);
  } else {
    btn.textContent = tr.btnLoadCheckpoint;
    btn.className = "btn btn-primary";
    btn.disabled = !!activeOther;
    radios.forEach(r => r.disabled = !!activeOther);
  }

  if (st) {
    document.getElementById("whatifStage").textContent = L(st.stage) || tr.whatifStageIdle;
    document.getElementById("whatifElapsed").textContent = tr.elapsed(st.elapsed_sec || 0);
    document.getElementById("whatifProgressBar").style.width = `${st.percent || 0}%`;
    document.getElementById("whatifMessage").textContent =
      (status === "loaded" && st.loaded_mode !== selectedMode)
        ? tr.whatifMsgModeChanged(selectedMode)
        : (L(st.message) || tr.whatifMsgIdle);

    if (st.status === "replaying" && st.total_tx > 0) {
      document.getElementById("whatifTxCounter").textContent =
        `${st.current_tx.toLocaleString()} / ${st.total_tx.toLocaleString()} tx (${st.percent.toFixed(1)}%)`;
    } else if (st.status === "loaded" && st.selected_tx > 0) {
      document.getElementById("whatifTxCounter").textContent = tr.whatifTxTarget(st.selected_tx);
    } else {
      document.getElementById("whatifTxCounter").textContent = "";
    }

    renderWhatifResult(st.last_result);
  }
}

let lastRenderedResultKey = null;
function renderWhatifResult(res) {
  const tr = T();
  const card = document.getElementById("whatifResultCard");
  if (!res) {
    card.style.display = "none";
    lastRenderedResultKey = null;
    return;
  }
  const key = `${currentLang}_${res.scenario}_${res.mode}_${res.completed_at}_${res.replay_time_sec}`;
  card.style.display = "block";
  if (lastRenderedResultKey === key) return;
  lastRenderedResultKey = key;
  diffVisibleCountByTable = {};

  const scInfo = SCENARIO_INFO[res.scenario][currentLang] || SCENARIO_INFO[res.scenario].en;
  const modeLabel = res.mode === "ultraverse" ? "Ultraverse replay" : "full-replay";
  document.getElementById("whatifResultTitle").textContent =
    tr.resultTitle(scInfo.label, modeLabel, res.completed_at);

  const ratio = ((res.executed_tx / Math.max(1, res.post_checkpoint_tx)) * 100).toFixed(2);
  document.getElementById("whatifResultStats").innerHTML = `
    <div class="stat-box"><div class="stat-label">${tr.statExecMode}</div><div class="stat-val" style="font-size:18px;">${modeLabel}</div><div class="stat-sub">${scInfo.actionType}</div></div>
    <div class="stat-box"><div class="stat-label">${tr.statReplayTime}</div><div class="stat-val" style="color:var(--primary);">${res.replay_time_sec.toFixed(3)}s</div><div class="stat-sub">${tr.statWallTime(res.wall_time_sec)}</div></div>
    <div class="stat-box"><div class="stat-label">${tr.statReplayedTx}</div><div class="stat-val">${res.executed_tx.toLocaleString()}</div><div class="stat-sub">${tr.statReplayedRatio(res.post_checkpoint_tx, ratio)}</div></div>
    <div class="stat-box"><div class="stat-label">${tr.statChangedRows}</div><div class="stat-val">${tr.statChangedRowsVal(res.total_changed_rows)}</div><div class="stat-sub">${tr.statAffectedTables(res.tables.length)}</div></div>
  `;

  const container = document.getElementById("whatifDiffContainer");
  if (!res.tables || res.tables.length === 0) {
    container.innerHTML = `<div class="callout">${tr.noChangedRecords}</div>`;
    return;
  }

  container.innerHTML = "";
  res.tables.forEach((td, tIdx) => {
    diffVisibleCountByTable[tIdx] = Math.min(30, td.changes.length);
    const block = document.createElement("div");
    block.className = "diff-table-block";
    block.id = `diff-block-${tIdx}`;
    container.appendChild(block);
    renderDiffBlock(tIdx, td);
  });
}

function renderDiffBlock(tIdx, td) {
  const tr = T();
  const block = document.getElementById(`diff-block-${tIdx}`);
  const limit = diffVisibleCountByTable[tIdx] || 30;
  const shown = td.changes.slice(0, limit);
  const head = `
    <div class="diff-table-head">
      <span>${tr.diffTableHead(td.table, td.total_changes, td.updated, td.inserted, td.deleted)}</span>
      <span class="muted" style="font-size:12px;">${tr.diffShown(shown.length, td.total_changes)}</span>
    </div>
  `;
  let rowsHtml = "";
  for (const ch of shown) {
    const changedSet = new Set(ch.changed_cols || []);
    if (ch.kind === "UPDATE") {
      rowsHtml += `<tr><td><span class="badge badge-mod">${tr.diffUpdate}</span></td>`;
      for (let i = 0; i < td.columns.length; i++) {
        if (changedSet.has(i)) {
          rowsHtml += `<td class="diff-cell-changed"><span class="diff-old">${escapeHtml(ch.before[i])}</span><span class="diff-arrow">→</span><span class="diff-new">${escapeHtml(ch.after[i])}</span></td>`;
        } else {
          rowsHtml += `<td>${escapeHtml(ch.after[i])}</td>`;
        }
      }
      rowsHtml += `</tr>`;
    } else if (ch.kind === "INSERT") {
      rowsHtml += `<tr class="row-insert"><td><span class="badge badge-add">${tr.diffInsert}</span></td>`;
      for (let i = 0; i < td.columns.length; i++) {
        rowsHtml += `<td><span class="diff-old">∅</span><span class="diff-arrow">→</span><span class="diff-new">${escapeHtml(ch.after[i])}</span></td>`;
      }
      rowsHtml += `</tr>`;
    } else {
      rowsHtml += `<tr class="row-delete"><td><span class="badge badge-del">${tr.diffDelete}</span></td>`;
      for (let i = 0; i < td.columns.length; i++) {
        rowsHtml += `<td><span class="diff-old">${escapeHtml(ch.before[i])}</span><span class="diff-arrow">→</span><span class="diff-new">∅</span></td>`;
      }
      rowsHtml += `</tr>`;
    }
  }
  const moreBtn = limit < td.changes.length
    ? `<div style="padding:10px 14px; background:#f8fafc; border-top:1px solid var(--border);"><button class="btn btn-secondary" onclick="showMoreDiff(${tIdx})">${tr.btnMoreDiff}</button></div>`
    : "";

  block.innerHTML = head + `
    <div class="data-table-wrap" style="margin-top:0; border:none; border-radius:0; max-height:360px;">
      <table>
        <thead><tr><th>${tr.diffColType}</th>${td.columns.map(c => `<th>${escapeHtml(c)}</th>`).join("")}</tr></thead>
        <tbody>${rowsHtml}</tbody>
      </table>
    </div>
  ` + moreBtn;
}

function showMoreDiff(tIdx) {
  const res = whatifStatusSnapshot?.scenarios?.[currentScenario]?.last_result;
  if (!res || !res.tables[tIdx]) return;
  diffVisibleCountByTable[tIdx] = (diffVisibleCountByTable[tIdx] || 30) + 50;
  renderDiffBlock(tIdx, res.tables[tIdx]);
}

async function onWhatifActionClick() {
  const btn = document.getElementById("btnWhatifAction");
  const st = whatifStatusSnapshot?.scenarios?.[currentScenario];
  const selectedMode = selectedModeByScenario[currentScenario] || "ultraverse";
  const status = st ? st.status : "idle";
  const effectiveStatus = (status === "loaded" && st.loaded_mode !== selectedMode) ? "idle" : status;

  btn.disabled = true;
  try {
    if (effectiveStatus === "loading" || effectiveStatus === "replaying") {
      await fetchJson("/api/whatif/cancel", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario: currentScenario }),
      });
    } else if (effectiveStatus === "loaded") {
      await fetchJson("/api/whatif/replay", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario: currentScenario }),
      });
    } else {
      await fetchJson("/api/whatif/load", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario: currentScenario, mode: selectedMode }),
      });
    }
    await pollWhatifStatus();
  } catch (e) {
    alert(e.message);
    renderWhatifState();
  }
}

// Initial boot & 0.1-second (100ms) non-overlapping periodic polling
(async () => {
  applyStaticTranslations();
  await loadDatasetInfo();
  await Promise.allSettled([pollDbStatus(), pollWhatifStatus()]);
  async function pollTick() {
    try {
      await Promise.allSettled([pollDbStatus(), pollWhatifStatus()]);
    } finally {
      setTimeout(pollTick, 100);
    }
  }
  setTimeout(pollTick, 100);
})();
</script>
</body>
</html>
"""


# ==============================================================================
# HTTP(S) Request Handler
# ==============================================================================

def make_handler(backend: DemoBackend) -> type[BaseHTTPRequestHandler]:
    class DemoHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args: Any) -> None:
            # Keep server stdout concise (suppress noisy 0.1-second polling logs)
            if args and isinstance(args[0], str) and "/status" in args[0]:
                return
            sys.stderr.write(f"[{datetime.now().strftime('%H:%M:%S')}] {self.address_string()} - {fmt % args}\n")

        def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
            body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_html(self, html: str) -> None:
            body = html.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)
            try:
                if path == "/" or path == "/index.html":
                    self._send_html(INDEX_HTML)
                elif path == "/api/dataset":
                    self._send_json(backend.get_dataset_description())
                elif path == "/api/db/status":
                    self._send_json(backend.get_db_status())
                elif path == "/api/db/table":
                    tbl = qs.get("name", [""])[0]
                    offset = int(qs.get("offset", ["0"])[0])
                    limit = int(qs.get("limit", ["50"])[0])
                    self._send_json(backend.query_table_page(tbl, offset=offset, limit=limit))
                elif path == "/api/whatif/status":
                    known_seq: dict[str, int] | None = None
                    raw_seq = qs.get("known_seq", [""])[0]
                    if raw_seq:
                        known_seq = {}
                        for part in raw_seq.split(","):
                            if ":" in part:
                                k, v = part.split(":", 1)
                                try:
                                    known_seq[k.strip()] = int(v.strip())
                                except ValueError:
                                    pass
                    self._send_json(backend.get_whatif_status(known_seq=known_seq))
                else:
                    self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
            except Exception as e:
                self._send_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_json_body()
                if path == "/api/db/create":
                    ok, msg = backend.start_create_db(resume=bool(body.get("resume", False)))
                    self._send_json({"ok": ok, "message": msg, "error": None if ok else msg}, status=HTTPStatus.OK if ok else HTTPStatus.CONFLICT)
                elif path == "/api/db/resume":
                    ok, msg = backend.start_create_db(resume=True)
                    self._send_json({"ok": ok, "message": msg, "error": None if ok else msg}, status=HTTPStatus.OK if ok else HTTPStatus.CONFLICT)
                elif path == "/api/whatif/load":
                    ok, msg = backend.start_load_checkpoint(str(body.get("scenario", "")), str(body.get("mode", "")))
                    self._send_json({"ok": ok, "message": msg, "error": None if ok else msg}, status=HTTPStatus.OK if ok else HTTPStatus.CONFLICT)
                elif path == "/api/whatif/replay":
                    ok, msg = backend.start_replay(str(body.get("scenario", "")))
                    self._send_json({"ok": ok, "message": msg, "error": None if ok else msg}, status=HTTPStatus.OK if ok else HTTPStatus.CONFLICT)
                elif path == "/api/whatif/cancel":
                    ok, msg = backend.cancel_whatif(str(body.get("scenario", "")))
                    self._send_json({"ok": ok, "message": msg, "error": None if ok else msg}, status=HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST)
                else:
                    self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
            except Exception as e:
                self._send_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)

    return DemoHandler


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ultraverse: Retail Loyalty Retroactive Operation Web Demo")
    parser.add_argument("--port", type=int, required=True, help="Port number to listen on (required)")
    parser.add_argument("--ssl-cert", type=Path, default=None, help="SSL certificate PEM file (must be paired with --ssl-priv)")
    parser.add_argument("--ssl-priv", type=Path, default=None, help="SSL private key PEM file (must be paired with --ssl-cert)")
    parser.add_argument("--host", type=str, default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--data-dir", type=Path, default=HERE / "data_full", help="Dataset directory (default: scripts/retail_demo/data_full)")
    parser.add_argument("--state-dir", type=Path, default=HERE / "web_state", help="Persistent Ultraverse state directory")
    parser.add_argument("--mysql-dir", type=Path, default=Path("/tmp/ultraverse_retail_web_mysql"), help="Persistent MySQL datadir/socket directory")
    parser.add_argument("--threads", type=int, default=8, help="Ultraverse replay thread count (default: 8)")

    args = parser.parse_args()
    if bool(args.ssl_cert) != bool(args.ssl_priv):
        parser.error("--ssl-cert and --ssl-priv must be provided together or both omitted.")
    if args.ssl_cert is not None:
        if not args.ssl_cert.is_file():
            parser.error(f"SSL cert file not found: {args.ssl_cert}")
        if not args.ssl_priv.is_file():
            parser.error(f"SSL private key file not found: {args.ssl_priv}")
    return args


def main() -> None:
    args = parse_args()
    use_https = args.ssl_cert is not None and args.ssl_priv is not None

    print(f"[web_demo] Initializing backend (data_dir={args.data_dir}, state_dir={args.state_dir})...", flush=True)
    backend = DemoBackend(
        data_dir=args.data_dir,
        state_dir=args.state_dir,
        mysql_dir=args.mysql_dir,
        threads=args.threads,
    )
    atexit.register(backend.close)

    httpd = ThreadingHTTPServer((args.host, args.port), make_handler(backend))
    httpd.daemon_threads = True

    if use_https:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(certfile=str(args.ssl_cert), keyfile=str(args.ssl_priv))
        httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)

    def handle_sig(signum: int, _frame: Any) -> None:
        print(f"\n[web_demo] Signal {signum} received; shutting down cleanly...", flush=True)
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    scheme = "https" if use_https else "http"
    print(f"[web_demo] Serving Ultraverse Retail Demo on {scheme}://{args.host}:{args.port}/", flush=True)
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
        backend.close()
        print("[web_demo] Shutdown complete.", flush=True)


if __name__ == "__main__":
    main()
