# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb==1.4.3", "pymysql[rsa]==1.1.2", "protobuf==6.33.5"]
# ///
"""Run native Ultraverse against an isolated local MySQL and compare every row."""
from __future__ import annotations

import argparse
from collections import Counter
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import socket
import struct
import subprocess
import time

import duckdb
import pymysql

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
TABLES = ["market", "producer_settlement", "consumer_settlement", "revenue", "volume_stats"]
KEYS = ["market.segment_id"]
PASSWORD = "market_demo_local_only"


def dec(value):
    return Decimal(str(value)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)


def json_write(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")


class Demo:
    def __init__(self, args):
        self.args = args
        self.run = args.output.resolve()
        if args.resume:
            for name in ("initial.sql", "latest.sql", "full.json", "input.json", "scenario.sql", "market.ultstatelog"):
                if not (self.run / name).is_file():
                    raise ValueError(f"Cannot resume: missing {name}")
        else:
            self.run.mkdir(parents=True, exist_ok=False)
        self.run.chmod(0o700)
        self.env = dict(os.environ, GOTOOLCHAIN="go1.25.6")
        self.server = None
        self.connection = None
        self.timings = {}
        if args.resume:
            self.timings = json.loads((self.run / "timings.json").read_text())
        self.db = "market_demo"
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.socket_path = str(self.run / "mysql.sock")
        if len(self.socket_path) > 100:
            raise ValueError("Use a shorter output path for the MySQL socket")

    def command(self, name, argv, *, cwd=None, data=None, env=None):
        start = time.monotonic()
        with (self.run / f"{name}.log").open("w") as log:
            result = subprocess.run([str(x) for x in argv], cwd=cwd or self.run,
                                    env=env or self.env, input=data, text=True,
                                    stdout=log, stderr=subprocess.STDOUT)
        self.timings[name] = time.monotonic() - start
        if result.returncode:
            raise RuntimeError(f"{name} failed ({result.returncode}): {self.run / (name + '.log')}")

    def mysql(self, name, sql, db=None, password=True):
        env = dict(self.env)
        if password:
            env["MYSQL_PWD"] = PASSWORD
        self.command(name, ["mysql", "--no-defaults", "-uroot", f"--socket={self.socket_path}"]
                     + ([db] if db else []), data=sql, env=env)

    def query(self, sql, args=None):
        with self.connection.cursor() as c:
            c.execute(sql, args)
            result = c.fetchall()
            while c.nextset():
                pass
            return result

    def start(self):
        datadir = self.run / "mysql-data"
        if not self.args.resume:
            datadir.mkdir()
            self.command("mysql-initialize", ["/usr/sbin/mysqld", "--no-defaults", "--initialize-insecure",
                                              f"--datadir={datadir}"])
        argv = ["/usr/sbin/mysqld", "--no-defaults", f"--datadir={datadir}",
                f"--socket={self.socket_path}", f"--port={self.port}", "--bind-address=127.0.0.1",
                "--mysqlx=OFF", f"--pid-file={self.run / 'mysql.pid'}", "--server-id=9271",
                f"--log-bin={self.run / 'binlog'}", "--binlog-format=ROW",
                "--binlog-row-metadata=FULL", "--binlog-row-image=FULL",
                "--binlog-rows-query-log-events=ON", "--log-bin-trust-function-creators=ON",
                "--innodb-buffer-pool-size=256M", f"--log-error={self.run / 'mysql-error.log'}"]
        self.server_log = (self.run / "mysql-process.log").open("w")
        self.server = subprocess.Popen(argv, stdout=self.server_log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.server.poll() is not None:
                raise RuntimeError(f"MySQL exited; see {self.run / 'mysql-error.log'}")
            try:
                connection = pymysql.connect(unix_socket=self.socket_path, user="root",
                                             password=PASSWORD if self.args.resume else "", autocommit=True)
                connection.close()
                break
            except pymysql.Error:
                time.sleep(.2)
        else:
            raise TimeoutError("MySQL startup")
        if not self.args.resume:
            self.mysql("mysql-account", f"SET sql_log_bin=0; ALTER USER 'root'@'localhost' IDENTIFIED BY '{PASSWORD}';", password=False)
        self.connection = pymysql.connect(host="127.0.0.1", port=self.port, user="root",
                                          password=PASSWORD, autocommit=True)
        self.query("SET sql_log_bin=0")
        engines = {r[0]: r[1] for r in self.query("SHOW ENGINES")}
        if engines.get("BLACKHOLE") not in ("YES", "DEFAULT"):
            self.query("INSTALL PLUGIN blackhole SONAME 'ha_blackhole.so'")
        self.query(f"CREATE DATABASE IF NOT EXISTS {self.db}")
        self.query(f"USE {self.db}")
        # Backup loader currently omits the configured port. This explicit adapter
        # also prevents accidental access to the user's server on port 3306.
        adapter = self.run / "mysql-restore"
        adapter.write_text(f'#!/bin/sh\nexec /usr/bin/mysql --no-defaults --port={self.port} "$@"\n')
        adapter.chmod(0o700)
        self.env["MYSQL_BIN_PATH"] = str(adapter)
        json_write(self.run / "server.json", {"port": self.port, "socket": self.socket_path,
                                                "version": self.query("SELECT VERSION()")[0][0]})

    def load(self):
        print("Loading read-only DuckDB input and SQL procedures", flush=True)
        self.mysql("schema", "SET sql_log_bin=0;\n" + (HERE / "schema.sql").read_text(), self.db)
        patched = self.run / "procedures.patched.sql"
        self.command("procpatcher", ["go", "run", ".", HERE / "procedures.sql", patched], cwd=ROOT / "procpatcher")
        procdefs = self.run / "procdef"
        procdefs.mkdir()
        for name, body in re.findall(r"CREATE PROCEDURE (\w+)(.*?)END\$\$", (HERE / "procedures.sql").read_text(), re.S):
            (procdefs / f"{name}.sql").write_text(f"CREATE PROCEDURE {name}{body}END\n")
        self.mysql("procedures", "SET sql_log_bin=0;\n" + (self.run / "__ultraverse__helper.sql").read_text()
                   + "\n" + patched.read_text(), self.db)
        source = self.args.dataset.resolve()
        before = hashlib.sha256(source.read_bytes()).hexdigest()
        with duckdb.connect(str(source), read_only=True) as c:
            predicate = "" if self.args.steps == 0 else f"WHERE step < {self.args.steps}"
            markets = c.execute(f"SELECT step,market_id,rice_type,price,total_supply,volume_traded FROM market_state {predicate} ORDER BY step,market_id,rice_type").fetchall()
            producers = c.execute(f"SELECT step,market_id,rice_type,producer_id,production FROM producer_state {predicate} ORDER BY step,market_id,rice_type,producer_id").fetchall()
            consumers = c.execute(f"SELECT step,market_id,rice_type,consumer_id,actual_quantity FROM consumer_state {predicate} ORDER BY step,market_id,rice_type,consumer_id").fetchall()
        assert before == hashlib.sha256(source.read_bytes()).hexdigest()
        mapping = {tuple(row[:3]): i for i, row in enumerate(markets, 1)}
        observed = {tuple(row[:3]): row for row in markets}
        if not markets:
            raise ValueError("Dataset selection is empty")
        market_rows = [(i, *r[:3], dec(r[3]), dec(r[5])) for i, r in enumerate(markets, 1)]
        producer_rows = []
        for i, r in enumerate(producers, 1):
            m = observed[tuple(r[:3])]
            quantity = Decimal(str(r[4])) * Decimal(str(m[5])) / Decimal(str(m[4])) if m[4] else Decimal(0)
            producer_rows.append((i, mapping[tuple(r[:3])], r[3], dec(quantity)))
        consumer_rows = [(i, mapping[tuple(r[:3])], r[3], dec(r[4])) for i, r in enumerate(consumers, 1)]
        for table, columns, rows in [
            ("market", "segment_id,step,market_id,rice_type,price,volume", market_rows),
            ("producer_settlement", "trade_id,segment_id,agent_id,quantity", producer_rows),
            ("consumer_settlement", "trade_id,segment_id,agent_id,quantity", consumer_rows),
            ("revenue", "segment_id", [(i,) for i in mapping.values()]),
            ("volume_stats", "segment_id,observed_volume", [(r[0], r[-1]) for r in market_rows]),
        ]:
            with self.connection.cursor() as c:
                c.executemany(f"INSERT INTO {table} ({columns}) VALUES ({','.join(['%s'] * len(rows[0]))})", rows)
        self.target_segment = 1
        self.correct_price = market_rows[0][-2]
        self.calls = [("SetMarketPrice", [1, str(market_rows[0][-2] + Decimal(10))])]
        self.calls += [("SettleProducer", [r[0], r[1]]) for r in producer_rows]
        self.calls += [("SettleConsumer", [r[0], r[1]]) for r in consumer_rows]
        self.calls += [("RefreshRevenue", [i]) for i in mapping.values()]
        self.calls += [("RefreshVolumeStats", [i]) for i in mapping.values()]
        self.calls += [("CopyMarketVolume", [i]) for i in mapping.values()]
        self.target_index = 0
        if self.args.prefix_call:
            # Move rather than duplicate: a no-op UPDATE may produce no XID.
            self.calls.insert(0, self.calls.pop())
            self.target_index = 1
        self.source_info = {"path": str(source), "sha256": before, "steps": self.args.steps,
                            "market_rows": len(markets), "producer_rows": len(producers),
                            "consumer_rows": len(consumers), "call_count": len(self.calls)}
        json_write(self.run / "input.json", self.source_info)
        with (self.run / "scenario.sql").open("w") as f:
            for name, args in self.calls:
                f.write(f"START TRANSACTION; CALL {name}({','.join(map(str,args))}); COMMIT;\n")
        self.dump("initial.sql")

    def dump(self, name):
        env = dict(self.env, MYSQL_PWD=PASSWORD)
        with (self.run / name).open("w") as output:
            subprocess.run(["mysqldump", "--no-defaults", "-uroot", f"--socket={self.socket_path}",
                            "--routines", "--skip-comments", "--set-gtid-purged=OFF",
                            "--no-tablespaces", self.db], env=env, stdout=output, check=True)

    def load_saved_workload(self):
        self.source_info = json.loads((self.run / "input.json").read_text())
        self.calls = []
        for name, args in re.findall(r"CALL (\w+)\(([^)]*)\)", (self.run / "scenario.sql").read_text()):
            values = args.split(",")
            self.calls.append((name, [int(v) if re.fullmatch(r"-?\d+", v) else v for v in values]))
        self.target_index = next(i for i, (proc, _) in enumerate(self.calls) if proc == "SetMarketPrice")
        params = self.calls[self.target_index][1]
        self.target_segment = params[0]
        self.correct_price = Decimal(str(params[1])) - 10
        self.mysql("restore-resume", "SET sql_log_bin=0;\n" + (self.run / "latest.sql").read_text(), self.db)

    def workload(self):
        print(f"Executing {len(self.calls):,} CALL transactions", flush=True)
        self.query("FLUSH BINARY LOGS")
        binlog_file = self.query("SHOW BINARY LOG STATUS")[0][0]
        self.query("SET sql_log_bin=1")
        start = time.monotonic()
        for i, (name, params) in enumerate(self.calls):
            self.query("START TRANSACTION")
            self.query(f"CALL {name}({','.join(['%s'] * len(params))})", params)
            self.query("COMMIT")
            if i and i % 10000 == 0:
                print(f"  {i:,} CALLs committed", flush=True)
        self.timings["workload"] = time.monotonic() - start
        self.query("SET sql_log_bin=0")
        self.query("FLUSH BINARY LOGS")
        (self.run / "workload.index").write_text(binlog_file + "\n")
        self.dump("latest.sql")

    def config(self, row_pruning=True):
        result = {"binlog": {"path": ".", "indexName": "workload.index"},
                  "stateLog": {"path": ".", "name": "market"}, "keyColumns": KEYS,
                  "database": {"host": "127.0.0.1", "port": self.port, "name": self.db,
                               "username": "root", "password": PASSWORD},
                  "statelogd": {"threadCount": 4, "oneshotMode": True},
                  "stateChange": {"threadCount": self.args.threads, "backupFile": str(self.run / "initial.sql"),
                                  "keepIntermediateDatabase": True, "rangeComparisonMethod": "intersect",
                                  "disableRowPruning": not row_pruning}}
        path = self.run / ("config.json" if row_pruning else "column-config.json")
        json_write(path, result)
        return path

    def protobuf(self):
        schema = ROOT / "src/mariadb/state/new/proto"
        self.command("protoc", ["protoc", f"-I{schema}", f"--python_out={self.run}", schema / "ultraverse_state.proto"])
        spec = importlib.util.spec_from_file_location("ultraverse_state_pb2", self.run / "ultraverse_state_pb2.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def analyze(self):
        config = self.config()
        if not self.args.resume:
            self.command("statelogd", [ROOT / "build/src/statelogd", "-v", "-c", config])
        self.pb = self.protobuf()
        self.transactions = []
        header = struct.Struct("<QQiBBQ")
        with (self.run / "market.ultstatelog").open("rb") as f, (self.run / "transactions.jsonl").open("w") as out:
            while data := f.read(header.size):
                _, gid, _, _, _, end = header.unpack(data)
                txn = self.pb.Transaction.FromString(f.read(end - f.tell()))
                calls = [q for q in txn.queries if q.statement.lstrip().upper().startswith("CALL ")]
                if len(calls) != 1:
                    raise AssertionError(f"GID {gid}: expected one CALL, got {[q.statement for q in txn.queries]}")
                q = calls[0]
                # These SELECTs are absent from ROW binlogs. Their reads must
                # come from procedure analysis, not just the row fallback.
                if re.match(r"CALL Settle(?:Producer|Consumer)\(", q.statement):
                    assert "market.price" in q.read_columns, q.statement
                if q.statement.startswith("CALL RefreshRevenue("):
                    assert {"producer_settlement.amount", "consumer_settlement.amount"} <= set(q.read_columns)
                self.transactions.append((gid, q.statement))
                out.write(json.dumps({"gid": gid, "call": q.statement,
                                      "read_columns": list(q.read_columns), "write_columns": list(q.write_columns)}) + "\n")
        assert len(self.transactions) == len(self.calls), (len(self.transactions), len(self.calls))
        for (_, stmt), (name, _) in zip(self.transactions, self.calls):
            assert re.match(rf"CALL\s+`?{name}`?\s*\(", stmt, re.I), stmt
        self.target_gid = self.transactions[self.target_index][0]
        self.change("make-cluster", config, "make_cluster")

    def change(self, name, config, action):
        env = dict(self.env, ULTRAVERSE_REPORT_NAME=str(self.run / f"{name}.json"))
        self.command(name, [ROOT / "build/src/db_state_change", "-v", "--replay-from", "0", config, action], env=env)
        log = (self.run / f"{name}.log").read_text()
        if re.search(r"\[error\]|execution failed|exception occurred", log, re.I):
            raise RuntimeError(f"{name}: Ultraverse reported an execution error; see log")
        return json.loads((self.run / f"{name}.json").read_text())

    def snapshot(self, database):
        return {t: self.query(f"SELECT * FROM `{database}`.`{t}` ORDER BY 1") for t in TABLES}

    def verify_math(self, snapshot):
        prices = {r[0]: r[4] for r in snapshot["market"]}
        sums = {name: Counter() for name in ("producer", "consumer")}
        for name in sums:
            for trade, segment, agent, quantity, amount in snapshot[f"{name}_settlement"]:
                assert amount == dec(quantity * prices[segment]), (name, trade, amount)
                sums[name][segment] += amount
        for segment, producer, consumer in snapshot["revenue"]:
            assert producer == sums["producer"][segment], (segment, producer, sums["producer"][segment])
            assert consumer == sums["consumer"][segment], (segment, consumer, sums["consumer"][segment])
        for row in snapshot["market"]:
            assert row[-1] == row[-2]
        for _, volume, doubled in snapshot["volume_stats"]:
            assert doubled == 2 * volume

    def compare(self, expected, actual, name):
        differences = {}
        for table in TABLES:
            before = {r[0]: r for r in expected[table]}
            after = {r[0]: r for r in actual[table]}
            mismatch = [k for k in before.keys() | after.keys() if before.get(k) != after.get(k)]
            differences[table] = {"rows": len(after), "mismatch_count": len(mismatch),
                                  "examples": [{"pk": k, "expected": before.get(k), "actual": after.get(k)} for k in sorted(mismatch)[:10]]}
        json_write(self.run / f"{name}-diff.json", differences)
        assert not any(x["mismatch_count"] for x in differences.values()), f"{name} DB mismatch: see diff.json"
        self.verify_math(actual)
        return differences

    def replay(self):
        if self.args.resume:
            print("Reusing completed native full replay; rerunning selective replay and all comparisons", flush=True)
            full = json.loads((self.run / "full.json").read_text())
        else:
            print("Running native full replay as the corrected-state oracle", flush=True)
            full = self.change("full", self.config(), f"full-replay:rollback={self.target_gid}")
        oracle = self.snapshot(full["intermediateDBName"])
        assert oracle["market"][0][4] == self.correct_price
        original = self.snapshot(self.db)
        assert original["market"][0][4] == self.correct_price + 10
        assert original["producer_settlement"] != oracle["producer_settlement"]
        effect = {}
        for table in TABLES:
            changes = [(a, b) for a, b in zip(original[table], oracle[table]) if a != b]
            effect[table] = {"changed_rows": len(changes),
                             "examples": [{"before": a, "corrected": b} for a, b in changes[:3]]}
        json_write(self.run / "correction-example.json", effect)
        self.verify_math(oracle)
        assert full["executedGidCount"] == len(self.calls) - 1
        json_write(self.run / "oracle-hashes.json", {t: hashlib.sha256(repr(rows).encode()).hexdigest() for t, rows in oracle.items()})
        results = {"full": full}
        for mode, row in [("column", False), ("combined", True)]:
            print(f"Preparing and executing {mode} replay", flush=True)
            self.mysql(f"restore-{mode}", "SET sql_log_bin=0;\n" + (self.run / "latest.sql").read_text(), self.db)
            config = self.config(row)
            prepare = self.change(f"{mode}-prepare", config, f"rollback={self.target_gid}")
            plan = self.pb.StateChangeReplayPlan.FromString((self.run / "market.ultreplayplan").read_bytes())
            gids = set(plan.gids)
            if row:
                expected = {gid for (gid, _), (proc, params) in zip(self.transactions, self.calls)
                            if proc not in ("SetMarketPrice", "RefreshVolumeStats") and params[-1] == self.target_segment}
                assert gids == expected, {"missing": sorted(expected - gids), "extra": sorted(gids - expected)}
            selected = [{"gid": gid, "call": stmt} for gid, stmt in self.transactions if gid in gids]
            json_write(self.run / f"{mode}-selected.json", selected)
            shutil.copyfile(self.run / "market.ultreplayplan", self.run / f"{mode}.ultreplayplan")
            executed = self.change(f"{mode}-replay", config, "replay")
            assert executed["executedGidCount"] == len(gids)
            assert executed["preReplayGidCount"] == self.target_index
            diff = self.compare(oracle, self.snapshot(self.db), mode)
            results[mode] = {"prepare": prepare, "execute": executed, "tables": diff,
                             "selected_by_procedure": dict(Counter(re.search(r"CALL\s+`?(\w+)", x["call"], re.I)[1] for x in selected))}
        assert results["combined"]["prepare"]["replayGidCount"] < results["column"]["prepare"]["replayGidCount"] < full["executedGidCount"]
        assert results["combined"]["prepare"]["selectionCounts"].get("columnUnrelatedNoKeySkipped", 0) > 0
        json_write(self.run / "results.json", {"input": self.source_info, "target_gid": self.target_gid,
                                               "reused_completed_full_replay": self.args.resume,
                                               "timings_wall_seconds": self.timings, "results": results})
        print(json.dumps({"full": full["executedGidCount"], "column": results["column"]["execute"]["executedGidCount"],
                          "combined": results["combined"]["execute"]["executedGidCount"], "all_tables_equal": True}), flush=True)

    def close(self):
        # Use MySQL's authenticated shutdown (AppArmor may deny process signals).
        if self.server and self.server.poll() is None and self.connection:
            try:
                self.query("SHUTDOWN")
                self.server.wait(timeout=40)
            except (pymysql.Error, subprocess.TimeoutExpired):
                pass
        if self.connection:
            self.connection.close()
        if self.server and self.server.poll() is None:
            self.server.terminate()
            try:
                self.server.wait(timeout=40)
            except subprocess.TimeoutExpired:
                self.server.kill()
                self.server.wait()
        if hasattr(self, "server_log"):
            self.server_log.close()
        json_write(self.run / "timings.json", self.timings)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=ROOT / "marketDataGen/simulation.duckdb")
    parser.add_argument("--steps", type=int, default=2, help="first N steps; 0 = all steps")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--prefix-call", action="store_true", help="exercise pre-replay with one independent prefix CALL")
    parser.add_argument("--resume", action="store_true", help="reuse a stopped run's input/logs and completed full-replay oracle")
    parser.add_argument("--output", type=Path, required=True, help="new directory; existing stopped run only with --resume")
    args = parser.parse_args()
    if args.steps < 0 or args.threads < 1:
        parser.error("steps must be >= 0, threads must be >= 1")
    demo = Demo(args)
    try:
        demo.start()
        if args.resume:
            demo.load_saved_workload()
        else:
            demo.load()
            demo.workload()
        demo.analyze()
        demo.replay()
    finally:
        demo.close()


if __name__ == "__main__":
    main()
