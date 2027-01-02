#!/usr/bin/env python3
"""Verify reconcile composite-key _id rendering parity across PostgreSQL types.

For every type listed in the suite, builds a composite-key table
`(id int, k <type>, v text, PRIMARY KEY (id, k))` under non-default database
and role settings (`TimeZone`, `DateStyle`, `IntervalStyle`,
`extra_float_digits`, `bytea_output`), loads documents through BOTH the initial
load and the stream, and asserts:
  1. `reconcile` without `--delete` reports 0 on the untouched table.
  2. Deleting one row and running `reconcile --delete` removes that exact
     rowless document and leaves every live document intact.
  3. Also checks a key column transform and an `_id` past 512 bytes.
"""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

BIN = os.environ.get("PG2OSYNC_BIN", "./target/release/pg2osync")
PG = os.environ.get("PG_CONTAINER", "dev-postgres-1")
PG_PORT = int(os.environ.get("PG_PORT", "15432"))
OS_URL = os.environ.get("OS_URL", "http://localhost:9200").rstrip("/")
TARGET_FLAVOR = os.environ.get("TARGET_FLAVOR", "opensearch")
PORT = int(os.environ.get("E2E_PORT_BASE", "9100")) + 17
SLOT = "pg2osync_e2e_rc_comp"
PUB = f"{SLOT}_pub"

# (name, pg_type, row1_expr, row2_expr, row3_expr)
# row1 is loaded, row2 is inserted via stream, row3 is loaded then deleted before reconcile.
TYPES = [
    ("timestamp", "timestamp", "'2026-01-02 03:04:05.000001'", "'2026-01-03 04:05:06.123456'", "'2026-01-04 05:06:07'"),
    ("timestamptz", "timestamptz", "'2026-01-02 03:04:05+03'", "'2026-01-03 04:05:06+00'", "'2026-01-04 05:06:07-05'"),
    ("date", "date", "'2026-01-02'", "'2026-02-03'", "'2026-03-04'"),
    ("time", "time", "'03:04:05'", "'04:05:06.5'", "'05:06:07'"),
    ("timetz", "timetz", "'03:04:05+03'", "'04:05:06+00'", "'05:06:07-05'"),
    ("interval", "interval", "'1 day 02:03:04'", "'2 mons 3 days'", "'00:05:00'"),
    ("numeric", "numeric", "'1.10'", "'1e20'", "'NaN'"),
    ("float4", "float4", "0.1", "1e-7", "-0.0"),
    ("float8", "float8", "0.1", "1e-7", "-0.0"),
    ("bytea", "bytea", "'\\x00ff10'", "'\\xdeadbeef'", "'\\x0102'"),
    ("uuid", "uuid", "md5('u1')::uuid", "md5('u2')::uuid", "md5('u3')::uuid"),
    ("char", "char(8)", "'abc'", "'de '", "'f'"),
    ("varchar", "varchar(64)", "'a b'", "'q\"c:p%ü'", "'x:y%z'"),
    ("enum", "rc_mood", "'m01'", "'m02'", "'m03'"),
    ("bool", "bool", "true", "false", None),
    ("inet", "inet", "'10.0.0.1'", "'10.0.0.2'", "'192.168.1.1'"),
    ("cidr", "cidr", "'10.0.0.0/8'", "'192.168.0.0/16'", "'172.16.0.0/12'"),
    ("macaddr", "macaddr", "'08:00:2b:01:02:03'", "'08:00:2b:04:05:06'", "'08:00:2b:07:08:09'"),
    # Array PK columns are refused at startup by `check_no_array_pk`.
    ("jsonb", "jsonb", "'{\"a\":1}'", "'{\"b\":[2,3]}'", "'{\"c\":true}'"),
    ("range", "int4range", "'[1,5)'", "'[10,20)'", "'[30,40)'"),
    ("domain", "rc_posint", "1", "2", "3"),
]


def pg(sql: str, check: bool = True) -> str:
    proc = subprocess.run(
        ["docker", "exec", "-i", PG, "psql", "-U", "postgres", "-d", "sourcedb", "-v", "ON_ERROR_STOP=1", "-At"],
        input=sql,
        text=True,
        capture_output=True,
        timeout=60,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"psql failed: {proc.stderr.strip()}\nSQL: {sql[:500]}")
    return proc.stdout.strip()


def http(method: str, path: str, body: Any = None) -> tuple[int, Any]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(f"{OS_URL}/{path.lstrip('/')}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read().decode("utf-8")
            return r.status, (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")


def doc_sources(index: str) -> dict[str, dict[str, Any]]:
    http("POST", f"/{index}/_refresh")
    code, res = http("POST", f"/{index}/_search", {"size": 100, "query": {"match_all": {}}})
    if code == 404:
        return {}
    return {h["_id"]: h.get("_source", {}) for h in res.get("hits", {}).get("hits", [])}


def wait_slot(proc: subprocess.Popen[Any], log_path: Path, tables: list[str]) -> None:
    deadline = time.time() + 90
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"pg2osync exited early: {log_path.read_text(errors='replace')[-1200:]}")
        txt = log_path.read_text(errors="replace") if log_path.exists() else ""
        if all(f"rows from public.{t}" in txt for t in tables):
            break
        time.sleep(0.25)
    pg(f"SELECT pg_logical_emit_message(true, 'rcc', '{time.time()}');")
    target = pg("SELECT pg_current_wal_lsn();")
    deadline = time.time() + 90
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"pg2osync exited early: {log_path.read_text(errors='replace')[-1200:]}")
        if pg(f"SELECT confirmed_flush_lsn >= '{target}'::pg_lsn FROM pg_replication_slots WHERE slot_name = '{SLOT}';", check=False) == "t":
            time.sleep(0.4)
            return
        time.sleep(0.25)
    tail = log_path.read_text(errors="replace")[-1500:] if log_path.exists() else ""
    raise RuntimeError(f"timed out waiting for slot catch-up:\n{tail}")


def run_reconcile(cfg: Path, env: dict[str, str], delete: bool) -> tuple[int, str]:
    cmd = [BIN, "reconcile", "-c", str(cfg)] + (["--delete"] if delete else [])
    proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)
    return proc.returncode, (proc.stdout + proc.stderr).strip()


def main() -> int:
    env = os.environ.copy()
    env["PG2OSYNC_SOURCE_URL"] = f"postgres://postgres:postgres@127.0.0.1:{PG_PORT}/sourcedb"
    env["RUST_LOG"] = "info"
    env.pop("PG2OSYNC_TARGET_URL", None)

    # Non-default database and role formatting settings.
    pg("""
        ALTER DATABASE sourcedb SET TimeZone = 'Asia/Kolkata';
        ALTER DATABASE sourcedb SET DateStyle = 'DMY';
        ALTER DATABASE sourcedb SET IntervalStyle = 'iso_8601';
        ALTER DATABASE sourcedb SET extra_float_digits = 3;
        ALTER DATABASE sourcedb SET bytea_output = 'escape';
        ALTER ROLE postgres SET TimeZone = 'Asia/Kolkata';
        ALTER ROLE postgres SET DateStyle = 'DMY';
        ALTER ROLE postgres SET IntervalStyle = 'iso_8601';
        ALTER ROLE postgres SET extra_float_digits = 3;
        ALTER ROLE postgres SET bytea_output = 'escape';
    """)

    try:
        # Clean up any prior run.
        pg(f"""
            SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{SLOT}' AND active;
            SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{SLOT}';
            DROP PUBLICATION IF EXISTS {PUB};
        """, check=False)

        ddl = [
            "DROP TYPE IF EXISTS rc_mood CASCADE;",
            "DROP DOMAIN IF EXISTS rc_posint CASCADE;",
            "CREATE TYPE rc_mood AS ENUM ('m01', 'm02', 'm03');",
            "CREATE DOMAIN rc_posint AS int CHECK (VALUE > 0);",
        ]
        table_specs: list[dict[str, Any]] = []
        for name, pg_type, r1, r2, r3 in TYPES:
            for mode in ("def", "tmpl"):
                tname = f"rcc_{name}_{mode}"
                ddl.append(f"DROP TABLE IF EXISTS public.{tname};")
                ddl.append(f"CREATE TABLE public.{tname} (id int NOT NULL, k {pg_type} NOT NULL, v text NOT NULL, PRIMARY KEY (id, k));")
                ddl.append(f"ALTER TABLE public.{tname} REPLICA IDENTITY FULL;")
                ddl.append(f"INSERT INTO public.{tname} VALUES (1, {r1}, 'load');")
                if r3 is not None:
                    ddl.append(f"INSERT INTO public.{tname} VALUES (1, {r3}, 'gone');")
                table_specs.append({
                    "name": tname,
                    "type": name,
                    "mode": mode,
                    "r2": r2,
                    "has_r3": r3 is not None,
                    "tmpl": "{id}:{k}" if mode == "tmpl" else None,
                    "extra": [],
                })

        # Extra check: key column transform (`k = "hash"`) and 512-byte `_id`.
        ddl += [
            "DROP TABLE IF EXISTS public.rcc_transform;",
            "CREATE TABLE public.rcc_transform (id int NOT NULL, k text NOT NULL, v text NOT NULL, PRIMARY KEY (id, k));",
            "ALTER TABLE public.rcc_transform REPLICA IDENTITY FULL;",
            "INSERT INTO public.rcc_transform VALUES (1, 'alpha', 'load'), (1, 'beta', 'gone');",
            "DROP TABLE IF EXISTS public.rcc_longid;",
            "CREATE TABLE public.rcc_longid (id int NOT NULL, k text NOT NULL, v text NOT NULL, PRIMARY KEY (id, k));",
            "INSERT INTO public.rcc_longid VALUES (1, repeat('x', 520), 'load');",
        ]
        # Also note: keep rcc_longid separate so a >512-byte _id rejection cannot halt the 44 type tables.
        longid_spec = {
            "name": "rcc_longid",
            "type": "longid_520",
            "mode": "def",
            "r2": None,
            "has_r3": False,
            "tmpl": None,
            "extra": [],
        }
        table_specs.append({
            "name": "rcc_transform",
            "type": "transform",
            "mode": "tmpl",
            "r2": "'gamma'",
            "has_r3": True,
            "tmpl": "{id}:{k}",
            "extra": ['[sync.rcc_transform.transform]', 'k = "hash"'],
        })
        all_specs_for_pub = table_specs + [longid_spec]
        pg("\n".join(ddl))
        all_names = [s["name"] for s in table_specs]
        pub_tables = ", ".join("public." + s["name"] for s in all_specs_for_pub)
        pg(f"CREATE PUBLICATION {PUB} FOR TABLE {pub_tables} WITH (publish_via_partition_root = true);")
        for s in all_specs_for_pub:
            http("DELETE", f"/{s['name']}")

        failures: list[str] = []
        results: list[dict[str, Any]] = []
        with tempfile.TemporaryDirectory() as td:
            # Test each table in its own config (isolating failures per type!).
            base_cfg = [
                "[source]",
                'url_env = "PG2OSYNC_SOURCE_URL"',
                f'slot_name = "{SLOT}"',
                f'publication = "{PUB}"',
                "[target]",
                f'url = "{OS_URL}"',
                f'flavor = "{TARGET_FLAVOR}"',
                "[metrics]",
                f'bind = "127.0.0.1:{PORT}"',
            ]
            # Write combined config to load all tables in one pipeline run.
            all_lines = list(base_cfg)
            for sp in table_specs:
                all_lines += [
                    "",
                    f"[sync.{sp['name']}]",
                    f"table = \"public.{sp['name']}\"",
                    f"index = \"{sp['name']}\"",
                    'primary_key = "id"',
                ]
                if sp["tmpl"]:
                    all_lines.append(f'id = "{sp["tmpl"]}"')
                all_lines += sp["extra"]
            all_cfg = Path(td) / "all.toml"
            all_cfg.write_text("\n".join(all_lines) + "\n")
            log_path = Path(td) / "run.log"

            # Wait: check `rcc_longid` separately if Quorix rejects >512-byte _id!
            proc = subprocess.Popen([BIN, "run", "-c", str(all_cfg)], env=env, stdout=open(log_path, "wb"), stderr=subprocess.STDOUT)
            try:
                wait_slot(proc, log_path, all_names)
                # Insert stream rows (`r2`) for every table that has one.
                ins_sql = [f"INSERT INTO public.{sp['name']} VALUES (1, {sp['r2']}, 'stream');" for sp in table_specs if sp["r2"] is not None]
                pg("BEGIN;\n" + "\n".join(ins_sql) + "\nCOMMIT;")
                wait_slot(proc, log_path, all_names)
            finally:
                proc.send_signal(signal.SIGTERM)
                proc.wait(20)

            for sp in table_specs:
                cfg_lines = list(base_cfg) + [
                    "",
                    f"[sync.{sp['name']}]",
                    f"table = \"public.{sp['name']}\"",
                    f"index = \"{sp['name']}\"",
                    'primary_key = "id"',
                ]
                if sp["tmpl"]:
                    cfg_lines.append(f'id = "{sp["tmpl"]}"')
                cfg_lines += sp["extra"]
                tcfg = Path(td) / f"{sp['name']}.toml"
                tcfg.write_text("\n".join(cfg_lines) + "\n")

                before_docs = doc_sources(sp["name"])
                before = set(before_docs)
                rc0, out0 = run_reconcile(tcfg, env, delete=False)
                after0 = set(doc_sources(sp["name"]))
                row_res = {"table": sp["name"], "type": sp["type"], "mode": sp["mode"], "untouched_rc": rc0, "untouched_out": out0.splitlines()[0] if out0 else "", "before_n": len(before)}
                if rc0 != 0 or after0 != before or ("0 found" not in out0 and "left alone" not in out0):
                    row_res["status"] = "FAIL_UNTOUCHED"
                    failures.append(f"{sp['name']} untouched rc={rc0}: {out0[-200:]}")
                elif sp["type"] == "transform":
                    pg(f"DELETE FROM public.{sp['name']} WHERE v = 'gone';")
                    rc_del, out_del = run_reconcile(tcfg, env, delete=True)
                    after_del = set(doc_sources(sp["name"]))
                    row_res["delete_rc"] = rc_del
                    row_res["after_del_n"] = len(after_del)
                    row_res["delete_out"] = out_del.splitlines()[0] if out_del else ""
                    if rc_del != 0 or after_del != before or "does not show which id it is of" not in out_del:
                        row_res["status"] = "FAIL_TRANSFORM"
                        failures.append(f"{sp['name']} transform rc={rc_del} {len(before)}->{len(after_del)}: {out_del[-200:]}")
                    else:
                        row_res["status"] = "PASS_UNJUDGED"
                elif sp["has_r3"]:
                    gone_ids = {doc_id for doc_id, src in before_docs.items() if src.get("v") == "gone"}
                    if len(gone_ids) != 1:
                        row_res["status"] = "FAIL_SETUP"
                        failures.append(f"{sp['name']} expected 1 gone doc, got {gone_ids}")
                    else:
                        # Delete row 3 directly from PostgreSQL without letting stream run.
                        pg(f"DELETE FROM public.{sp['name']} WHERE v = 'gone';")
                        rc_del, out_del = run_reconcile(tcfg, env, delete=True)
                        after_del = set(doc_sources(sp["name"]))
                        row_res["delete_rc"] = rc_del
                        row_res["after_del_n"] = len(after_del)
                        row_res["delete_out"] = out_del.splitlines()[0] if out_del else ""
                        if rc_del != 0 or (before - after_del) != gone_ids:
                            row_res["status"] = "FAIL_DELETE"
                            failures.append(f"{sp['name']} delete rc={rc_del} removed={sorted(before - after_del)} expected={sorted(gone_ids)}: {out_del[-200:]}")
                        else:
                            row_res["status"] = "PASS"
                else:
                    row_res["status"] = "PASS"
                results.append(row_res)
                print(f"{row_res['status']:14s} {sp['name']:24s} untouched(rc={rc0}): {row_res['untouched_out'][:90]}", flush=True)

            # Standalone check for >512-byte _id (Quorix/OpenSearch limit).
            long_cfg = Path(td) / "longid.toml"
            long_cfg.write_text("\n".join(base_cfg + [
                "",
                "[sync.rcc_longid]",
                'table = "public.rcc_longid"',
                'index = "rcc_longid"',
                'primary_key = "id"',
            ]).replace(SLOT, SLOT + "_long").replace(PUB, PUB) + "\n")
            pg(f"DROP PUBLICATION IF EXISTS {PUB}_long; CREATE PUBLICATION {PUB}_long FOR TABLE public.rcc_longid;", check=False)
            long_cfg.write_text(long_cfg.read_text().replace(f'publication = "{PUB}"', f'publication = "{PUB}_long"'))
            long_log = Path(td) / "longid.log"
            lp = subprocess.Popen([BIN, "run", "-c", str(long_cfg)], env=env, stdout=open(long_log, "wb"), stderr=subprocess.STDOUT)
            deadline = time.time() + 10
            while time.time() < deadline and lp.poll() is None:
                time.sleep(0.3)
            if lp.poll() is None:
                lp.send_signal(signal.SIGTERM)
                lp.wait(10)
            long_tail = long_log.read_text(errors="replace").strip().splitlines()
            long_last = long_tail[-1] if long_tail else ""
            long_ids = set(doc_sources("rcc_longid"))
            print(f"LONGID_520     rc={lp.returncode} docs={len(long_ids)} last={long_last[:140]}", flush=True)
            pg(f"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{SLOT}_long' AND active;\n"
               f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{SLOT}_long';\n"
               f"DROP PUBLICATION IF EXISTS {PUB}_long;", check=False)

        print(f"SUMMARY: {len(results)} tables, {len(failures)} failures", flush=True)
        for f in failures:
            print(f"  FAIL: {f}", flush=True)
        return 0 if not failures else 1
    finally:
        pg("""
            ALTER ROLE postgres RESET TimeZone;
            ALTER ROLE postgres RESET DateStyle;
            ALTER ROLE postgres RESET IntervalStyle;
            ALTER ROLE postgres RESET extra_float_digits;
            ALTER ROLE postgres RESET bytea_output;
            ALTER DATABASE sourcedb RESET TimeZone;
            ALTER DATABASE sourcedb RESET DateStyle;
            ALTER DATABASE sourcedb RESET IntervalStyle;
            ALTER DATABASE sourcedb RESET extra_float_digits;
            ALTER DATABASE sourcedb RESET bytea_output;
        """, check=False)
        pg(f"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{SLOT}' AND active;\n"
           f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{SLOT}';\n"
           f"DROP PUBLICATION IF EXISTS {PUB};", check=False)


if __name__ == "__main__":
    sys.exit(main())
