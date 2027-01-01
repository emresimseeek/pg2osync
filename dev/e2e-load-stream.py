#!/usr/bin/env python3
"""One row has one document, whichever path reads it.

A row with a column of every type goes through the initial load, the stream,
the re-read a child change causes, `resnapshot` and `reindex`, and has to come
out the same five times. The role has a zone of its own, and changes how dates, intervals and floats
read before the last two paths. Parents keyed by types whose text a path could write
another way then take a child change: it has to reach their one document.

A stored generated column, which a server older than 18 leaves out of the stream,
is in none of those documents, and a `where` that names it is refused.

Environment: PG2OSYNC_BIN, OS_URL, TARGET_FLAVOR, PG_CONTAINER, PG_PORT,
E2E_LOG, E2E_PORT_BASE, as for e2e-test.sh.
"""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

BIN = os.environ.get("PG2OSYNC_BIN", "./target/release/pg2osync")
OS_URL = os.environ.get("OS_URL", "http://localhost:9200")
PG = os.environ.get("PG_CONTAINER", "dev-postgres-1")
PG_PORT = os.environ.get("PG_PORT", "15432")
LOG = os.environ.get("E2E_LOG", "/tmp/pg2osync-e2e-load-stream.log")
PORT = int(os.environ.get("E2E_PORT_BASE", "9100")) + 16
SLOT = "pg2osync_e2e_ls"
ALIAS = "ls_all_alias"

# column, type, value
COLUMNS = [
    ("c_bool", "bool", "true"),
    ("c_int2", "int2", "-7"),
    ("c_int4", "int4", "7"),
    ("c_int8", "int8", "9000000000000000001"),
    ("c_oid", "oid", "17"),
    ("c_numeric", "numeric(30,10)", "12345678901234.0000000001"),
    ("c_float4", "float4", "0.1"),
    ("c_float8", "float8", "1.0/3"),
    ("c_text", "text", "E' Ab\\tc\\\\d\\nÄ '"),
    ("c_varchar", "varchar(20)", "'v '"),
    ("c_char", "char(8)", "'c'"),
    ("c_name", "name", "'a name'"),
    ("c_byte_char", '"char"', "'x'"),
    ("c_uuid", "uuid", "md5('u')::uuid"),
    ("c_bytea", "bytea", "'\\x00ff10'"),
    ("c_date", "date", "'2026-01-02'"),
    ("c_timestamp", "timestamp", "'2026-01-02 03:04:05.000001'"),
    ("c_timestamptz", "timestamptz", "'2026-01-02 03:04:05+03'"),
    ("c_time", "time", "'03:04:05'"),
    ("c_timetz", "timetz", "'03:04:05+03'"),
    ("c_interval", "interval", "'1 day 02:03:04'"),
    ("c_inet", "inet", "'10.0.0.1'"),
    ("c_cidr", "cidr", "'10.0.0.0/8'"),
    ("c_macaddr", "macaddr", "'08:00:2b:01:02:03'"),
    ("c_enum", "ls_mood", "'m01'"),
    ("c_domain", "ls_posint", "5"),
    ("c_domain_bytea", "ls_hash", "'\\x0102'"),
    ("c_domain_bool", "ls_dflag", "true"),
    ("c_domain_char", "ls_code", "'k'"),
    ("c_money", "money", "'12.34'"),
    ("c_bit", "bit(4)", "B'1010'"),
    ("c_varbit", "varbit", "B'10'"),
    ("c_xml", "xml", "'<a b=\"1\"/>'"),
    ("c_json", "json", "'{\"b\": 1, \"a\": [1.50, null]}'"),
    ("c_jsonb", "jsonb", "'{\"b\": 1, \"a\": [1.50, null]}'"),
    ("c_ints", "int[]", "'{1,NULL,3}'"),
    ("c_texts", "text[]", "ARRAY['a b', 'c,d', NULL]"),
    ("c_bools", "bool[]", "'{t,f}'"),
    ("c_chars", "char(3)[]", "ARRAY['a']"),
    ("c_inets", "inet[]", "ARRAY['10.0.0.1'::inet]"),
    ("c_byteas", "bytea[]", "ARRAY['\\x01'::bytea]"),
    ("c_composite", "ls_pair", "ROW(1, 'x')"),
    ("c_range", "int4range", "'[1,5)'"),
    ("c_point", "point", "'(1,2)'"),
    ("c_null", "text", "NULL"),
    # out of line, so that an update elsewhere leaves them out of the stream
    ("c_long", "text", "(SELECT string_agg(md5(i::text), '') FROM generate_series(1, 300) i)"),
    ("c_long_char", "char(9000)", "(SELECT string_agg(md5(i::text), '') FROM generate_series(1, 200) i)"),
]

# the key of row {g}, by a type that can be written in two ways
KEYS = [
    ("bytea", "bytea", "decode(md5('b' || {g}), 'hex')"),
    ("timestamp", "timestamp", "timestamp '2026-01-01 10:00:00' + {g} * interval '1 day'"),
    ("timestamptz", "timestamptz", "timestamptz '2026-01-01 10:00:00+03' + {g} * interval '1 hour'"),
    ("inet", "inet", "('10.0.0.' || {g})::inet"),
    ("char", "char(8)", "'c' || {g}"),
    ("flag", "ls_dflag", "{g} = 1"),
    ("numeric", "numeric(30,10)", "12345678901234.0000000001 * {g}"),
]

failures = []


def fail(what):
    failures.append(what)
    print(f"  ✗ {what}")


def pg(sql):
    done = subprocess.run(
        ["docker", "exec", "-i", PG, "psql", "-U", "postgres", "-d", "sourcedb",
         "-v", "ON_ERROR_STOP=1", "-qtA"],
        input=sql, capture_output=True, text=True,
    )
    if done.returncode:
        raise SystemExit(f"psql failed: {done.stderr}\n{sql[:400]}")
    return done.stdout.strip()


def http(method, path, body=None):
    request = urllib.request.Request(
        f"{OS_URL}/{path}", method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return json.load(error)
        raise SystemExit(f"{method} {path}: {error.code} {error.read()[:400]}")


def documents(index):
    http("POST", f"{index}/_refresh")
    answer = http("POST", f"{index}/_search", {"size": 100})
    return {h["_id"]: h["_source"] for h in answer.get("hits", {}).get("hits", [])}


def config(path, all_index="ls_all", keyed=True):
    lines = [
        '[source]', 'url_env = "PG2OSYNC_SOURCE_URL"', f'slot_name = "{SLOT}"',
        f'publication = "{SLOT}_pub"', '[target]', f'url = "{OS_URL}"',
        f'flavor = "{os.environ.get("TARGET_FLAVOR", "opensearch")}"',
        '[metrics]', f'bind = "127.0.0.1:{PORT}"',
        '[sync.ls_all]', 'table = "public.ls_all"', f'index = "{all_index}"',
        'mapping_file = "mapping.json"',
        '[[sync.ls_all.children]]', 'table = "public.ls_all_ch"', 'field = "ch"',
        'foreign_key = "parent"',
    ]
    for name, _, _ in KEYS if keyed else []:
        lines += [
            f'[sync.ls_{name}]', f'table = "public.ls_{name}"', f'index = "ls_{name}"',
            'primary_key = "k"',
            f'[[sync.ls_{name}.children]]', f'table = "public.ls_{name}_ch"',
            'field = "ch"', 'foreign_key = "parent"',
            f'[[sync.ls_{name}.aggregates]]', f'table = "public.ls_{name}_ch"',
            'field = "n"', 'foreign_key = "parent"', 'op = "count"',
        ]
    with open(path, "w") as file:
        file.write("\n".join(lines) + "\n")


class Pipeline:
    def __init__(self, path):
        self.log = open(LOG, "a")
        self.process = subprocess.Popen([BIN, "run", "-c", path], stdout=self.log,
                                        stderr=subprocess.STDOUT)

    def stop(self):
        self.process.send_signal(signal.SIGTERM)
        try:
            self.process.wait(30)
        except subprocess.TimeoutExpired:
            self.process.kill()
        self.log.close()

    def wait_for(self, what, done, seconds=300):
        end = time.time() + seconds
        while time.time() < end:
            if self.process.poll() is not None:
                raise SystemExit(f"pg2osync stopped, see {LOG}")
            if done():
                return
            time.sleep(0.5)
        raise SystemExit(f"timed out waiting for {what}, see {LOG}")


def confirmed():
    at = pg("SELECT pg_current_wal_lsn()")
    return lambda: pg(
        f"SELECT confirmed_flush_lsn >= '{at}' FROM pg_replication_slots "
        f"WHERE slot_name = '{SLOT}'") == "t"


def command(*arguments):
    done = subprocess.run([BIN, *arguments], capture_output=True, text=True, timeout=600)
    with open(LOG, "a") as log:
        log.write(done.stdout + done.stderr)
    if done.returncode:
        raise SystemExit(f"{arguments[0]} failed: {(done.stdout + done.stderr)[-600:]}")


def same(what, expected, got):
    """Two documents of one row, without the columns the steps move."""
    drop = ("id", "touched", "ch")
    wrong = [
        f"{k}: {str(expected.get(k))[:60]!r} became {str(got.get(k))[:60]!r}"
        for k in sorted(set(expected) | set(got))
        if k not in drop and expected.get(k, "<absent>") != got.get(k, "<absent>")
    ]
    if wrong:
        fail(f"{what}: " + "; ".join(wrong))


def main():
    os.environ["PG2OSYNC_SOURCE_URL"] = (
        f"postgres://postgres:postgres@localhost:{PG_PORT}/sourcedb")
    open(LOG, "w").close()
    tables = ["ls_all", "ls_all_ch"] + [f"ls_{n}{s}" for n, _, _ in KEYS for s in ("", "_ch")]
    names = ", ".join(c for c, _, _ in COLUMNS)
    values = ", ".join(v for _, _, v in COLUMNS)
    # a zone of the role's own, which every path has to read values in
    pg("ALTER ROLE postgres SET timezone = 'Asia/Kolkata';")
    pg(f"""SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
           WHERE slot_name = '{SLOT}' AND NOT active;
           DROP PUBLICATION IF EXISTS {SLOT}_pub;
           DROP TABLE IF EXISTS {", ".join(tables)};
           DROP TYPE IF EXISTS ls_mood, ls_pair;
           DROP DOMAIN IF EXISTS ls_posint, ls_hash, ls_dflag, ls_code;
           CREATE TYPE ls_mood AS ENUM ('m00', 'm01');
           CREATE TYPE ls_pair AS (a int, b text);
           CREATE DOMAIN ls_posint AS int CHECK (VALUE > 0);
           CREATE DOMAIN ls_hash AS bytea;
           CREATE DOMAIN ls_dflag AS bool;
           CREATE DOMAIN ls_code AS char(4);
           CREATE TABLE ls_all(id int PRIMARY KEY, touched int DEFAULT 0,
                c_generated int GENERATED ALWAYS AS (id * 3) STORED,
                {", ".join(f"{c} {t}" for c, t, _ in COLUMNS)});
           CREATE TABLE ls_all_ch(id serial PRIMARY KEY, parent int NOT NULL, v int);
           ALTER TABLE ls_all_ch REPLICA IDENTITY FULL;
           INSERT INTO ls_all(id, {names}) VALUES (1, {values});""")
    for name, column, key in KEYS:
        rows = ", ".join(f"({key.format(g=g)}, 'row {g}')" for g in (1,))
        pg(f"""CREATE TABLE ls_{name}(k {column} PRIMARY KEY, v text);
               CREATE TABLE ls_{name}_ch(id serial PRIMARY KEY, parent {column} NOT NULL, v int);
               ALTER TABLE ls_{name}_ch REPLICA IDENTITY FULL;
               INSERT INTO ls_{name} VALUES {rows};""")
    pg(f"CREATE PUBLICATION {SLOT}_pub FOR TABLE {', '.join(tables)};")

    http("DELETE", ".pg2osync_meta")
    for index in ["ls_all", "ls_all_rebuilt"] + [f"ls_{n}" for n, _, _ in KEYS]:
        http("DELETE", index)
    workdir = tempfile.mkdtemp(prefix="pg2osync-e2e-ls.")
    # the values are compared as written, so nothing is mapped but the key
    with open(os.path.join(workdir, "mapping.json"), "w") as file:
        json.dump({"mappings": {"dynamic": False, "properties": {"id": {"type": "integer"}}}}, file)
    path = os.path.join(workdir, "ls.toml")
    config(path)

    print("== load, stream, and the re-read a child change causes")
    pipeline = Pipeline(path)
    try:
        pipeline.wait_for("the load", lambda: "1" in documents("ls_all")
                          and all(documents(f"ls_{n}") for n, _, _ in KEYS))
        loaded = documents("ls_all")["1"]
        if "c_generated" in loaded:
            fail("the load holds a column the stream does not carry")
        pg(f"INSERT INTO ls_all(id, {names}) VALUES (2, {values});")
        pg("UPDATE ls_all SET touched = 1 WHERE id = 1;")
        pipeline.wait_for("the changes", confirmed())
        streamed = documents("ls_all")
        same("the stream's insert", loaded, streamed["2"])
        same("the stream's update", loaded, streamed["1"])
        pg("INSERT INTO ls_all_ch(parent, v) VALUES (1, 1);")
        pipeline.wait_for("the child", confirmed())
        reread = documents("ls_all")["1"]
        same("the re-read after a child change", loaded, reread)
        if len(reread.get("ch") or []) != 1:
            fail(f"the child did not arrive: {reread.get('ch')}")

        for name, _, key in KEYS:
            # the second row by the stream, then a child for each
            pg(f"INSERT INTO ls_{name} VALUES ({key.format(g=2) if name != 'flag' else 'false'}, 'row 2');")
        pipeline.wait_for("the rows", confirmed())
        before = {name: documents(f"ls_{name}") for name, _, _ in KEYS}
        for name, _, _ in KEYS:
            pg(f"INSERT INTO ls_{name}_ch(parent, v) SELECT k, 1 FROM ls_{name};")
        pipeline.wait_for("their children", confirmed())
        for name, _, _ in KEYS:
            after = documents(f"ls_{name}")
            if set(after) != set(before[name]) or len(after) != 2:
                fail(f"ls_{name}: a child change moved documents from "
                     f"{sorted(before[name])} to {sorted(after)}")
                continue
            for doc_id, doc in after.items():
                if len(doc.get("ch") or []) != 1 or doc.get("n") != 1:
                    fail(f"ls_{name}/{doc_id}: the child did not reach it: "
                         f"ch {doc.get('ch')}, n {doc.get('n')}")
                if {k: v for k, v in doc.items() if k not in ("ch", "n")} != {
                        k: v for k, v in before[name][doc_id].items() if k not in ("ch", "n")}:
                    fail(f"ls_{name}/{doc_id}: the re-read wrote its columns another way: {doc}")
    finally:
        pipeline.stop()

    refused = os.path.join(workdir, "refused.toml")
    config(refused, keyed=False)
    with open(refused) as file:
        text = file.read()
    with open(refused, "w") as file:
        file.write(text.replace('index = "ls_all"', 'index = "ls_all"\nwhere = "c_generated > 0"'))
    done = subprocess.run([BIN, "validate", "-c", refused], capture_output=True, text=True)
    if done.returncode == 0 or "c_generated" not in done.stdout + done.stderr:
        fail("validate accepted a `where` on a column the stream does not carry")

    print("== resnapshot and reindex")
    # settings changed since the load, which must not reach how a value reads
    pg("""ALTER ROLE postgres SET datestyle = 'German';
          ALTER ROLE postgres SET intervalstyle = 'iso_8601';
          ALTER ROLE postgres SET extra_float_digits = -3;""")
    http("DELETE", "ls_all/_doc/1?refresh=true")
    command("resnapshot", "-c", path, "--table", "public.ls_all")
    same("resnapshot", loaded, documents("ls_all").get("1", {}))
    rebuilt = os.path.join(workdir, "rebuilt.toml")
    config(rebuilt, all_index="ls_all_rebuilt", keyed=False)
    command("reindex", "-c", rebuilt, "--table", "public.ls_all", "--alias", ALIAS)
    same("reindex", loaded, documents(ALIAS).get("1", {}))

    print(f"{len(failures)} failures")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    try:
        main()
    finally:
        pg("""ALTER ROLE postgres RESET timezone; ALTER ROLE postgres RESET datestyle;
              ALTER ROLE postgres RESET intervalstyle;
              ALTER ROLE postgres RESET extra_float_digits;""")
        # a slot nobody reads keeps the server's log for good
        pg(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
           f"WHERE slot_name = '{SLOT}' AND NOT active;")
