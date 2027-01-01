#!/usr/bin/env python3
"""`reconcile` against every kind of primary key, under every kind of mapping.

What it deletes rests on a lookup of the row by a key read out of the index,
which only a real database and a real index can show to work.

One table per key type and mapping. While index and tables agree, neither the
report nor `--delete` may name or change a document. Then each table loses a
row: that document is named and removed, or counted as one that cannot be
told, and no other moves. Where the key field cannot be sorted the command
refuses, and changes nothing. Quarantined documents are replayed last: of
a `bytea` key, of a key the document does not hold as the table does, and of a
key with a backslash. Each replay deletes the document when it finds no row.

Environment: PG2OSYNC_BIN, OS_URL, TARGET_FLAVOR, PG_CONTAINER, PG_PORT,
E2E_LOG, E2E_PORT_BASE, as for e2e-test.sh.
"""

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

BIN = os.environ.get("PG2OSYNC_BIN", "./target/release/pg2osync")
OS_URL = os.environ.get("OS_URL", "http://localhost:9200")
PG = os.environ.get("PG_CONTAINER", "dev-postgres-1")
PG_PORT = os.environ.get("PG_PORT", "15432")
LOG = os.environ.get("E2E_LOG", "/tmp/pg2osync-e2e-reconcile-keys.log")
PORT = int(os.environ.get("E2E_PORT_BASE", "9100")) + 15
SLOT = "pg2osync_e2e_rk"
ROWS = 4

# name, column type, the key of row {g}, whether its text is a number
TYPES = [
    ("int2", "int2", "({g})::int2", True),
    ("int4", "int4", "{g}", True),
    ("int8", "int8", "9000000000000000000 + {g}", True),
    ("numeric", "numeric(30,10)", "12345678901234.0000000001 * {g}", True),
    ("float4", "float4", "({g})::float4", True),
    ("float8", "float8", "{g} / 3.0::float8", True),
    ("text", "text", "(ARRAY['Ab C','ab c ','ÄÖÜ é','İstanbul','x''y\\z',' lead'])[1 + {g} % 6] || {g}", False),
    ("textci", "text COLLATE ci", "'MiXed-' || {g}", False),
    ("varchar", "varchar(40)", "'V ' || {g}", False),
    ("char", "char(8)", "'c' || {g}", False),
    ("uuid", "uuid", "md5('u' || {g})::uuid", False),
    ("bytea", "bytea", "decode(md5('b' || {g}), 'hex')", False),
    ("date", "date", "date '2026-01-01' + {g}", False),
    ("timestamp", "timestamp", "timestamp '2026-01-01 10:00:00.000001' + {g} * interval '1 day'", False),
    ("timestamptz", "timestamptz", "timestamptz '2026-01-01 10:00:00+03' + {g} * interval '1 hour'", False),
    ("inet", "inet", "('10.0.0.' || {g})::inet", False),
    ("enum", "mood", "(enum_range(NULL::mood))[1 + {g} % 100]", False),
    ("domain", "posint", "{g}", True),
    ("bytea_domain", "hash", "decode(md5('h' || {g}), 'hex')", False),
    ("bool", "bool", "{g} = 1", False),
]
MAPPINGS = ["dynamic", "keyword", "lower", "short", "text", "float"]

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


class Table:
    def __init__(self, name, column, key, mapping, extra=()):
        self.name, self.column, self.key, self.mapping = name, column, key, mapping
        self.extra = list(extra)
        self.rows = [1, 2] if column == "bool" else list(range(1, ROWS + 1))


def tables():
    for name, column, key, numeric in TYPES:
        for mapping in MAPPINGS:
            if mapping == "float" and not numeric:
                continue
            yield Table(f"rk_{name}_{mapping}", column, key, mapping)
    # the key is one part of what the ids are made of
    yield Table("rk_composite_keyword", None, None, "keyword", ['primary_key = "k"'])
    for name, column, key, _ in TYPES:
        if name in ("int4", "text", "bytea"):
            yield Table(f"rk_{name}_templated", column, key, "keyword",
                        ['primary_key = "k"', 'id = "row-{k}"'])


def index_body(mapping):
    field = {
        "keyword": {"type": "keyword"},
        "lower": {"type": "keyword", "normalizer": "lower"},
        "short": {"type": "keyword", "ignore_above": 3},
        "text": {"type": "text"},
        "float": {"type": "float"},
    }.get(mapping)
    body = {"settings": {"number_of_replicas": 0}}
    if mapping == "lower":
        body["settings"]["analysis"] = {
            "normalizer": {"lower": {"type": "custom", "filter": ["lowercase"]}}}
    if field:
        body["mappings"] = {"properties": {"k": field}}
    return body


def config(path, chosen, engine=()):
    lines = [
        '[source]', 'url_env = "PG2OSYNC_SOURCE_URL"', f'slot_name = "{SLOT}"',
        f'publication = "{SLOT}_pub"', '[target]', f'url = "{OS_URL}"',
        f'flavor = "{os.environ.get("TARGET_FLAVOR", "opensearch")}"',
        '[metrics]', f'bind = "127.0.0.1:{PORT}"', *engine,
    ]
    for table in chosen:
        lines += [f'[sync.{table.name}]', f'table = "public.{table.name}"',
                  f'index = "{table.name}"']
        if table.column is not None and not table.name.endswith("_templated"):
            lines.append('primary_key = "k"')
        # last, as it may open a table of its own under the section
        lines += table.extra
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

    def wait_for(self, what, done, seconds=600):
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


def documents(name):
    http("POST", f"{name}/_refresh")
    answer = http("POST", f"{name}/_search",
                  {"size": 100, "version": True, "seq_no_primary_term": True})
    return {
        hit["_id"]: (hit["_version"], hit["_seq_no"], hit["_source"])
        for hit in answer["hits"]["hits"]
    }


def reconcile(path, delete):
    """The exit status, the documents named and those left alone."""
    command = [BIN, "reconcile", "-c", path] + (["--delete"] if delete else [])
    done = subprocess.run(command, capture_output=True, text=True, timeout=300)
    with open(LOG, "a") as log:
        log.write(done.stdout + done.stderr)
    named = sum(int(n) for n in re.findall(r"(\d+) (?:found|removed) with no row", done.stdout))
    left = sum(int(n) for n in re.findall(r"(\d+) left alone", done.stdout))
    return done.returncode, named, left, done.stdout + done.stderr


def replay(workdir, table, create, expected):
    """One row whose change the target refuses; a replay must keep its
    document, whether it writes the row again or says it cannot."""
    pg(f"""DROP TABLE IF EXISTS {table.name};
           {create}
           SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
             WHERE slot_name = '{SLOT}' AND NOT active;
           DROP PUBLICATION {SLOT}_pub;
           CREATE PUBLICATION {SLOT}_pub FOR TABLE {table.name};""")
    # a target that has never seen another generation, so that the version of
    # a delete the replay makes is not below the document's
    http("DELETE", ".pg2osync_meta")
    http("DELETE", ".pg2osync_rejects")
    http("DELETE", table.name)
    http("PUT", table.name, {"mappings": {"properties": {"v": {"type": "integer"}}}})
    path = os.path.join(workdir, f"{table.name}.toml")
    config(path, [table], ['[engine]', 'on_permanent_rejection = "quarantine"'])
    pipeline = Pipeline(path)
    try:
        pipeline.wait_for("the row", lambda: len(documents(table.name)) == 1)
        pg(f"UPDATE {table.name} SET v = 'not a number';")
        pipeline.wait_for("the refusal", confirmed())
    finally:
        pipeline.stop()
    before = documents(table.name)
    done = subprocess.run([BIN, "rejects", "-c", path, "--replay"],
                          capture_output=True, text=True, timeout=300)
    if documents(table.name) != before:
        fail(f"{table.name}: replay removed the document of a row that is there: "
             f"{done.stdout[-300:]}")
    if expected not in done.stdout + done.stderr:
        fail(f"{table.name}: replay did not say {expected!r}: "
             f"{(done.stdout + done.stderr)[-300:]}")


def replays(workdir):
    replay(workdir, Table("rk_rejected", "bytea", None, "keyword"),
           "CREATE TABLE rk_rejected(k bytea PRIMARY KEY, v text);"
           "INSERT INTO rk_rejected VALUES ('\\x0102', '1');",
           "still refused 1")
    # the id is made of another column, and the key is rewritten on its way
    replay(workdir,
           Table("rk_rejected_id", "text", None, "keyword",
                 ['id = "{sku}"', "[sync.rk_rejected_id.transform]", 'k = "hash"']),
           "CREATE TABLE rk_rejected_id(k text PRIMARY KEY, sku text, v text);"
           "ALTER TABLE rk_rejected_id REPLICA IDENTITY FULL;"
           "INSERT INTO rk_rejected_id VALUES ('Abc', 'sku-1', '1');",
           "cannot replay")
    # a backslash is an escape in a literal on such a server
    pg("ALTER ROLE postgres SET standard_conforming_strings = off;")
    try:
        replay(workdir, Table("rk_rejected_slash", "text", None, "keyword"),
               "CREATE TABLE rk_rejected_slash(k text PRIMARY KEY, v text);"
               "INSERT INTO rk_rejected_slash VALUES (E'a\\\\b', '1');",
               "still refused 1")
    finally:
        pg("ALTER ROLE postgres RESET standard_conforming_strings;")


def main():
    os.environ["PG2OSYNC_SOURCE_URL"] = (
        f"postgres://postgres:postgres@localhost:{PG_PORT}/sourcedb")
    open(LOG, "w").close()
    chosen = list(tables())
    names = [t.name for t in chosen]

    pg(f"""SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
           WHERE slot_name = '{SLOT}' AND NOT active;
           DROP PUBLICATION IF EXISTS {SLOT}_pub;
           {"".join(f"DROP TABLE IF EXISTS {n};" for n in names + ["rk_rejected", "rk_rejected_id", "rk_rejected_slash"])}
           DROP TYPE IF EXISTS mood; DROP DOMAIN IF EXISTS posint; DROP DOMAIN IF EXISTS hash;
           DROP COLLATION IF EXISTS ci;
           CREATE TYPE mood AS ENUM ({", ".join(f"'m{i:02d}'" for i in range(100))});
           CREATE DOMAIN posint AS int CHECK (VALUE > 0);
           CREATE DOMAIN hash AS bytea;
           CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);""")
    for table in chosen:
        if table.column is None:
            pg(f"""CREATE TABLE {table.name}(k int, b text, v text, PRIMARY KEY (k, b));
                   INSERT INTO {table.name} SELECT g, 'B ' || g, 'v' || g
                     FROM generate_series(1, {ROWS}) g;""")
            continue
        values = ", ".join(f"({table.key.format(g=g)}, 'v{g}')" for g in table.rows)
        pg(f"""CREATE TABLE {table.name}(k {table.column} PRIMARY KEY, v text);
               INSERT INTO {table.name} VALUES {values};""")
    pg(f"CREATE PUBLICATION {SLOT}_pub FOR TABLE {', '.join(names)};")

    http("DELETE", ".pg2osync_meta")
    for table in chosen:
        http("DELETE", table.name)
        http("PUT", table.name, index_body(table.mapping))

    workdir = tempfile.mkdtemp(prefix="pg2osync-e2e-rk.")
    path = os.path.join(workdir, "all.toml")
    config(path, chosen)
    pipeline = Pipeline(path)
    try:
        pipeline.wait_for("the load", lambda: all(
            len(documents(t.name)) >= len(t.rows) for t in chosen))
        # ids the stream made as well as ids the load made
        for table in chosen:
            pg(f"UPDATE {table.name} SET v = v || '+' WHERE v IN ('v1', 'v3');")
        pipeline.wait_for("the changes", confirmed())
    finally:
        pipeline.stop()

    paths = {}
    for table in chosen:
        paths[table.name] = os.path.join(workdir, f"{table.name}.toml")
        config(paths[table.name], [table])

    print("== an index that equals its table")
    before = {name: documents(name) for name in names}
    refused, left_alone = set(), {}
    for name in names:
        for delete in (False, True):
            status, named, left, out = reconcile(paths[name], delete)
            if status != 0:
                if "cannot page index" not in out:
                    fail(f"{name}: reconcile failed: {out[-300:]}")
                refused.add(name)
            elif named:
                fail(f"{name}: {named} document(s) of rows that are there "
                     + ("removed" if delete else "named"))
            left_alone[name] = left
            if documents(name) != before[name]:
                fail(f"{name}: reconcile changed an index that equals its table")
                before[name] = documents(name)

    print("== one row of every table gone")
    for name in names:
        pg(f"DELETE FROM {name} WHERE v LIKE 'v2%';")
    removed = 0
    for name in names:
        status, named, left, out = reconcile(paths[name], False)
        if documents(name) != before[name]:
            fail(f"{name}: a report changed the index")
        deleted_status, _, _, out = reconcile(paths[name], True)
        after = documents(name)
        gone = set(before[name]) - set(after)
        if name in refused:
            if gone:
                fail(f"{name}: refused to page and removed {gone}")
            continue
        if status or deleted_status:
            fail(f"{name}: reconcile failed: {out[-300:]}")
        elif named == 1 and len(gone) == 1:
            removed += 1
            if before[name][next(iter(gone))][2]["v"].rstrip("+") != "v2":
                fail(f"{name}: removed the document of another row")
        elif not (named == 0 and not gone and left > left_alone[name]):
            fail(f"{name}: named {named}, removed {len(gone)}, left alone {left}: {out[-300:]}")
        if any(after[i] != before[name][i] for i in after):
            fail(f"{name}: a document that stays was written")

    print("== a quarantined document replayed")
    replays(workdir)

    for name in sorted(refused):
        print(f"  {name}: cannot be paged")
    for name, left in sorted(left_alone.items()):
        if left:
            print(f"  {name}: {left} left alone")
    print(f"{len(names)} tables, {removed} with their rowless document removed, "
          f"{len(failures)} failures")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    try:
        main()
    finally:
        # a slot nobody reads keeps the server's log for good
        pg(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
           f"WHERE slot_name = '{SLOT}' AND NOT active;")
