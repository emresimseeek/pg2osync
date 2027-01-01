#!/usr/bin/env python3
"""`[verify]` against every kind of primary key, under every kind of mapping.

The simulators replace the two lookups a delete rests on, the row by its key
and the document by the index's sort, so only real servers can say whether
they find what they look for.

One table per key type and mapping. With the index equal to the tables, two
passes must not write or delete anything. Then each index loses a document,
has one changed and gets one without a row: the first two have to come back as
they were, the third has to be removed or left alone as one that cannot be
judged. Nothing else may move.

Environment: PG2OSYNC_BIN, OS_URL, PG_CONTAINER, PG_PORT, E2E_LOG,
E2E_PORT_BASE, as for e2e-verify.sh.
"""

import json
import os
import urllib.parse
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
LOG = os.environ.get("E2E_LOG", "/tmp/pg2osync-e2e-verify-keys.log")
PORT = int(os.environ.get("E2E_PORT_BASE", "9100")) + 14
SLOT = "pg2osync_e2e_keys"
ROWS = 6
# the row whose document is kept and put back once the row is gone
GHOST = 99

# name, column type, the key of row {g}, whether its text is a number
TYPES = [
    ("int2", "int2", "({g})::int2", True),
    ("int4", "int4", "{g}", True),
    ("int8", "int8", "9000000000000000000 + {g}", True),
    ("numeric", "numeric(30,10)", "12345678901234.0000000001 * {g}", True),
    ("float4", "float4", "({g} * 0.1)::float4", True),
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
    # the load and the stream once wrote these two ways
    ("booldomain", "flag", "{g} = 1", False),
    ("inet_domain", "addr", "('10.0.1.' || {g})::inet", False),
    ("char_domain", "code", "'d' || {g}", False),
]
# two rows are all a boolean key has
BOOLS = ("bool", "flag")
# name, column type, the key of row {g}, and the id the load once gave it
OLD_FORMS = [
    ("vk_oldform_inet", "inet", "('10.0.2.' || {g})::inet", "10.0.2.{g}/32"),
    ("vk_oldform_char", "char(8)", "'o' || {g}", "o{g}"),
]
MAPPINGS = ["dynamic", "keyword", "lower", "short", "text", "float", "nokey"]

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


def http(method, path, body=None, ok=(200, 201)):
    request = urllib.request.Request(
        f"{OS_URL}/{path}", method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"content-type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        if error.code in ok or error.code == 404:
            return json.load(error)
        raise SystemExit(f"{method} {path}: {error.code} {error.read()[:400]}")


def tables():
    for name, column, key, numeric in TYPES:
        for mapping in MAPPINGS:
            if mapping == "float" and not numeric:
                continue
            yield f"vk_{name}_{mapping}", column, key, mapping
    yield "vk_composite_dynamic", None, None, "dynamic"


def index_body(mapping):
    field = {
        "keyword": {"type": "keyword"},
        "lower": {"type": "keyword", "normalizer": "lower"},
        "short": {"type": "keyword", "ignore_above": 3},
        "text": {"type": "text"},
        "float": {"type": "float"},
    }.get(mapping)
    body = {"settings": {"number_of_replicas": 0, "index.gc_deletes": "2500ms"}}
    if mapping == "lower":
        body["settings"]["analysis"] = {
            "normalizer": {"lower": {"type": "custom", "filter": ["lowercase"]}}}
    if field:
        body["mappings"] = {"properties": {"k": field}}
    return body


def config(path, names, verify):
    lines = [
        '[source]', 'url_env = "PG2OSYNC_SOURCE_URL"', f'slot_name = "{SLOT}"',
        f'publication = "{SLOT}_pub"', '[target]', f'url = "{OS_URL}"',
        f'flavor = "{os.environ.get("TARGET_FLAVOR", "opensearch")}"',
        '[metrics]', f'bind = "127.0.0.1:{PORT}"',
    ]
    for name in names:
        lines += [f'[sync.{name}]', f'table = "public.{name}"', f'index = "{name}"']
        if name.endswith("_nokey"):
            lines.append('exclude_columns = ["k"]')
    if verify:
        lines += ['[verify]', 'enabled = true', 'rows_per_sec = 1000000',
                  'pass_interval = "1h"']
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

    def alive(self):
        if self.process.poll() is not None:
            raise SystemExit(f"pg2osync stopped, see {LOG}")


def status():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/status", timeout=5) as response:
            (source,) = json.load(response)["sources"].values()
            return source
    except (OSError, ValueError):
        return {}


def wait_for(what, done, pipeline, seconds=300):
    end = time.time() + seconds
    while time.time() < end:
        pipeline.alive()
        if done():
            return
        time.sleep(0.5)
    raise SystemExit(f"timed out waiting for {what}, see {LOG}")


def confirmed():
    at = pg("SELECT pg_current_wal_lsn()")
    return lambda: pg(
        f"SELECT confirmed_flush_lsn >= '{at}' FROM pg_replication_slots "
        f"WHERE slot_name = '{SLOT}'") == "t"


def documents(names):
    """Every document of every index, with the version a write would move."""
    http("POST", "_refresh")
    found = {}
    for name in names:
        answer = http("POST", f"{name}/_search",
                      {"size": 100, "version": True, "seq_no_primary_term": True})
        found[name] = {
            hit["_id"]: (hit["_version"], hit["_seq_no"], json.dumps(hit["_source"], sort_keys=True))
            for hit in answer["hits"]["hits"]
        }
    return found


def one_pass(path, names):
    """Run the pipeline until one pass has completed, and return its status."""
    for hit in http("GET", ".pg2osync_meta/_search?size=1000")["hits"]["hits"]:
        if hit["_id"].startswith("verify-"):
            http("DELETE", f".pg2osync_meta/_doc/{hit['_id']}?refresh=true")
    config(path, names, verify=True)
    pipeline = Pipeline(path)
    try:
        wait_for("a complete pass",
                 lambda: (status().get("verify") or {}).get("last_completed"), pipeline, 900)
        return status()["verify"]
    finally:
        pipeline.stop()


def main():
    os.environ["PG2OSYNC_SOURCE_URL"] = (
        f"postgres://postgres:postgres@localhost:{PG_PORT}/sourcedb")
    open(LOG, "w").close()
    all_tables = list(tables())
    names = [name for name, *_ in all_tables] + [name for name, *_ in OLD_FORMS]

    pg(f"""SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
           WHERE slot_name = '{SLOT}' AND NOT active;
           DROP PUBLICATION IF EXISTS {SLOT}_pub;
           {"".join(f"DROP TABLE IF EXISTS {n};" for n in names)}
           DROP TYPE IF EXISTS mood; DROP DOMAIN IF EXISTS posint, hash, flag, addr, code;
           DROP COLLATION IF EXISTS ci;
           CREATE TYPE mood AS ENUM ({", ".join(f"'m{i:02d}'" for i in range(100))});
           CREATE DOMAIN posint AS int CHECK (VALUE > 0);
           CREATE DOMAIN hash AS bytea;
           CREATE DOMAIN flag AS bool;
           CREATE DOMAIN addr AS inet;
           CREATE DOMAIN code AS char(8);
           CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);""")
    for name, column, key, mapping in all_tables:
        if column is None:
            pg(f"""CREATE TABLE {name}(a int, b text, v text, PRIMARY KEY (a, b));
                   INSERT INTO {name} SELECT g, 'B ' || g, 'v' || g FROM generate_series(1, {ROWS}) g;""")
            continue
        rows = [1, 2] if column in BOOLS else list(range(1, ROWS + 1))
        values = ", ".join(f"({key.format(g=g)}, 'v{g}')" for g in rows)
        pg(f"CREATE TABLE {name}(k {column} PRIMARY KEY, v text); INSERT INTO {name} VALUES {values};")
    for name, column, key, _ in OLD_FORMS:
        values = ", ".join(f"({key.format(g=g)}, 'v{g}')" for g in range(1, ROWS + 1))
        pg(f"CREATE TABLE {name}(k {column} PRIMARY KEY, v text); INSERT INTO {name} VALUES {values};")
    pg(f"CREATE PUBLICATION {SLOT}_pub FOR TABLE {', '.join(names)};")

    http("DELETE", ".pg2osync_meta")
    for name, _, _, mapping in all_tables:
        http("DELETE", name)
        http("PUT", name, index_body(mapping))
    for name, *_ in OLD_FORMS:
        http("DELETE", name)
        http("PUT", name, index_body("keyword"))

    workdir = tempfile.mkdtemp(prefix="pg2osync-e2e-keys.")
    path = os.path.join(workdir, "keys.toml")

    print("== load, then change every row through the stream")
    config(path, names, verify=False)
    pipeline = Pipeline(path)
    try:
        def loaded():
            found = documents(names)
            return all(len(found[n]) >= (2 if n.startswith(("vk_bool_", "vk_booldomain_")) else ROWS)
                       for n in names)
        wait_for("the load", loaded, pipeline, 900)
        # half the documents come from the stream and half from the load, and
        # one more row per table leaves a document to put back once it is gone
        for name, column, key, _ in all_tables:
            pg(f"UPDATE {name} SET v = v || '+' WHERE v IN ('v1', 'v3', 'v5');")
            if column not in (None, *BOOLS):
                pg(f"INSERT INTO {name} VALUES ({key.format(g=GHOST)}, 'ghost');")
        wait_for("the changes", confirmed(), pipeline, 900)
        with_ghosts = documents(names)
        for name, column, *_ in all_tables:
            pg(f"DELETE FROM {name} WHERE v = 'ghost';" if column else "SELECT 1;")
        wait_for("the deletes", confirmed(), pipeline, 900)
    finally:
        pipeline.stop()

    # what an earlier load left behind: a second document of a row, under the
    # id the load gave it then
    for name, _, _, old in OLD_FORMS:
        for g in (1, 2):
            doc_id = old.format(g=g)
            http("PUT", f"{name}/_doc/{urllib.parse.quote(doc_id, safe='')}?refresh=true",
                 {"k": doc_id, "v": f"v{g}"})
    before = documents(names)
    ghosts = {
        name: next(((doc_id, doc) for doc_id, doc in with_ghosts[name].items()
                    if doc_id not in before[name]), None)
        for name in names
    }

    print("== two passes over an index that equals its tables")
    for nth in (1, 2):
        report = one_pass(path, names)
        after = documents(names)
        for name in names:
            if after[name] != before[name]:
                moved = sorted(set(after[name].items()) ^ set(before[name].items()))
                gone = sorted(set(before[name]) - set(after[name]))
                fail(f"pass {nth} touched {name}: {len(moved)} changes, deleted {gone[:3]}")
        before = after
        # the two passes above show them neither deleted nor written
        for name, *_ in OLD_FORMS:
            unjudged = (report["totals"].get(name) or {}).get("unjudged", 0)
            if unjudged != 2:
                fail(f"pass {nth}: {name} has two documents under an old id, unjudged {unjudged}")
    skipped = report["not_compared"]

    print("== one document lost, one changed and one without a row in every index")
    time.sleep(3)
    faults = {}
    for name, *_ in all_tables:
        ids = sorted(before[name])
        if len(ids) < 2:
            continue
        lost, changed = ids[0], ids[1]
        http("DELETE", f"{name}/_doc/{urllib.parse.quote(lost, safe='')}")
        http("POST", f"{name}/_update/{urllib.parse.quote(changed, safe='')}",
             {"doc": {"v": "by hand"}})
        ghost = ghosts[name]
        if ghost:
            http("PUT", f"{name}/_doc/{urllib.parse.quote(ghost[0], safe='')}",
                 json.loads(ghost[1][2]))
        faults[name] = (lost, changed, ghost[0] if ghost else None)
    # past gc_deletes, or what was removed cannot be written yet
    time.sleep(5)
    report = one_pass(path, names)
    after = documents(names)
    for name, (lost, changed, ghost) in faults.items():
        left_out = report["not_compared"].get(name, "")
        unjudged = (report["totals"].get(name) or {}).get("unjudged", 0)
        source = lambda found, doc_id: found[name].get(doc_id, (None, None, None))[2]
        if not left_out.startswith("its"):
            for doc_id, kind in ((lost, "lost"), (changed, "changed")):
                if source(after, doc_id) != source(before, doc_id):
                    fail(f"{name}: the {kind} document {doc_id!r} is not back")
        others = set(before[name]) - {lost, changed}
        for doc_id in others:
            if after[name].get(doc_id) != before[name][doc_id]:
                fail(f"{name}: {doc_id!r} had nothing wrong with it and was "
                     + ("deleted" if doc_id not in after[name] else "written"))
        for doc_id in set(after[name]) - set(before[name]) - {ghost}:
            fail(f"{name}: a new document {doc_id!r}")
        if ghost and ghost in after[name] and not (unjudged or "without a row" in left_out or left_out.startswith("its")):
            fail(f"{name}: the document without a row {ghost!r} stays, and nothing says why")

    for name, *_ in OLD_FORMS:
        if after[name] != before[name]:
            fail(f"{name}: a document under an old id was deleted or written")

    print("not compared:")
    for name, why in sorted(report["not_compared"].items()):
        print(f"  {name}: {why}")
    print(f"first passes left out: {len(skipped)}; {len(names)} tables, {len(failures)} failures")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    try:
        main()
    finally:
        # a slot nobody reads keeps the server's log for good
        pg(f"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
           f"WHERE slot_name = '{SLOT}' AND NOT active;")
