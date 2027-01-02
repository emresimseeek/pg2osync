#!/usr/bin/env bash
# End-to-end test of `[verify]`: a damaged index is repaired, a busy pipeline
# raises no false alarm, and a pass survives a restart and the loss of its
# lease; it leaves alone what it cannot judge. PostgreSQL -> OpenSearch/Elasticsearch.
#
# Shares the dev stack and its lock with e2e-test.sh, with tables, indices,
# slot and publication of its own. It starts by deleting .pg2osync_meta.
#
# Prerequisites:
#   docker compose -f dev/docker-compose.yml up -d
#   cargo build --release
#
# Usage: ./dev/e2e-verify.sh
#   OS_URL         target base URL          (default http://localhost:9200)
#   TARGET_FLAVOR  opensearch|elasticsearch (default opensearch)
#   PG_CONTAINER   psql container name      (default dev-postgres-1)
#   PG_PORT        source port on localhost (default 15432)
#   E2E_LOG        pipeline log file        (default /tmp/pg2osync-e2e-verify.log)
#   E2E_LOCK       lock directory, or none  (default /tmp/pg2osync-e2e.lock)
#   E2E_PORT_BASE  first metrics/API port   (default 9100, a 40-port block)
set -euo pipefail
# shellcheck source=dev/e2e-lock.sh
source "$(dirname "$0")/e2e-lock.sh"
# shellcheck source=dev/e2e-pipeline.sh
source "$(dirname "$0")/e2e-pipeline.sh"
e2e_lock

cd "$(dirname "$0")/.."
BIN=${PG2OSYNC_BIN:-./target/release/pg2osync}
OS=${OS_URL:-http://localhost:9200}
TARGET_FLAVOR=${TARGET_FLAVOR:-opensearch}
PG_CONTAINER=${PG_CONTAINER:-dev-postgres-1}
PG_PORT=${PG_PORT:-15432}
LOG=${E2E_LOG:-/tmp/pg2osync-e2e-verify.log}
PORT_BASE=${E2E_PORT_BASE:-9100}
METRICS=$((PORT_BASE + 12))
METRICS_B=$((PORT_BASE + 13))
API=$((PORT_BASE + 32))
WORK=$(mktemp -d /tmp/pg2osync-e2e-verify.XXXXXX)
SLOT=pg2osync_e2e_verify
CUSTOMERS=e2e_vf_customers
ITEMS=e2e_vf_items
export PG2OSYNC_SOURCE_URL="postgres://postgres:postgres@localhost:$PG_PORT/sourcedb"
export PG2OSYNC_LEASE_INTERVAL_MS=1000

PASS=0; FAIL=0
say()   { printf "\n\033[1m== %s ==\033[0m\n" "$1"; }
ok()    { printf "  \033[32m✓ %s\033[0m\n" "$1"; PASS=$((PASS + 1)); }
bad()   { printf "  \033[31m✗ %s\033[0m\n" "$1"; FAIL=$((FAIL + 1)); }
check() { if [ "$2" = "$3" ]; then ok "$1 ($2)"; else bad "$1 (got '$2', want '$3')"; fi }

pg()      { docker exec "$PG_CONTAINER" psql -U postgres -d sourcedb -v ON_ERROR_STOP=1 -qtAc "$1"; }
# The state index is hidden, which a refresh of everything leaves out.
refresh() {
  curl -s -XPOST "$OS/_refresh" > /dev/null
  curl -s -XPOST "$OS/.pg2osync_meta/_refresh" > /dev/null
}
# a refused or timed out /synced fails the run: what follows it would read
# whatever happens to be written by then
synced() {
  local answer
  answer=$(curl -s -w ' %{http_code}' "http://127.0.0.1:$API/synced?timeout=20000")
  [ "${answer##* }" = 200 ] || bad "/synced did not answer 200: $answer"
  refresh
}
os()      { curl -s -X"$1" "$OS/$2" -H 'content-type: application/json' ${3:+-d "$3"} > /dev/null; }

# Read one value out of /status, 0 where it is not there yet.
vf() {
  curl -s "http://127.0.0.1:${2:-$METRICS}/status" 2> /dev/null | python3 -I -c '
import json, sys
try:
    (source,) = json.load(sys.stdin)["sources"].values()
    value = source
    for key in sys.argv[1].split("."):
        value = value[key]
    print(value if value is not None else 0)
except (ValueError, KeyError, TypeError):
    print(0)
' "$1"
}
metric_sum() {
  curl -s "http://127.0.0.1:$METRICS/metrics" | awk -v name="$1" 'index($1, name "{") == 1 { sum += $2 } END { print sum + 0 }'
}
# wait_for <what> <command...>: until the command succeeds, at most 120 s.
wait_for() {
  local what=$1 i
  shift
  for i in $(seq 600); do
    if "$@"; then return 0; fi
    sleep 0.2
  done
  bad "timed out waiting for $what"
  tail -20 "$LOG"
  exit 1
}
passed_since()  { [ "$(vf verify.last_completed "${2:-$METRICS}")" -gt "$1" ]; }
rows_at_least() { [ "$(vf "verify.pass.vf_customers.rows" "${2:-$METRICS}")" -ge "$1" ]; }
streaming()     { [ "$(vf state "${1:-$METRICS}")" = streaming ]; }
counted()       { [ "$(curl -s "$OS/$1/_count" | python3 -I -c 'import json,sys; print(json.load(sys.stdin).get("count",0))')" = "$2" ]; }
in_log()        { grep -c -- "$1" "$LOG" || true; }

# config <file> <metrics port> <api: true|false> [verify settings...]
config() {
  local file=$1 port=$2 api=$3 items_where=${ITEMS_WHERE:-}
  shift 3
  {
    cat <<TOML
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "$SLOT"
publication = "${SLOT}_pub"

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$port"

[api]
enabled = $api
bind = "127.0.0.1:$API"

[sync.vf_customers]
table = "public.vf_customers"
index = "$CUSTOMERS"
mapping_file = "customers.json"

[[sync.vf_customers.children]]
table = "public.vf_orders"
field = "orders"
foreign_key = "customer_id"

[[sync.vf_customers.aggregates]]
table = "public.vf_orders"
field = "order_count"
foreign_key = "customer_id"
op = "count"

[sync.vf_items]
table = "public.vf_items"
index = "$ITEMS"
routing = "tenant"
mapping_file = "items.json"
TOML
    # still in [sync.vf_items], the last section so far
    if [ -n "$items_where" ]; then printf 'where = "%s"\n' "$items_where"; fi
    if [ $# -gt 0 ]; then
      printf '\n[verify]\nenabled = true\n'
      printf '%s\n' "$@"
    fi
  } > "$file"
}

echo '{"mappings":{"properties":{"id":{"type":"integer"}}}}' > "$WORK/customers.json"
echo '{"mappings":{"properties":{"id":{"type":"keyword"},"tenant":{"type":"keyword"}}}}' > "$WORK/items.json"

# Every document of both indices against every row, as the pipeline should
# have written them: "equal", or what is not.
differs() {
  refresh
  {
    pg "SELECT json_build_object('customers', (SELECT coalesce(json_agg(json_build_object(
          'id', c.id, 'name', c.name, 'big', c.big,
          'orders', (SELECT coalesce(json_agg(to_jsonb(o) ORDER BY o.id), '[]') FROM vf_orders o WHERE o.customer_id = c.id),
          'order_count', (SELECT count(*) FROM vf_orders o WHERE o.customer_id = c.id))), '[]') FROM vf_customers c),
        'items', (SELECT coalesce(json_agg(to_jsonb(i)), '[]') FROM vf_items i))" | tr -d '\n'
    echo
    curl -s "$OS/$CUSTOMERS/_search?size=10000"
    echo
    curl -s "$OS/$ITEMS/_search?size=10000"
  } | python3 -I -c '
import json, sys
rows = json.loads(sys.stdin.readline())
wrong = []
for name, routed in (("customers", False), ("items", True)):
    hits = json.loads(sys.stdin.readline())["hits"]["hits"]
    documents = {h["_id"]: h for h in hits}
    expected = {str(r["id"]): r for r in rows[name]}
    for key in sorted(set(documents) | set(expected)):
        document, row = documents.get(key), expected.get(key)
        if document is None or row is None:
            wrong.append(f"{name}/{key}: " + ("missing" if document is None else "has no row"))
            continue
        source = document["_source"]
        if "orders" in source:
            source["orders"] = sorted(source["orders"], key=lambda o: o["id"])
        if source != row:
            wrong.append(f"{name}/{key}: differs")
        if routed and document.get("_routing") != row["tenant"]:
            routing = document.get("_routing")
            wrong.append(f"{name}/{key}: routing {routing}")
    if len(hits) != len({h["_id"] for h in hits}):
        wrong.append(f"{name}: a document twice")
print("equal" if not wrong else "; ".join(wrong[:8]) + f" ({len(wrong)} in all)")
'
}

# A pass is not due again for pass_interval, which the stored progress knows.
forget_pass() {
  refresh
  local id
  for id in $(curl -s "$OS/.pg2osync_meta/_search?size=100" | python3 -I -c '
import json, sys
print("\n".join(h["_id"] for h in json.load(sys.stdin)["hits"]["hits"] if h["_id"].startswith("verify-")))'); do
    curl -s -XDELETE "$OS/.pg2osync_meta/_doc/$id?refresh=true" > /dev/null
  done
}

drop_slot() { pg "SELECT pg_drop_replication_slot('$SLOT') FROM pg_replication_slots WHERE slot_name = '$SLOT'" > /dev/null 2>&1 || true; }
cleanup() {
  # a stopped process would not take the signal
  if [ -n "${A_PID:-}" ]; then kill -CONT "$A_PID" 2> /dev/null || true; fi
  sync_stop
  drop_slot
  rm -rf "$WORK"
  e2e_unlock
}
trap cleanup EXIT

# assertions count lines of the log, so an earlier run's have to go
: > "$LOG"
say "0. Seed and load"
drop_slot
os DELETE "$CUSTOMERS,$ITEMS,.pg2osync_meta?ignore_unavailable=true"
pg "DROP PUBLICATION IF EXISTS ${SLOT}_pub;
    DROP TABLE IF EXISTS vf_customers, vf_orders, vf_items;
    CREATE TABLE vf_customers(id int PRIMARY KEY, name text, big text);
    CREATE TABLE vf_orders(id serial PRIMARY KEY, customer_id int NOT NULL, amount int);
    CREATE INDEX ON vf_orders(customer_id);
    ALTER TABLE vf_orders REPLICA IDENTITY FULL;
    CREATE TABLE vf_items(id text PRIMARY KEY, tenant text NOT NULL, v int);
    ALTER TABLE vf_items REPLICA IDENTITY FULL;
    -- values too long to stay in the row, so that an update of another column leaves them out
    INSERT INTO vf_customers SELECT g, 'c' || g,
      (SELECT string_agg(md5(g::text || '-' || i::text), '') FROM generate_series(1, 100) i)
      FROM generate_series(1, 500) g;
    INSERT INTO vf_orders(customer_id, amount) SELECT 1 + g % 500, g FROM generate_series(1, 1000) g;
    INSERT INTO vf_items SELECT 'i' || g, 't' || (g % 3), g FROM generate_series(1, 200) g;
    CREATE PUBLICATION ${SLOT}_pub FOR TABLE vf_customers, vf_orders, vf_items;"

config "$WORK/plain.toml" "$METRICS" true
sync_spawn "$WORK/plain.toml"
wait_for "the load" counted "$CUSTOMERS" 500
wait_for "the load" counted "$ITEMS" 200
synced
check "the fresh load equals the tables" "$(differs)" equal
sync_stop

say "1. A damaged index"
damage() {
  os PUT "$CUSTOMERS/_settings" '{"index":{"gc_deletes":"4s"}}'
  os PUT "$ITEMS/_settings" '{"index":{"gc_deletes":"4s"}}'
  os DELETE "$CUSTOMERS/_doc/5"
  os DELETE "$CUSTOMERS/_doc/250"
  os DELETE "$CUSTOMERS/_doc/499"
  os POST "$CUSTOMERS/_update/10" '{"doc":{"name":"by hand"}}'
  os POST "$CUSTOMERS/_update/300" '{"doc":{"name":"by hand"}}'
  os POST "$CUSTOMERS/_update/20" '{"doc":{"orders":[],"order_count":0}}'
  os PUT "$CUSTOMERS/_doc/9001" '{"id":9001,"name":"nobody"}'
  os DELETE "$ITEMS/_doc/i7?routing=t1"
  os POST "$ITEMS/_update/i9?routing=t0" '{"doc":{"v":-1}}'
  os PUT "$ITEMS/_doc/i8?routing=elsewhere" '{"id":"i8","tenant":"t2","v":8}'
  os PUT "$ITEMS/_doc/i999?routing=t0" '{"id":"i999","tenant":"t0","v":0}'
  # kept: OpenSearch/Quorix holds tombstones for gc_deletes (5s default) with no API to skip it
  sleep 6
}
damage
config "$WORK/verify.toml" "$METRICS" true 'chunk_rows = 50' 'rows_per_sec = 100000' 'pass_interval = "1h"'
sync_spawn "$WORK/verify.toml"
wait_for "a complete pass" passed_since 0
for want in "vf_customers missing 3" "vf_customers different 3" "vf_customers orphan 1" "vf_customers repaired 7" \
            "vf_items missing 1" "vf_items different 2" "vf_items orphan 1" "vf_items repaired 4" \
            "vf_customers rows 500" "vf_items rows 200"; do
  read -r table kind count <<< "$want"
  check "$table $kind" "$(vf "verify.pass.$table.$kind")" "$count"
done
check "the index equals the tables again" "$(differs)" equal
sync_stop

say "2. The limit on repairs"
forget_pass
for id in 30 40 50; do os POST "$CUSTOMERS/_update/$id" '{"doc":{"name":"by hand"}}'; done
config "$WORK/limit.toml" "$METRICS" true 'chunk_rows = 50' 'rows_per_sec = 100000' 'pass_interval = "1h"' 'max_repairs_per_pass = 1'
sync_spawn "$WORK/limit.toml"
wait_for "a complete pass" passed_since 0
check "differences counted beyond the limit" "$(vf verify.pass.vf_customers.different)" 3
check "repairs stopped at the limit" "$(vf verify.pass.vf_customers.repaired)" 1
check "the limit is said" "$(in_log 'max_repairs_per_pass = 1 is reached')" 1
sync_stop
forget_pass
sync_spawn "$WORK/verify.toml"
wait_for "a complete pass" passed_since 0
check "the next pass repairs the rest" "$(differs)" equal
sync_stop

say "3. No false alarm under load"
forget_pass
config "$WORK/busy.toml" "$METRICS" true 'chunk_rows = 50' 'rows_per_sec = 100000' 'pass_interval = "1s"'
sync_spawn "$WORK/busy.toml"
wait_for "the pipeline" streaming
# inserts, updates that leave the long value alone, deletes, key changes, child
# rows that move between parents, routing changes
load() {
  local i=0
  while [ ! -e "$WORK/stop" ]; do
    i=$((i + 1))
    pg "UPDATE vf_customers SET name = 'n$i' WHERE id = 1 + (random() * 499)::int;
        UPDATE vf_customers SET big = big || 'x' WHERE id = 1 + (random() * 499)::int;
        INSERT INTO vf_customers SELECT 1000 + $i, 'new', big FROM vf_customers WHERE id <= 500 LIMIT 1;
        UPDATE vf_customers SET id = 100000 + $i WHERE id = 999 + $i;
        DELETE FROM vf_customers WHERE id = 99997 + $i;
        INSERT INTO vf_orders(customer_id, amount) VALUES (1 + (random() * 499)::int, $i);
        DELETE FROM vf_orders WHERE id = (SELECT id FROM vf_orders ORDER BY random() LIMIT 1);
        UPDATE vf_orders SET customer_id = 1 + (random() * 499)::int WHERE id = (SELECT id FROM vf_orders ORDER BY random() LIMIT 1);
        INSERT INTO vf_items VALUES ('n' || $i % 20, 't0', $i) ON CONFLICT (id) DO UPDATE SET v = excluded.v;
        UPDATE vf_items SET tenant = 't' || ($i % 3) WHERE id = 'i' || (1 + $i % 200);
        DELETE FROM vf_items WHERE id = 'n' || ($i + 10) % 20;" > /dev/null
  done
}
load & LOAD_PID=$!
seen=0
for _ in 1 2 3 4; do
  wait_for "another pass under load" passed_since "$seen"
  seen=$(vf verify.last_completed)
  # kept: verify.last_completed reports integer seconds, so passed_since needs the clock to tick
  sleep 1
done
touch "$WORK/stop"
wait "$LOAD_PID"
check "differences under load" "$(metric_sum pg2osync_verify_differences_total)" 0
check "repairs under load" "$(metric_sum pg2osync_verify_repairs_total)" 0
synced
check "the index equals the tables after the load" "$(differs)" equal
sync_stop

# Two damaged documents early in the key order and two late in it, so that a
# pass interrupted in between has repaired the first and has to find the others.
damage_ends() {
  for id in 1 2 498 499; do os POST "$CUSTOMERS/_update/$id" '{"doc":{"name":"by hand"}}'; done
}
config "$WORK/slow.toml" "$METRICS" false 'chunk_rows = 50' 'rows_per_sec = 100' 'pass_interval = "1h"'

say "4. A restart in the middle of a pass"
pg "DELETE FROM vf_customers WHERE id > 500; DELETE FROM vf_items WHERE id LIKE 'n%';"
sync_spawn "$WORK/plain.toml"
wait_for "the pipeline" streaming
synced
sync_stop
forget_pass
damage_ends
started=$(in_log 'a pass starts')
sync_spawn "$WORK/slow.toml"
wait_for "the pass to be under way" rows_at_least 150
sync_kill
sync_spawn "$WORK/slow.toml"
wait_for "the pass to complete" passed_since 0
check "the pass went on rather than starting again" "$(($(in_log 'a pass starts') - started))" 1
check "rows over both runs" "$(vf verify.pass.vf_customers.rows)" 500
check "repairs over both runs" "$(vf verify.pass.vf_customers.repaired)" 4
check "the index equals the tables" "$(differs)" equal
sync_stop

say "5. A restart in the middle of a later pass"
# the last pass an hour and more ago, so that the next one is due
age_pass() {
  refresh
  curl -s "$OS/.pg2osync_meta/_search?size=100" | OS="$OS" python3 -I -c '
import json, os, sys, urllib.request
for hit in json.load(sys.stdin)["hits"]["hits"]:
    if hit["_id"].startswith("verify-"):
        progress = json.loads(hit["_source"]["verify_pass"])
        progress["started"] -= 7200
        progress["completed"] -= 7200
        urllib.request.urlopen(urllib.request.Request(
            os.environ["OS"] + "/.pg2osync_meta/_doc/" + hit["_id"] + "?refresh=true",
            data=json.dumps({"verify_pass": json.dumps(progress)}).encode(),
            headers={"content-type": "application/json"}, method="PUT"))
'
}
age_pass
damage_ends
started=$(in_log 'a pass starts')
sync_spawn "$WORK/slow.toml"
wait_for "the second pass to be under way" rows_at_least 150
last=$(vf verify.last_completed)
sync_kill
sync_spawn "$WORK/slow.toml"
wait_for "the second pass to complete" passed_since "$last"
check "it went on rather than waiting for the next one" "$(($(in_log 'a pass starts') - started))" 1
check "repairs over both runs" "$(vf verify.pass.vf_customers.repaired)" 4
check "the index equals the tables" "$(differs)" equal
sync_stop

say "6. A lost lease"
forget_pass
for id in 1 2; do os POST "$CUSTOMERS/_update/$id" '{"doc":{"name":"by hand"}}'; done
LOG_A=$WORK/a.log
sync_spawn "$WORK/slow.toml" "$LOG_A"
A_PID=$SYNC_PID
wait_for "the pass to be under way" rows_at_least 100
kill -STOP "$A_PID"
config "$WORK/b.toml" "$METRICS_B" false 'chunk_rows = 50' 'rows_per_sec = 100' 'pass_interval = "1h"'
sync_spawn "$WORK/b.toml"
wait_for "the second process to take the lease" streaming "$METRICS_B"
for id in 498 499; do os POST "$CUSTOMERS/_update/$id" '{"doc":{"name":"by hand"}}'; done
before=$(wc -l < "$LOG_A")
kill -CONT "$A_PID"
wait_for "the second process to finish the pass" passed_since 0 "$METRICS_B"
check "the first process repaired nothing after it lost the lease" \
  "$(tail -n +"$((before + 1))" "$LOG_A" | grep -c -e 'differs from its row' -e 'pass complete' || true)" 0
check "repairs of the whole pass" "$(vf verify.pass.vf_customers.repaired "$METRICS_B")" 4
check "the index equals the tables" "$(differs)" equal
cat "$LOG_A" >> "$LOG"
sync_stop
A_PID=

say "7. A table with no row for a full index"
# nothing left for the slot to deliver again, which a new filter would turn
# into deletes of the pipeline's own
sync_spawn "$WORK/plain.toml"
wait_for "the pipeline" streaming
pg "UPDATE vf_items SET v = v WHERE id IN ('i1', 'i2')"
synced
sync_stop
# inserts, updates and deletes the slot would deliver at the next start
check "a clean stop leaves nothing to deliver again" "$(pg "SELECT count(*)
  FROM pg_logical_slot_peek_binary_changes('$SLOT', NULL, NULL,
    'proto_version', '1', 'publication_names', '${SLOT}_pub')
  WHERE get_byte(data, 0) IN (73, 85, 68)")" 0
forget_pass
items_left() { refresh; curl -s "$OS/$ITEMS/_count" | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["count"])'; }
# as a mistyped filter would: no row is one the index should have
ITEMS_WHERE="v < -1000" config "$WORK/empty.toml" "$METRICS" false 'chunk_rows = 50' 'rows_per_sec = 100000' 'pass_interval = "1h"'
sync_spawn "$WORK/empty.toml"
wait_for "a complete pass" passed_since 0
left=$(items_left)
# the stream may still take a document or two by itself, under the new filter
check "the index keeps its documents" "$((left > 190))" 1
check "documents reported" "$(vf verify.pass.vf_items.orphan)" "$left"
check "documents deleted by the pass" "$(vf verify.pass.vf_items.repaired)" 0
check "and it is said as an error" "$(in_log 'none of them is deleted')" 1
sync_stop

say "8. Another stream's documents in the same index"
forget_pass
# what a second pipeline writing into the index leaves in the target
os PUT ".pg2osync_meta/_doc/stream-state-postgres-another?refresh=true" \
  "{\"schema_version\":3,\"generation\":0,\"version_base\":0,\"indices\":[\"$CUSTOMERS\"]}"
os PUT "$CUSTOMERS/_doc/9002?refresh=true" '{"id":9002,"name":"theirs"}'
config "$WORK/theirs.toml" "$METRICS" false 'chunk_rows = 50' 'rows_per_sec = 100000' 'pass_interval = "1h"'
sync_spawn "$WORK/theirs.toml"
wait_for "a complete pass" passed_since 0
check "their document stays" "$(curl -s "$OS/$CUSTOMERS/_doc/9002" | grep -c '"found":true')" 1
check "and it is said" "$(($(in_log 'overlaps index') > 0))" 1
sync_stop
os DELETE ".pg2osync_meta/_doc/stream-state-postgres-another?refresh=true"
os DELETE "$CUSTOMERS/_doc/9002?refresh=true"

say "9. A target that changes what is written to it"
forget_pass
os PUT "_ingest/pipeline/vf_stamp" '{"processors":[{"set":{"field":"stamp","value":1}}]}'
os PUT "$ITEMS/_settings" '{"index":{"default_pipeline":"vf_stamp"}}'
for g in $(seq 10 19); do os POST "$ITEMS/_update/i$g?routing=$(pg "SELECT tenant FROM vf_items WHERE id = 'i$g'")" '{"doc":{"v":-1}}'; done
refresh
# a row to a range, so that the count can stop the repairs between two of them
config "$WORK/stamp.toml" "$METRICS" false 'chunk_rows = 1' 'rows_per_sec = 100000' 'pass_interval = "1h"'
sync_spawn "$WORK/stamp.toml"
wait_for "a complete pass" passed_since 0
check "differences found" "$(vf verify.pass.vf_items.different)" 10
check "repairs that did not stick before they stop" "$(vf verify.pass.vf_items.never_equal)" 5
check "and it is said" "$(in_log 'documents do not take what is written to them')" 1
sync_stop
# the next pass starts its writes behind the five, so that they do not use up
# the limit each time
age_pass
config "$WORK/stamp.toml" "$METRICS" false 'chunk_rows = 1' 'rows_per_sec = 100000' 'pass_interval = "1h"'
last=$(date +%s)
sync_spawn "$WORK/stamp.toml"
wait_for "the next pass" passed_since $((last - 60))
check "the next pass writes the ones behind them" "$(in_log 'e2e_vf_items/i15 still differs')" 1
sync_stop
os PUT "$ITEMS/_settings" '{"index":{"default_pipeline":null}}'
os DELETE "_ingest/pipeline/vf_stamp"

say "10. Every kind of key, under every kind of mapping"
if PG2OSYNC_BIN=$BIN OS_URL=$OS TARGET_FLAVOR=$TARGET_FLAVOR PG_CONTAINER=$PG_CONTAINER PG_PORT=$PG_PORT \
  E2E_PORT_BASE=$PORT_BASE E2E_LOG=${LOG%.log}-keys.log python3 -I dev/e2e-verify-keys.py; then
  ok "no document of a row is written or deleted"
else
  bad "the key matrix failed"
fi

printf "\n%d passed, %d failed\n" "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
