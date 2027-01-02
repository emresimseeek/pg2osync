#!/usr/bin/env bash
# End-to-end test suite for the MySQL/MariaDB source.
#
# One suite at a time per stack: the tables and the indices are fixed, so two
# suites against the same server and target overwrite each other's state.
# dev/e2e-lock.sh enforces that on the shared dev stack with a machine-wide
# lock; a run with a stack of its own — ci-local --isolated — passes
# E2E_LOCK=none, because a stop only ever signals the pipelines this run
# started (dev/e2e-pipeline.sh).
#
# Prerequisites: a MySQL 8.0+ or MariaDB 10.6+ server with log_bin,
# binlog_format=ROW, binlog_row_image=FULL and a mysql_native_password user
# holding SELECT, REPLICATION SLAVE and REPLICATION CLIENT.
#
# Usage: MYSQL_PORT=13306 MYSQL_CONTAINER=mysql-test ./dev/e2e-mysql-test.sh
#   OS_URL         target base URL          (default http://localhost:9200)
#   TARGET_FLAVOR  opensearch|elasticsearch (default opensearch)
#   E2E_LOG        pipeline log file        (default /tmp/pg2osync-mysql-e2e.log)
#   E2E_LOCK       lock directory, or none  (default /tmp/pg2osync-e2e.lock)
#   E2E_PORT_BASE  first metrics/API port   (default 9100, a 40-port block)
set -euo pipefail
# shellcheck source=dev/e2e-lock.sh
source "$(dirname "$0")/e2e-lock.sh"
# shellcheck source=dev/e2e-pipeline.sh
source "$(dirname "$0")/e2e-pipeline.sh"
e2e_lock

cd "$(dirname "$0")/.."
BIN=./target/release/pg2osync
OS=${OS_URL:-http://localhost:9200}
TARGET_FLAVOR=${TARGET_FLAVOR:-opensearch}
CONTAINER=${MYSQL_CONTAINER:-mysql-test}
PORT=${MYSQL_PORT:-13306}
USER=${MYSQL_USER:-repl}
PASSWORD=${MYSQL_PASSWORD:-replpw}
ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD:-mysqlpw}
# MariaDB images ship the client as `mariadb`, MySQL images as `mysql`
CLIENT=${MYSQL_CLIENT:-mysql}
# BSD mktemp only substitutes X's at the *end* of the template: with a
# suffix after them it creates the literal name instead, and one killed run
# then breaks every later one with "File exists".
CONFIG=$(mktemp /tmp/pg2osync-mysql.XXXXXX)
# a file of this run's own, so two suites do not read each other's log lines
LOG=${E2E_LOG:-/tmp/pg2osync-mysql-e2e.log}

# mktemp's suffix, reused for every other file this run writes: two suites at
# once — each against a stack of its own — must not read or delete each other's
# mapping files and probe logs.
TAG=${CONFIG##*.}
export PG2OSYNC_MYSQL_URL="mysql://$USER:$PASSWORD@localhost:$PORT/sourcedb"
# Every pipeline refreshes its lease every second rather than every five, so
# each reindex and switch-alias watches it for seconds rather than for the
# twelve a production check waits.
export PG2OSYNC_LEASE_INTERVAL_MS=1000
# Every pipeline the suite starts binds its metrics and API ports on this
# machine rather than inside a container, so two suites at once need two
# blocks: E2E_PORT_BASE moves every port this one uses.
PORT_BASE=${E2E_PORT_BASE:-9100}

PASS=0; FAIL=0

say()   { printf "\n\033[1m== %s ==\033[0m\n" "$1"; }
ok()    { printf "  \033[32m✓ %s\033[0m\n" "$1"; PASS=$((PASS + 1)); }
bad()   { printf "  \033[31m✗ %s\033[0m\n" "$1"; FAIL=$((FAIL + 1)); }
check() { if [ "$2" = "$3" ]; then ok "$1 ($2)"; else bad "$1 (got '$2', want '$3')"; fi }

jqf()       { python3 -c "import sys,json;d=json.load(sys.stdin);print($1)"; }
os_count()  { curl -s "$OS/$1/_count" | jqf "d.get('count', 0)"; }
os_field()  { curl -s "$OS/$1/_doc/$2" | jqf "d.get('_source',{}).get('$3','<missing>')"; }
os_has()    { curl -s "$OS/$1/_doc/$2" | jqf "'$3' in d.get('_source',{})"; }
os_len()    { curl -s "$OS/$1/_doc/$2" | jqf "len(d.get('_source',{}).get('$3') or [])"; }
os_status() { curl -s -o /dev/null -w "%{http_code}" "$OS/$1/_doc/$2"; }
# a routed document lives on the shard its routing hashes to, so reading it
# needs that routing
os_rstatus() { curl -s -o /dev/null -w "%{http_code}" "$OS/$1/_doc/$2?routing=$3"; }
my()        { docker exec "$CONTAINER" "$CLIENT" -uroot -p"$ROOT_PASSWORD" -N -B sourcedb -e "$1" 2>/dev/null; }
refresh()   { curl -s -XPOST "$OS/_refresh" > /dev/null; }
# Every table loads beside the stream, so one table reaching the source's count
# says nothing about another one; each index has to be waited for on its own.
await_count() {
  for _ in $(seq 1 180); do
    refresh
    [ "$(os_count "$1")" = "$2" ] && return 0
    sleep 1
  done
}
await_field() {
  for _ in $(seq 1 60); do
    refresh
    [ "$(os_field "$1" "$2" "$3")" = "$4" ] && return 0
    sleep 0.5
  done
}
await_len() {
  for _ in $(seq 1 60); do
    refresh
    [ "$(os_len "$1" "$2" "$3")" = "$4" ] && return 0
    sleep 0.5
  done
}
await_status() {
  for _ in $(seq 1 60); do
    refresh
    [ "$(os_status "$1" "$2")" = "$3" ] && return 0
    sleep 0.5
  done
}
await_jq() {
  local val
  for _ in $(seq 1 60); do
    refresh
    val=$(curl -s "$OS/$1/_doc/$2" | jqf "$3" 2>/dev/null || true)
    [ "$val" = "$4" ] && return 0
    sleep 0.5
  done
}
# a refused or timed out /synced fails the run: what follows it would read
# whatever happens to be written by then
synced() {
  local answer
  answer=$(curl -s -w ' %{http_code}' "http://127.0.0.1:$((PORT_BASE + 32))/synced?refresh=true&timeout=10000")
  [ "${answer##* }" = 200 ] || bad "/synced did not answer 200: $answer"
  refresh
}
mysql_streaming() {
  [ "$(my "SELECT count(*) FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%';")" -ge 1 ] 2>/dev/null
}
mysql_binlog_pos() {
  local line
  line=$(my "SHOW BINARY LOG STATUS;" 2>/dev/null)
  [ -n "$line" ] || line=$(my "SHOW MASTER STATUS;" 2>/dev/null)
  awk '{print $1":"$2}' <<< "$line"
}
mysql_ckpt_at() {
  local pos
  pos=$(curl -s "$OS/.pg2osync_meta/_doc/mysql-$1" | jqf "(d.get('_source') or {}).get('position','')")
  # Strip any `;gtid=...` suffix before comparing file:offset coordinates.
  [ -n "$pos" ] && python3 -c "import sys; a,b=sys.argv[1].split(';')[0].split(':'),sys.argv[2].split(';')[0].split(':'); sys.exit(0 if (a[0],int(a[1]))>=(b[0],int(b[1])) else 1)" "$pos" "$2" 2>/dev/null
}
my_count_gt() { [ "$(my "SELECT count(*) FROM $1;")" -gt "$2" ] 2>/dev/null; }

start_sync() { sync_spawn "$CONFIG"; }
stop_sync()  { sync_stop; }
cleanup()    { stop_sync; rm -f "$CONFIG"; e2e_unlock; }
trap cleanup EXIT

cat > "$CONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = 990001

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 12))"

[api]
enabled = true
bind = "127.0.0.1:$((PORT_BASE + 32))"

[sync.shop_users]
table = "sourcedb.shop_users"
index = "e2e_mysql_users"
exclude_columns = ["password_hash"]

[sync.shop_users.transform]
email = "redact"
balance = "number"
status = { op = "lookup", map = { "1" = "active", "2" = "suspended" }, default = "unknown" }

[sync.shop_users.fields]
balance = "credit"

[sync.shop_users.constants]
origin = "{schema}.{table}"
TOML

say "0. Reset state"
stop_sync
my "TRUNCATE shop_users;"
# a run killed part way through leaves the drift probe's column behind, and the
# shape change it exists to cause would then not happen
my "ALTER TABLE shop_users DROP COLUMN drift_probe;" || true
# the lookup's code column; added here rather than in the seed so a stack
# seeded before this test has it too
my "ALTER TABLE shop_users ADD COLUMN status varchar(8);" || true
my "INSERT INTO shop_users (id,name,email,password_hash,balance,metadata,status) VALUES
      (1,'alice','alice@test.io','secret-1',10.25,'{\"role\":\"admin\"}','1'),
      (2,'bob','bob@test.io','secret-2',0.00,'{\"role\":\"user\"}','2'),
      (3,'carol','carol@test.io','secret-3',99.99,NULL,'9');"
curl -s -XDELETE "$OS/e2e_mysql_users,.pg2osync_meta?ignore_unavailable=true" > /dev/null
ok "seeded 3 rows, indices cleared"

say "1. validate"
if $BIN validate -c "$CONFIG" 2>&1 | grep "all checks passed" > /dev/null ; then
  ok "validate passes"
else
  bad "validate failed"
  $BIN validate -c "$CONFIG" 2>&1 | tail -5 | sed 's/^/    /'
fi

say "2. initial load"
start_sync
await_count e2e_mysql_users 3
check "the load indexed all rows" "$(os_count e2e_mysql_users)" "3"
check "named columns, not ordinals" "$(os_field e2e_mysql_users 1 name)" "alice"
check "number turns the decimal into a JSON number" "$(curl -s "$OS/e2e_mysql_users/_doc/3" | jqf "type(d['_source']['credit']).__name__")" "float"
check "and the value survives the conversion" "$(os_field e2e_mysql_users 3 credit)" "99.99"
check "the source name is gone after the rename" "$(os_has e2e_mysql_users 3 balance)" "False"
check "the origin placeholder is rendered" "$(os_field e2e_mysql_users 1 origin)" "sourcedb.shop_users"
check "excluded column absent" "$(os_has e2e_mysql_users 1 password_hash)" "False"
check "transform applied" "$(os_field e2e_mysql_users 1 email)" "***"
check "lookup maps a code to its label" "$(os_field e2e_mysql_users 1 status)" "active"
check "and a code it does not know takes the default" "$(os_field e2e_mysql_users 3 status)" "unknown"

say "3. live binlog streaming"
my "INSERT INTO shop_users (id,name,email,balance) VALUES (4,'dave','dave@test.io',7.00);"
synced
check "INSERT propagated" "$(os_count e2e_mysql_users)" "4"
check "insert uses named columns" "$(os_field e2e_mysql_users 4 name)" "dave"

my "UPDATE shop_users SET name='dave-renamed', balance=8.50 WHERE id=4;"
synced
check "UPDATE propagated" "$(os_field e2e_mysql_users 4 name)" "dave-renamed"
check "the stream converts the decimal too" "$(os_field e2e_mysql_users 4 credit)" "8.5"

my "INSERT INTO shop_users (id,name,metadata) VALUES (7,'jane','{\"tier\":\"gold\",\"tags\":[1,2]}');"
synced
case "$(os_field e2e_mysql_users 7 metadata)" in
  *__mysql_json_hex*) bad "JSON streamed as a hex placeholder" ;;
  *) ok "JSON decoded rather than left as hex" ;;
esac
if [ "$CLIENT" = "mysql" ]; then
  # MariaDB stores JSON as LONGTEXT, so only MySQL produces a nested document
  found=$(curl -s "$OS/e2e_mysql_users/_search" -H 'Content-Type: application/json' \
    -d '{"query":{"term":{"metadata.tier":"gold"}}}' | jqf "d['hits']['total']['value']")
  check "a streamed JSON field is searchable by subfield" "$found" "1"
fi
my "DELETE FROM shop_users WHERE id=7;"
synced

my "DELETE FROM shop_users WHERE id=3;"
synced
check "DELETE propagated" "$(os_status e2e_mysql_users 3)" "404"

say "4. changing a primary key moves the document"
my "UPDATE shop_users SET id = 40 WHERE id = 4;"
synced
check "row lives at its new id" "$(os_field e2e_mysql_users 40 name)" "dave-renamed"
check "old document removed" "$(os_status e2e_mysql_users 4)" "404"
my "DELETE FROM shop_users WHERE id = 40;"
synced
check "deleting the moved row leaves nothing" "$(os_status e2e_mysql_users 40)" "404"

say "5. TRUNCATE clears the index"
my "TRUNCATE TABLE shop_users;"
# wait on the pipeline rather than on a guess: /synced returns once everything
# committed before it has been applied, which keeps this step deterministic
synced
check "index cleared after TRUNCATE" "$(os_count e2e_mysql_users)" "0"
my "INSERT INTO shop_users (id,name,email) VALUES (7,'after-truncate','g@test.io');"
synced
check "streaming continues after TRUNCATE" "$(os_count e2e_mysql_users)" "1"

say "6. checkpoint format"
source_kind=$(curl -s "$OS/.pg2osync_meta/_doc/mysql-990001" | jqf "d['_source']['source']")
position=$(curl -s "$OS/.pg2osync_meta/_doc/mysql-990001" | jqf "d['_source']['position']")
check "checkpoint source" "$source_kind" "mysql"
if [[ "$position" == *":"* ]]; then
  ok "binlog position stored ($position)"
else
  bad "binlog position malformed ($position)"
fi

say "7. reconnects after the server kills the dump thread"
before_pid=$SYNC_PID
# information_schema.PROCESSLIST rather than performance_schema.threads:
# MariaDB ships with performance_schema disabled, so the latter finds nothing
# and the kill silently becomes a no-op
dump_id=$(my "SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%' LIMIT 1;")
if [ -z "$dump_id" ]; then
  bad "no Binlog Dump connection found to kill"
else
  my "KILL ${dump_id};" || true
fi
my "INSERT INTO shop_users (id,name,email) VALUES (9,'written-while-disconnected','w@test.io');"
synced
check "same process recovered" "$(sync_pid)" "$before_pid"
check "row written while disconnected arrived" "$(os_field e2e_mysql_users 9 name)" "written-while-disconnected"
metrics=$(curl -s http://127.0.0.1:$((PORT_BASE + 12))/metrics)
reconnects=$(awk '/^pg2osync_reconnects_total\{/ {print $2}' <<< "$metrics")
if [ "${reconnects:-0}" -ge 1 ]; then ok "reconnects_total counted it ($reconnects)"; else bad "reconnects_total still zero"; fi

say "8. read-your-writes"
my "INSERT INTO shop_users (id,name,email) VALUES (11,'ryw','r@test.io');"
synced=$(curl -s "http://127.0.0.1:$((PORT_BASE + 32))/synced?refresh=true&timeout=8000")
found=$(curl -s "$OS/e2e_mysql_users/_search" -H 'Content-Type: application/json' \
  -d '{"query":{"term":{"id":11}}}' | jqf "d['hits']['total']['value']")
check "the row is searchable the moment /synced returns" "$found" "1"
ok "waited $(jqf "d['waited_ms']" <<< "$synced")ms"

say "8b. a column added under the pipeline is counted as drift"
# The binlog says a DDL ran but not what it did, so the drift is the difference
# between what the catalogue answered before the statement and after it. The
# change is never applied: the counter is what makes that alertable.
my "ALTER TABLE shop_users ADD COLUMN drift_probe varchar(32);"
my "INSERT INTO shop_users (id,name,email,drift_probe) VALUES (91,'drift','d@test.io','later');"
synced
metrics=$(curl -s http://127.0.0.1:$((PORT_BASE + 12))/metrics)
check "the shape change is counted" \
  "$(awk '/^pg2osync_schema_drift_total\{source="[^"]*",table="sourcedb.shop_users"\} /{print $2}' <<< "$metrics")" "1"
check "and the row after it still lands" "$(os_field e2e_mysql_users 91 drift_probe)" "later"
my "DELETE FROM shop_users WHERE id=91;"
synced
my "ALTER TABLE shop_users DROP COLUMN drift_probe;"

say "9. crash recovery resumes from the binlog position"
loads_before=$(grep -c 'rows from sourcedb' "$LOG")
sync_kill
my "INSERT INTO shop_users (id,name,email) VALUES (5,'eve-during-downtime','eve@test.io');"
start_sync
await_field e2e_mysql_users 5 name eve-during-downtime
check "row written while down is recovered" "$(os_field e2e_mysql_users 5 name)" "eve-during-downtime"
check "no full reload needed" "$(( $(grep -c 'rows from sourcedb' "$LOG") - loads_before ))" "0"

say "9b. a DDL replayed after a crash does not wedge the stream"
# The checkpoint a kill -9 leaves behind can predate a DDL that has already
# committed on the source, so the replay meets row events written under a
# column layout information_schema no longer answers with. Failing the attempt
# there stopped the pipeline for good: every reconnect resumed from the same
# checkpoint, reached the same event and failed again, so nothing after it was
# replicated. Running the whole DDL while the process is down is what makes
# that replay certain rather than a race against the checkpoint interval.
sync_kill
my "ALTER TABLE shop_users ADD COLUMN drift_probe varchar(32);"
my "INSERT INTO shop_users (id,name,email,drift_probe) VALUES (92,'old-shape','o@test.io','gone');"
my "DELETE FROM shop_users WHERE id=92;"
my "ALTER TABLE shop_users DROP COLUMN drift_probe;"
my "INSERT INTO shop_users (id,name,email) VALUES (6,'after-the-replayed-ddl','six@test.io');"
start_sync
for _ in $(seq 1 30); do
  refresh
  [ "$(os_field e2e_mysql_users 6 name)" = "after-the-replayed-ddl" ] && break
  sleep 1
done
check "the stream got past the replayed DDL" \
  "$(os_field e2e_mysql_users 6 name)" "after-the-replayed-ddl"
check "the rows it could not decode are not in the index" "$(os_status e2e_mysql_users 92)" "404"

say "10. final consistency"
check "row counts match" "$(my 'SELECT count(*) FROM shop_users;')" "$(os_count e2e_mysql_users)"

say "11. status"
$BIN status -c "$CONFIG" | sed 's/^/    /'

say "12. chunked load: resumed mid-load, and running beside the stream"
stop_sync
RCONFIG=$(mktemp /tmp/pg2osync-mysql-resume.XXXXXX)
RSID=990002
cat > "$RCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $RSID
load_chunk_rows = 5000

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 13))"

[sync.big]
table = "sourcedb.resume_probe"
index = "e2e_mysql_resume"

[sync.composite]
table = "sourcedb.composite_probe"
index = "e2e_mysql_composite"
TOML
resume_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS resume_probe; DROP TABLE IF EXISTS composite_probe;" > /dev/null 2>&1 || true
  rm -f "$RCONFIG"
}
trap 'cleanup; resume_cleanup' EXIT

# Doubling rather than a recursive CTE: MySQL caps recursion at
# cte_max_recursion_depth and MariaDB spells that setting differently.
#
# The keys are computed rather than left to auto_increment, whose default lock
# mode in MySQL 8.0 is interleaved and which is documented to leave gaps for
# bulk inserts — that would leave the very rows this section names absent. The
# offset is a shell literal because a subquery on the table being inserted into
# is error 1093; selecting from the target table itself is allowed.
my "DROP TABLE IF EXISTS resume_probe;
    CREATE TABLE resume_probe(id bigint primary key, v varchar(255));"
my "INSERT INTO resume_probe VALUES (1, REPEAT('x',200));"
grown=1
for _ in $(seq 1 17); do
  my "INSERT INTO resume_probe SELECT id + $grown, v FROM resume_probe;"
  grown=$((grown * 2))
done
# a composite key is what forces the expanded cursor predicate rather than a
# row constructor, which MySQL plans as type: index
my "DROP TABLE IF EXISTS composite_probe;
    CREATE TABLE composite_probe(tenant varchar(16), id bigint, v varchar(64),
                                 primary key (tenant, id));"
my "INSERT INTO composite_probe SELECT IF(id%2=0,'acme','globex'), id, CONCAT('c-', id)
      FROM resume_probe WHERE id <= 5000;"
curl -s -XDELETE "$OS/e2e_mysql_resume,e2e_mysql_composite?ignore_unavailable=true" > /dev/null
PROG=load-mysql-$RSID-sourcedb_resume_probe
MANIFEST_R=load-manifest-mysql-$RSID
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/$PROG" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/${PROG}-g1" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/$MANIFEST_R" > /dev/null
big_rows=$(my 'SELECT count(*) FROM resume_probe;')
composite_rows=$(my 'SELECT count(*) FROM composite_probe;')

cursor_len() {
  local g
  g=$(curl -s "$OS/.pg2osync_meta/_doc/$MANIFEST_R" | jqf "(d.get('_source',{}).get('manifest_table_states') or {}).get('sourcedb.resume_probe',{}).get('generation','')")
  local key="$PROG"
  [ -n "$g" ] && [ "$g" != "0" ] && key="${PROG}-g${g}"
  curl -s "$OS/.pg2osync_meta/_doc/$key" | jqf "len((d.get('_source') or {}).get('after') or [])"
}
sync_spawn "$RCONFIG"
for _ in $(seq 1 120); do
  [ "$(cursor_len)" -ge 1 ] 2> /dev/null && break
  sleep 0.2
done
cursor_at_kill=$(cursor_len)
sync_kill
if [ "$cursor_at_kill" -ge 1 ]; then
  ok "progress recorded per chunk, as a key"
else
  bad "no per-chunk progress recorded (cursor length '$cursor_at_kill')"
fi

# the interesting part: the source moves while nothing is watching it, so the
# replay argument the chunked load rests on is what has to repair the result
my "DELETE FROM resume_probe WHERE id IN (5, 100000);"
my "INSERT INTO resume_probe(id,v) VALUES (400001,'added-while-down');"
my "UPDATE resume_probe SET v='updated-while-down' WHERE id = 77;"
src_rows=$(my 'SELECT count(*) FROM resume_probe;')

sync_spawn "$RCONFIG"
# The load now runs beside the stream, so a row can change while the chunk
# holding it is still being read. The streamed change carries a higher binlog
# position than the chunk did, so it has to win — the version is the only thing
# stopping the stale copied row from landing on top of it.
wait_until 60 "resumed binlog dump active" mysql_streaming || true
my "UPDATE resume_probe SET v='changed-during-the-load' WHERE id = 131000;"
# And a row deleted while the load is still running. The version cannot protect
# this one on its own: a delete leaves a tombstone that lives for gc_deletes, and
# a copy row starved past that would be accepted back. The engine drops such a
# row instead of offering it. This case only pins the ordering — the starvation
# that breaks it cannot be staged from a shell script.
my "DELETE FROM resume_probe WHERE id = 130000;"
resume_pos=$(mysql_binlog_pos)
# one row fewer to wait for, now that the load itself is racing a delete
src_rows=$((src_rows - 1))
await_count e2e_mysql_resume "$src_rows"
check "every row is indexed after the restart" "$(os_count e2e_mysql_resume)" "$src_rows"
if grep -q "resuming the load of sourcedb.resume_probe after key" "$LOG"; then
  ok "the load resumed from its cursor instead of starting over"
else
  bad "the load restarted from the beginning"
fi
await_count e2e_mysql_composite "$composite_rows"
check "a composite key loads completely" "$(os_count e2e_mysql_composite)" "$composite_rows"
# no /synced endpoint on this config, so wait for the checkpoint to pass the concurrent changes
wait_until 60 "resume checkpoint past concurrent changes" mysql_ckpt_at "$RSID" "$resume_pos" || true
refresh
check "a row deleted while down is gone" "$(os_status e2e_mysql_resume 100000)" "404"
check "a row added while down arrived" "$(os_field e2e_mysql_resume 400001 v)" "added-while-down"
check "a row updated while down is current" "$(os_field e2e_mysql_resume 77 v)" "updated-while-down"
check "a row changed during the load is not overwritten by it" \
  "$(os_field e2e_mysql_resume 131000 v)" "changed-during-the-load"
check "a row deleted during the load is not resurrected by it" \
  "$(os_status e2e_mysql_resume 130000)" "404"
# the load holding one read view for its whole duration is what this replaced
open_trx=$(my "SELECT count(*) FROM information_schema.innodb_trx;")
check "no transaction outlives the load" "$open_trx" "0"
stop_sync

# An upgrade from 1.x: its checkpoint layout is refused, so the stream starts
# from the server's current coordinate. A 1.x load stopped between two tables
# leaves the first marked finished and nothing yet for the next, so no table
# reads as unfinished. A change made before the upgrade is then on neither
# side unless the load really starts over.
curl -s -XPUT "$OS/.pg2osync_meta/_doc/mysql-$RSID?refresh=true" -H 'Content-Type: application/json' \
  -d "{\"source\":\"mysql\",\"stream\":\"$RSID\",\"slot_name\":\"$RSID\",\"publication\":\"\",
       \"position\":\"binlog.000001:4\",\"token\":4,\"schema_version\":2}" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/$MANIFEST_R" > /dev/null
curl -s -XPUT "$OS/.pg2osync_meta/_doc/$PROG?refresh=true" -H 'Content-Type: application/json' \
  -d '{"after":["999999"],"finished":true}' > /dev/null
my "UPDATE resume_probe SET v='changed-before-the-upgrade' WHERE id = 78;"
skips_before=$(grep -c "sourcedb.resume_probe is marked loaded in the manifest; skipping" "$LOG" || true)
# The load only upserts and the stream starts from now, so a row deleted while
# 1.x was stopped is in neither: the run has to say so, and name the rebuild.
gap_warnings_before=$(grep -c "WARN.*last checkpointed by 1.x" "$LOG" || true)
sync_spawn "$RCONFIG"
for _ in $(seq 1 120); do
  refresh
  [ "$(os_field e2e_mysql_resume 78 v)" = "changed-before-the-upgrade" ] && break
  sleep 0.5
done
check "a refused checkpoint loads again, past finished load records" \
  "$(os_field e2e_mysql_resume 78 v)" "changed-before-the-upgrade"
check "no table is skipped as already loaded" \
  "$(grep -c "sourcedb.resume_probe is marked loaded in the manifest; skipping" "$LOG" || true)" "$skips_before"
gap_warnings=$(grep "WARN.*last checkpointed by 1.x" "$LOG" || true)
if [ "$(grep -c . <<< "$gap_warnings")" -gt "$gap_warnings_before" ] \
  && tail -n 1 <<< "$gap_warnings" | grep -F "pg2osync reindex --table sourcedb.resume_probe" > /dev/null ; then
  ok "the upgrade warns that deletes since 1.x are not in its load, and names the rebuild"
else
  bad "the upgrade did not warn of the deletes its load cannot see"
fi
stop_sync

say "13. every path reads one row as one document"
stop_sync
TCONFIG=$(mktemp /tmp/pg2osync-mysql-types.XXXXXX)
cat > "$TCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = 990003

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 14))"

[sync.types]
table = "sourcedb.types_probe"
index = "e2e_mysql_types"

[[sync.types.children]]
table = "sourcedb.types_child"
field = "kids"
foreign_key = "parent"
TOML
types_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS types_probe, types_child;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_types*" > /dev/null 2>&1 || true
  rm -f "$TCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup' EXIT

# The row image says nothing about whether a string column holds characters or
# bytes, and nothing about what an enum ordinal means, so these are exactly the
# types the two readers used to disagree on. The decimal is here because the
# main config now converts one to a number, and the rule that a decimal keeps
# its declared scale needs a column nothing transforms. Row 1 arrives through
# the initial load and row 2 through the binlog, from identical values.
my "DROP TABLE IF EXISTS types_probe, types_child;
    CREATE TABLE types_probe(
      id     bigint PRIMARY KEY,
      txt    text,
      bin    varbinary(16),
      blb    blob,
      bits   bit(16),
      grade  enum('low','medium','high'),
      tags   set('a','b','c'),
      amount decimal(10,2),
      ch     char(8),
      vch    varchar(8),
      fixed  binary(4),
      tiny   tinyint,
      big    bigint unsigned,
      f      float,
      dbl    double,
      d      date,
      dt     datetime(6),
      ts     timestamp(6),
      t      time(3),
      y      year,
      doc    json);
    CREATE TABLE types_child(id bigint AUTO_INCREMENT PRIMARY KEY, parent bigint NOT NULL, v int);"
my "INSERT INTO types_probe VALUES (1,'hello',0x00FF10,0x0102,b'0000000011111111','medium','a,c',8.50,'c ','v ',0x01,-7,9000000000000000001,0.1,1.0/3,'2026-01-02','2026-01-02 03:04:05.000001','2026-01-02 03:04:05.5','03:04:05.5',2026,'{\"b\": 1, \"a\": [1.50, null]}');"
curl -s -XDELETE "$OS/e2e_mysql_types" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/checkpoint-mysql-990003" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-mysql-990003-sourcedb_types_probe" > /dev/null

sync_spawn "$TCONFIG"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_count e2e_mysql_types)" = "1" ] && break
  sleep 0.5
done
# same values again, this time reaching the target through the binlog
my "INSERT INTO types_probe VALUES (2,'hello',0x00FF10,0x0102,b'0000000011111111','medium','a,c',8.50,'c ','v ',0x01,-7,9000000000000000001,0.1,1.0/3,'2026-01-02','2026-01-02 03:04:05.000001','2026-01-02 03:04:05.5','03:04:05.5',2026,'{\"b\": 1, \"a\": [1.50, null]}');"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_count e2e_mysql_types)" = "2" ] && break
  sleep 0.5
done
check "both rows arrived" "$(os_count e2e_mysql_types)" "2"
for col in txt bin blb bits grade tags amount ch vch fixed tiny big f dbl d dt ts t y doc; do
  loaded=$(os_field e2e_mysql_types 1 $col)
  streamed=$(os_field e2e_mysql_types 2 $col)
  if [ "$loaded" = "$streamed" ]; then
    ok "$col reads the same from the load and the stream ($loaded)"
  else
    bad "$col disagrees (load '$loaded', stream '$streamed')"
  fi
done
# and the shapes themselves, so "agreeing on the wrong thing" still fails
check "text is characters" "$(os_field e2e_mysql_types 1 txt)" "hello"
check "varbinary is base64 of its bytes" "$(os_field e2e_mysql_types 1 bin)" "AP8Q"
check "blob is base64 of its bytes" "$(os_field e2e_mysql_types 1 blb)" "AQI="
check "a two-byte bit is a number" "$(os_field e2e_mysql_types 1 bits)" "255"
check "an enum is its label" "$(os_field e2e_mysql_types 1 grade)" "medium"
check "a set is its labels" "$(os_field e2e_mysql_types 1 tags)" "['a', 'c']"
check "a decimal keeps its declared scale" "$(os_field e2e_mysql_types 1 amount)" "8.50"
# the other paths, against what the load made of row 1
whole_doc() {
  curl -s "$OS/$1/_doc/1" | python3 -I -c '
import json, sys
doc = json.load(sys.stdin).get("_source", {})
doc.pop("kids", None)
print(json.dumps(doc, sort_keys=True))'
}
loaded=$(whole_doc e2e_mysql_types)
my "INSERT INTO types_child(parent, v) VALUES (1, 1);"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_len e2e_mysql_types 1 kids)" = "1" ] && break
  sleep 0.5
done
check "a child change reaches the row" "$(os_len e2e_mysql_types 1 kids)" "1"
check "re-read after a child change" "$(whole_doc e2e_mysql_types)" "$loaded"
stop_sync
# the index and not the document: a delete by hand leaves a marker one version
# up, which a load with no change in between does not pass
curl -s -XDELETE "$OS/e2e_mysql_types" > /dev/null
$BIN resnapshot -c "$TCONFIG" --table sourcedb.types_probe >> "$LOG" 2>&1
refresh
check "resnapshot" "$(whole_doc e2e_mysql_types)" "$loaded"
sed -i.bak 's/index = "e2e_mysql_types"/index = "e2e_mysql_types_rebuilt"/' "$TCONFIG"
$BIN reindex -c "$TCONFIG" --table sourcedb.types_probe --alias e2e_mysql_types_alias >> "$LOG" 2>&1
refresh
check "reindex" "$(whole_doc e2e_mysql_types_alias)" "$loaded"
rm -f "$TCONFIG.bak"

say "14. re-snapshot one table on demand"
# The MySQL loader is a separate implementation from PostgreSQL's, so the command
# is exercised on both rather than assumed to work from one.
sync_spawn "$RCONFIG"
await_status e2e_mysql_resume 500 200
curl -s -XDELETE "$OS/e2e_mysql_resume/_doc/500" > /dev/null
# Corrupting by hand uses internal versioning, which bumps the version one past
# the source's current position, so the binlog has to move on before a
# re-snapshot can replace it — as it always has by the time a fix is deployed.
curl -s -XPUT "$OS/e2e_mysql_resume/_doc/600" -H 'Content-Type: application/json' \
  -d '{"id":600,"v":"CORRUPT"}' > /dev/null
my "INSERT INTO resume_probe VALUES (500001,'moves-the-binlog-on');"
await_status e2e_mysql_resume 500001 200
check "a document was removed from the index" "$(os_status e2e_mysql_resume 500)" "404"

$BIN resnapshot -c "$RCONFIG" --table sourcedb.resume_probe >> "$LOG" 2>&1
refresh
check "the missing document is back" "$(os_status e2e_mysql_resume 500)" "200"
if [ "$(os_field e2e_mysql_resume 600 v)" != "CORRUPT" ]; then
  ok "the wrong value was replaced by the source's"
else
  bad "the wrong value survived the re-snapshot"
fi
check "the other table was left alone" \
  "$(os_count e2e_mysql_composite)" "$composite_rows"

curl -s -XDELETE "$OS/e2e_mysql_resume/_doc/700" > /dev/null
curl -s -XDELETE "$OS/e2e_mysql_resume/_doc/701" > /dev/null
# the hand deletion leaves a tombstone one version past the source, so the source
# moves on before the re-snapshot can replace it
my "INSERT INTO resume_probe VALUES (500003,'moves-the-binlog-on-again');"
await_status e2e_mysql_resume 500003 200
$BIN resnapshot -c "$RCONFIG" --table sourcedb.resume_probe --where "id = 700" >> "$LOG" 2>&1
refresh
check "--where restored the row it names" "$(os_status e2e_mysql_resume 700)" "200"
check "--where left the others alone" "$(os_status e2e_mysql_resume 701)" "404"
check "no load progress left behind" \
  "$(curl -s "$OS/.pg2osync_meta/_search?q=_id:load*&size=20" | jqf "len(d['hits']['hits'])")" "0"

# Attributable only with the pipeline stopped: while it streams the position
# advances on its own from whatever else the server is doing.
stop_sync
before=$($BIN status -c "$RCONFIG" | grep -o 'position=[^ ]*' | head -1)
$BIN resnapshot -c "$RCONFIG" --table sourcedb.resume_probe >> "$LOG" 2>&1
check "a re-snapshot does not move the checkpoint" \
  "$($BIN status -c "$RCONFIG" | grep -o 'position=[^ ]*' | head -1)" "$before"

# A TRUNCATE beside a re-snapshot can be applied before the last row read ahead
# of it is written. The command has to notice and fail.
my "DROP TABLE IF EXISTS rewrite_probe; CREATE TABLE rewrite_probe(id bigint primary key, v text);"
my "INSERT INTO rewrite_probe VALUES (1, 'x');"
for grown in 1 2 4 8 16 32 64 128 256 512 1024 2048; do
  my "INSERT INTO rewrite_probe SELECT id + $grown, v FROM rewrite_probe;"
done
XCONFIG=$(mktemp /tmp/pg2osync-rewrite.XXXXXX)
XOUT=$(mktemp /tmp/pg2osync-rewrite-out.XXXXXX)
sed -e 's/^table = "sourcedb.resume_probe"/table = "sourcedb.rewrite_probe"/' \
    -e 's/^index = "e2e_mysql_resume"/index = "e2e_mysql_resume_rewrite"/' \
    -e 's/^\[target\]/[engine]\nload_max_rows_per_sec = 500\n\n[target]/' \
    "$RCONFIG" > "$XCONFIG"
# the first run creates the index, which the second needs to run without the lease
$BIN resnapshot -c "$XCONFIG" --table sourcedb.rewrite_probe >> "$LOG" 2>&1
$BIN resnapshot -c "$XCONFIG" --table sourcedb.rewrite_probe > "$XOUT" 2>&1 &
rewrite=$!
for _ in $(seq 1 100); do grep -q "re-reading" "$XOUT" && break; sleep 0.1; done
my "TRUNCATE TABLE rewrite_probe;"
rewrite_exit=0; wait "$rewrite" || rewrite_exit=$?
cat "$XOUT" >> "$LOG"
check "a TRUNCATE under a re-snapshot fails the command" "$rewrite_exit" "1"
if grep -q "sourcedb.rewrite_probe was truncated" "$XOUT"; then
  ok "and it says which table and why"
else
  bad "no word of the TRUNCATE: $(tail -3 "$XOUT")"
fi
rm -f "$XCONFIG" "$XOUT"

say "15. nested children"
stop_sync
CCONFIG=$(mktemp /tmp/pg2osync-mysql-child.XXXXXX)
CSID=990004
cat > "$CCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $CSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 16))"

[sync.kid_parent]
table = "sourcedb.kid_parent"
index = "e2e_mysql_kid"
primary_key = "id"

[[sync.kid_parent.children]]
table = "sourcedb.kid_item"
field = "items"
foreign_key = "parent_id"
exclude_columns = ["internal_notes"]

[[sync.kid_parent.children]]
table = "sourcedb.kid_profile"
field = "profile"
foreign_key = "parent_id"
single = true

# the same child table as its own index, so an embedded object can be compared
# against the very row it came from
[sync.kid_item]
table = "sourcedb.kid_item"
index = "e2e_mysql_kid_item"
TOML
child_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS kid_item; DROP TABLE IF EXISTS kid_profile; DROP TABLE IF EXISTS kid_parent;" > /dev/null 2>&1 || true
  rm -f "$CCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup' EXIT

my "DROP TABLE IF EXISTS kid_item; DROP TABLE IF EXISTS kid_profile; DROP TABLE IF EXISTS kid_parent;"
my "CREATE TABLE kid_parent(id bigint PRIMARY KEY, name varchar(32));"
# the types MySQL's own JSON functions render differently from this pipeline:
# varbinary, bit, set and decimal. Embedding them is the case that would break
# silently if the array were built by JSON_ARRAYAGG(JSON_OBJECT(...)).
my "CREATE TABLE kid_item(id bigint PRIMARY KEY, parent_id bigint,
                          b varbinary(8), d decimal(10,2), bt bit(16),
                          s set('a','b','c'), label varchar(32),
                          internal_notes varchar(64), INDEX(parent_id));"
# a one-to-one child: its own key, so a second row for the same parent is
# something the test can actually create
my "CREATE TABLE kid_profile(id bigint PRIMARY KEY, parent_id bigint,
                             bio varchar(64), INDEX(parent_id));"
my "INSERT INTO kid_parent VALUES (1,'one'),(2,'two');"
my "INSERT INTO kid_profile VALUES (30,1,'first profile');"
my "INSERT INTO kid_item VALUES (10,1,0x00FF10,12.34,b'0000000011111111','a,c','i10','do not index'),
                                (11,1,0x01,0.10,b'1','','i11','nor this');"
curl -s -XDELETE "$OS/e2e_mysql_kid,e2e_mysql_kid_item?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$CSID" > /dev/null

sync_spawn "$CCONFIG"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_count e2e_mysql_kid)" = "2" ] && break
  sleep 0.5
done
check "children attached during the load" "$(os_len e2e_mysql_kid 1 items)" "2"
check "a childless parent gets an empty array" "$(os_len e2e_mysql_kid 2 items)" "0"
check "and has the field at all" "$(os_has e2e_mysql_kid 2 items)" "True"
check "an excluded child column is not in the array" \
  "$(curl -s "$OS/e2e_mysql_kid/_doc/1" | jqf "'internal_notes' in ((d.get('_source') or {}).get('items') or [{}])[0]")" \
  "False"
check "a one-to-one child is an object" \
  "$(curl -s "$OS/e2e_mysql_kid/_doc/1" | jqf "(d['_source']['profile'] or {}).get('bio')")" \
  "first profile"
check "a parent with no one-to-one child gets null" \
  "$(curl -s "$OS/e2e_mysql_kid/_doc/2" | jqf "d['_source']['profile']")" "None"
check "and still has the field" "$(os_has e2e_mysql_kid 2 profile)" "True"

my "INSERT INTO kid_item VALUES (12,1,0x02,1.00,b'10','b','i12','nor that');"
await_len e2e_mysql_kid 1 items 3
check "child INSERT refreshes the parent" "$(os_len e2e_mysql_kid 1 items)" "3"
my "DELETE FROM kid_item WHERE id = 12;"
await_len e2e_mysql_kid 1 items 2
# binlog_row_image = FULL is what carries the foreign key on a delete, so the
# parent is always locatable — no REPLICA IDENTITY caveat as on PostgreSQL
check "child DELETE refreshes the parent" "$(os_len e2e_mysql_kid 1 items)" "2"

# a re-parented child is in the parent it joined and gone from the one it left,
# which only the before-image names
my "UPDATE kid_item SET parent_id = 2 WHERE id = 11;"
await_len e2e_mysql_kid 2 items 1
check "a moved child joins its new parent" "$(os_len e2e_mysql_kid 2 items)" "1"
check "and leaves the old one" "$(os_len e2e_mysql_kid 1 items)" "1"
my "UPDATE kid_item SET parent_id = 1 WHERE id = 11;"
await_len e2e_mysql_kid 1 items 2
await_len e2e_mysql_kid 2 items 0
check "moved back, both arrays are what they were" \
  "$(os_len e2e_mysql_kid 1 items),$(os_len e2e_mysql_kid 2 items)" "2,0"

# a NULL foreign key is a row with no parent, not a fault: detaching re-reads
# the parent it left, and a parentless row coming and going names nobody. The
# re-attach after them is what shows the stream never stopped on one.
my "UPDATE kid_item SET parent_id = NULL WHERE id = 11;"
await_len e2e_mysql_kid 1 items 1
check "a detached child leaves its parent" "$(os_len e2e_mysql_kid 1 items)" "1"
my "INSERT INTO kid_item VALUES (19,NULL,0x04,1.00,b'1','a','i19','orphan');"
my "DELETE FROM kid_item WHERE id = 19;"
my "UPDATE kid_item SET parent_id = 1 WHERE id = 11;"
await_len e2e_mysql_kid 1 items 2
check "past parentless rows, a re-attached child is back" "$(os_len e2e_mysql_kid 1 items)" "2"

# the same projected schema builds the load's and the re-fetch's select list, so
# a change to the excluded column may not leak it into the array
my "UPDATE kid_item SET internal_notes = 'still secret' WHERE id = 10;"
# Wait for a later binlog event (the profile delete) so strict binlog order
# proves the UPDATE above has already been processed without sleeping.
my "DELETE FROM kid_profile WHERE id = 30;"
await_jq e2e_mysql_kid 1 "d['_source']['profile']" "None"
check "the excluded child column stays out on the stream" \
  "$(curl -s "$OS/e2e_mysql_kid/_doc/1" | jqf "'internal_notes' in ((d.get('_source') or {}).get('items') or [{}])[0]")" \
  "False"
check "a deleted one-to-one child becomes null" \
  "$(curl -s "$OS/e2e_mysql_kid/_doc/1" | jqf "d['_source']['profile']")" "None"
check "the field is still there" "$(os_has e2e_mysql_kid 1 profile)" "True"

# a second matching row is a warning, not a halt: the lowest-keyed row stands
dup_lines=$(wc -l < "$LOG")
my "INSERT INTO kid_profile VALUES (31,1,'kept'),(32,1,'extra');"
await_jq e2e_mysql_kid 1 "(d['_source']['profile'] or {}).get('bio')" "kept"
check "the lowest-keyed row stands" \
  "$(curl -s "$OS/e2e_mysql_kid/_doc/1" | jqf "(d['_source']['profile'] or {}).get('bio')")" "kept"
if tail -n +$((dup_lines + 1)) "$LOG" | grep "sourcedb.kid_profile" > /dev/null ; then
  ok "the run warns that a one-to-one child matched twice"
else
  bad "a second matching row was embedded without a word"
fi
my "DELETE FROM kid_profile WHERE id IN (31,32);"
await_jq e2e_mysql_kid 1 "d['_source']['profile']" "None"

# many children of one parent in one statement: deduplicated to one document
my "INSERT INTO kid_item SELECT 1000+seq, 2, 0x03, 2.00, b'11', 'c', CONCAT('m',seq), 'nope'
      FROM (SELECT 1 seq UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5
            UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9
            UNION SELECT 10) t;"
await_len e2e_mysql_kid 2 items 10
check "one statement of 10 children lands whole" "$(os_len e2e_mysql_kid 2 items)" "10"

# The assertion the Rust-side aggregation exists for: an embedded child object
# must be the same JSON as the row it came from indexed on its own.
in_array=$(curl -s "$OS/e2e_mysql_kid/_doc/1" \
  | jqf "[{k:v for k,v in i.items() if k in ('b','d','bt','s')} for i in ((d.get('_source') or {}).get('items') or []) if i.get('id')==10]")
as_doc=$(curl -s "$OS/e2e_mysql_kid_item/_doc/10" \
  | jqf "[{k:v for k,v in (d.get('_source') or {}).items() if k in ('b','d','bt','s')}]")
if [ "$in_array" = "$as_doc" ]; then
  ok "an embedded child is the same JSON as the row itself ($in_array)"
else
  bad "an embedded child differs from the row itself (array $in_array, doc $as_doc)"
fi
check "and it is the pipeline's own binary form, not MySQL's" \
  "$(curl -s "$OS/e2e_mysql_kid_item/_doc/10" | jqf "(d.get('_source') or {}).get('b')")" "AP8Q"
stop_sync

say "16. GTID positions in the checkpoint"
# A file name and offset only mean anything on the server they came from, so the
# checkpoint has to say which transactions were consumed. MariaDB always has
# GTIDs; MySQL only when it was started with them, which is why this section
# says what it skipped rather than passing on a server that cannot show it.
# Asked in two steps: MariaDB has no `gtid_mode` at all, and naming it in a
# branch that MariaDB never takes still fails when the statement is resolved.
if [ "$(my "SELECT VERSION() LIKE '%MariaDB%';")" = "1" ]; then
  gtid_capable=yes
elif [ "$(my "SELECT @@global.gtid_mode;")" = "ON" ]; then
  gtid_capable=yes
else
  gtid_capable=no
fi
if [ "$gtid_capable" != "yes" ]; then
  echo "  - skipped: this server has GTIDs off (gtid_mode = $(my "SELECT @@global.gtid_mode;"))"
else
  my "DROP TABLE IF EXISTS gtid_probe; CREATE TABLE gtid_probe(id int primary key, v varchar(40));"
  my "INSERT INTO gtid_probe VALUES (1,'loaded');"
  # Written out rather than derived from $CONFIG: rewriting its [sync.*] header
  # renames every one of them to the same key, which is a duplicate-key error.
  GCONFIG=$(mktemp /tmp/pg2osync-mysql-gtid.XXXXXX)
  cat > "$GCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = 990016

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
enabled = false

[sync.gtid_probe]
table = "sourcedb.gtid_probe"
index = "e2e_mysql_gtid"
TOML
  curl -s -XDELETE "$OS/e2e_mysql_gtid,.pg2osync_meta?ignore_unavailable=true" > /dev/null
  sync_spawn "$GCONFIG"
  for _ in $(seq 1 30); do
    refresh
    [ "$(os_count e2e_mysql_gtid)" = "1" ] && break
    sleep 1
  done
  # a streamed transaction, which is what a recorded position has to cover
  my "INSERT INTO gtid_probe VALUES (2,'streamed');"
  for _ in $(seq 1 30); do
    refresh
    [ "$(os_count e2e_mysql_gtid)" = "2" ] && break
    sleep 1
  done
  # Read while the pipeline is still running, and waited for rather than taken
  # once: the checkpoint task persists on its own interval, so killing the
  # process first and comparing immediately races it.
  checkpoint_gtid() {
    curl -s "$OS/.pg2osync_meta/_search?q=*:*&size=10" \
      | jqf "next((h['_source'].get('position','').split(';gtid=')[-1].split(';')[0] \
              for h in d.get('hits',{}).get('hits',[]) \
              if 'gtid=' in h['_source'].get('position','')), '')"
  }
  mariadb_source=$([ "$(my "SELECT VERSION() LIKE '%MariaDB%';")" = "1" ] && echo yes || echo no)
  for _ in $(seq 1 30); do
    position=$(checkpoint_gtid)
    [ -n "$position" ] || { sleep 1; continue; }
    # The server's own position is the only external check on ours: a set built
    # from the stream has to converge on what the server says it has written.
    [ "$mariadb_source" != "yes" ] && break
    [ "$position" = "$(my "SELECT @@global.gtid_binlog_pos;")" ] && break
    sleep 1
  done
  if [ -n "$position" ]; then
    ok "the checkpoint carries a GTID position ($position)"
  else
    bad "the checkpoint has no GTID position"
  fi
  if [ "$mariadb_source" = "yes" ]; then
    check "it converged on the server's own position" \
      "$position" "$(my "SELECT @@global.gtid_binlog_pos;")"
  fi
  stop_sync
  # And it resumes from it, without losing what happened while it was down
  my "INSERT INTO gtid_probe VALUES (3,'while-down');"
  sync_spawn "$GCONFIG"
  for _ in $(seq 1 30); do
    refresh
    [ "$(os_count e2e_mysql_gtid)" = "3" ] && break
    sleep 1
  done
  check "a row written while down arrived after the resume" \
    "$(os_field e2e_mysql_gtid 3 v)" "while-down"
  if grep -q "binlog dump from gtid" "$LOG"; then
    ok "the stream was asked for by GTID, not by coordinate"
  else
    bad "the stream was asked for by coordinate despite a GTID position"
  fi
  stop_sync
  rm -f "$GCONFIG"
fi

say "17. a row filter decides what is indexed, on the load and on the stream"
# The MySQL loader renders the predicate into its own chunk statements, so the
# pushdown is exercised here rather than assumed from PostgreSQL's COPY. `dec`
# is a reserved word on purpose: it proves the renderer quotes identifiers.
stop_sync
WCONFIG=$(mktemp /tmp/pg2osync-mysql-where.XXXXXX)
WSID=990005
cat > "$WCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $WSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 17))"

[sync.where_probe]
table = "sourcedb.where_probe"
index = "e2e_mysql_where"
where = "status = 'active' AND dec > 10"
TOML
where_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS where_probe;" > /dev/null 2>&1 || true
  rm -f "$WCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup' EXIT

my "DROP TABLE IF EXISTS where_probe;"
my "CREATE TABLE where_probe(id bigint primary key, status varchar(20), \`dec\` decimal(10,2));"
# 10.00 against 10.01 is the numeric-string rule: a DECIMAL reaches the engine
# as a string, and a byte-wise '10.00' > '10' would let row 3 through.
my "INSERT INTO where_probe VALUES (1,'active',20.00),(2,'archived',20.00),(3,'active',10.00),(4,'active',10.01);"
curl -s -XDELETE "$OS/e2e_mysql_where" > /dev/null
sync_spawn "$WCONFIG"
await_count e2e_mysql_where 2
check "the load indexed only the matching rows" "$(os_count e2e_mysql_where)" "2"
check "a matching row is indexed" "$(os_status e2e_mysql_where 1)" "200"
check "a numeric string above the bound is indexed" "$(os_status e2e_mysql_where 4)" "200"
check "a row the status excludes was never read" "$(os_status e2e_mysql_where 2)" "404"
check "a numeric string at the bound was never read" "$(os_status e2e_mysql_where 3)" "404"
my "UPDATE where_probe SET status='archived' WHERE id = 1;"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e_mysql_where 1)" = "404" ] && break
  sleep 1
done
check "a row that leaves the filter is deleted" "$(os_status e2e_mysql_where 1)" "404"
my "UPDATE where_probe SET status='active' WHERE id = 2;"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e_mysql_where 2)" = "200" ] && break
  sleep 1
done
check "a row that enters the filter is written" "$(os_status e2e_mysql_where 2)" "200"
# --where narrows a re-snapshot; it never widens it past the table's own filter
$BIN resnapshot -c "$WCONFIG" --table sourcedb.where_probe --where "id = 3" >> "$LOG" 2>&1
refresh
check "a re-snapshot ANDs its --where with the table's filter" "$(os_status e2e_mysql_where 3)" "404"
stop_sync

say "18. a row chooses the index it lands in"
# The PostgreSQL suite's section 26 (#69) without the REPLICA IDENTITY step:
# binlog_row_image = FULL is already a startup requirement, so the old row a
# changed tenant needs is always in the event. reconcile is PostgreSQL-only,
# so the refusal it would give a templated table is not observable here.
stop_sync
ECONFIG=$(mktemp /tmp/pg2osync-mysql-events.XXXXXX)
EMAPPING=$(dirname "$ECONFIG")/pg2osync-mysql-events-mapping-$TAG.json
ESID=990006
cat > "$ECONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $ESID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 18))"

[sync.events]
table = "sourcedb.events_probe"
index = "e2e-mysql-events-{tenant}"
mapping_file = "pg2osync-mysql-events-mapping-$TAG.json"
TOML
cat > "$EMAPPING" <<'JSON'
{"mappings":{"properties":{"tenant":{"type":"keyword"}}}}
JSON
events_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS events_probe;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e-mysql-events-*?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$ECONFIG" "$EMAPPING"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup' EXIT

my "DROP TABLE IF EXISTS events_probe;"
my "CREATE TABLE events_probe(id bigint primary key, tenant varchar(20), \`at\` datetime);"
my "INSERT INTO events_probe VALUES (1,'acme',NOW());"
curl -s -XDELETE "$OS/e2e-mysql-events-*?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$ESID" > /dev/null
# a template with no literal part claims `*`, and a TRUNCATE of the table
# would then clear the cluster: refused where it can still be fixed. Captured
# first: a refusal exits non-zero, which under pipefail would hide a grep
# that matched.
sed 's/^index = "e2e-mysql-events-{tenant}"$/index = "{tenant}"/' "$ECONFIG" > "${ECONFIG}.bad"
out=$($BIN validate -c "${ECONFIG}.bad" 2>&1 || true)
if grep -q "is all placeholders" <<< "$out"; then
  ok "validate refuses an index template with no literal part"
else
  bad "validate accepted an index template that would claim every index"
fi
rm -f "${ECONFIG}.bad"
sync_spawn "$ECONFIG"
await_count e2e-mysql-events-acme 1
check "the row lands in the index its tenant column names" "$(os_status e2e-mysql-events-acme 1)" "200"
# the index did not exist before the row did, so a keyword here says the
# on-demand creation used the section's mapping rather than dynamic mapping
check "the index was created on demand with the configured mapping" \
  "$(curl -s "$OS/e2e-mysql-events-acme/_mapping" | jqf "d.get('e2e-mysql-events-acme',{}).get('mappings',{}).get('properties',{}).get('tenant',{}).get('type','<missing>')")" "keyword"
my "UPDATE events_probe SET tenant='globex' WHERE id = 1;"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e-mysql-events-globex 1)" = "200" ] && break
  sleep 1
done
check "an update that changes the index writes the document there" "$(os_status e2e-mysql-events-globex 1)" "200"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e-mysql-events-acme 1)" = "404" ] && break
  sleep 1
done
check "and removes it from the index it was in" "$(os_status e2e-mysql-events-acme 1)" "404"
my "DELETE FROM events_probe WHERE id = 1;"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e-mysql-events-globex 1)" = "404" ] && break
  sleep 1
done
check "the delete finds the document in the index the old row names" "$(os_status e2e-mysql-events-globex 1)" "404"
check "exactly the indices the rows named exist" "$(curl -s "$OS/_cat/indices/e2e-mysql-events-*?h=index" | wc -l | tr -d ' ')" "2"
# an uppercase letter cannot become an index, and inventing a name would
# file the row where nothing looks for it: the pipeline halts, naming the
# template, the column and the value it rendered. The log is cumulative
# across sections, so only a new line counts.
halts_before=$(grep -c "not a usable index name" "$LOG" || true)
my "INSERT INTO events_probe VALUES (2,'ACME',NOW());"
for _ in $(seq 1 60); do
  [ "$(grep -c 'not a usable index name' "$LOG" || true)" -gt "$halts_before" ] && break
  sleep 1
done
if [ "$(grep -c 'not a usable index name' "$LOG" || true)" -gt "$halts_before" ]; then
  ok "a rendered name that is not a legal index halts the pipeline"
else
  bad "the pipeline accepted an index name the target could not have created"
fi
if grep "not a usable index name" "$LOG" | tail -1 | grep "ACME" > /dev/null ; then
  ok "and the halt names the value it rendered"
else
  bad "the halt did not say which value was refused"
fi
check "no index was created for the refused name" "$(curl -s "$OS/_cat/indices/e2e-mysql-events-*?h=index" | wc -l | tr -d ' ')" "2"
stop_sync

say "19. the target runs an ingest pipeline on every document of a section"
# The PostgreSQL suite's section 27 (#68) on the binlog path: the pipeline
# rides on the bulk action, so the source makes no difference to it, and
# the load and the stream both have to come out tagged.
stop_sync
PCONFIG=$(mktemp /tmp/pg2osync-mysql-pipe.XXXXXX)
PSID=990007
cat > "$PCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $PSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 19))"

[sync.pipe]
table = "sourcedb.pipe_probe"
index = "e2e_mysql_pipe"
pipeline = "e2e-tag-mysql"
TOML
pipe_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS pipe_probe;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/_ingest/pipeline/e2e-tag-mysql" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_pipe?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$PCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup' EXIT

my "DROP TABLE IF EXISTS pipe_probe;"
my "CREATE TABLE pipe_probe(id bigint primary key, name varchar(20));"
my "INSERT INTO pipe_probe VALUES (1,'one');"
curl -s -XDELETE "$OS/e2e_mysql_pipe?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$PSID" > /dev/null
curl -s -XPUT "$OS/_ingest/pipeline/e2e-tag-mysql" -H 'Content-Type: application/json' -d '{"processors":[{"set":{"field":"tagged","value":"yes"}}]}' > /dev/null
# a pipeline the target does not have would reject every document at the
# first write, so validate asks for it by name and refuses. Captured first: a
# refusal exits non-zero, which under pipefail would hide a grep that matched.
sed 's/^pipeline = "e2e-tag-mysql"$/pipeline = "e2e-missing"/' "$PCONFIG" > "${PCONFIG}.bad"
out=$($BIN validate -c "${PCONFIG}.bad" 2>&1 || true)
if grep -q "does not exist on the target" <<< "$out"; then
  ok "validate refuses a pipeline the target does not have"
else
  bad "validate accepted a pipeline the target does not have"
fi
rm -f "${PCONFIG}.bad"
out=$($BIN validate -c "$PCONFIG" 2>&1 || true)
if grep -q "ingest pipeline e2e-tag-mysql exists" <<< "$out"; then
  ok "validate names the pipeline it found"
else
  bad "validate did not report the pipeline the target has"
fi
sync_spawn "$PCONFIG"
await_count e2e_mysql_pipe 1
# the field exists in no row: only the pipeline could have put it there
check "the load goes through the pipeline" "$(os_field e2e_mysql_pipe 1 tagged)" "yes"
my "INSERT INTO pipe_probe VALUES (2,'two');"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e_mysql_pipe 2)" = "200" ] && break
  sleep 1
done
check "and so does a streamed row" "$(os_field e2e_mysql_pipe 2 tagged)" "yes"
stop_sync

say "20. a table with no primary key syncs insert-only, under a content hash"
# The PostgreSQL suite's section 28 (#70) on the binlog path: the hash is
# minted in the engine from the raw row, so the load and the stream have to
# agree on it here too, a duplicate stays one document, and an UPDATE —
# which MySQL allows on a keyless table — halts by name.
stop_sync
ACONFIG=$(mktemp /tmp/pg2osync-mysql-append.XXXXXX)
ASID=990008
cat > "$ACONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $ASID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 20))"

[sync.events_log]
table = "sourcedb.events_log"
index = "e2e_mysql_append"
append_only = true
TOML
append_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS events_log;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_append?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$ACONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup' EXIT

my "DROP TABLE IF EXISTS events_log;"
my "CREATE TABLE events_log(\`at\` datetime, kind varchar(20), payload text);"
# the third row is the first one again, byte for byte: same hash, same document
my "INSERT INTO events_log VALUES ('2024-01-01 00:00:00','login','alice'), ('2024-01-01 00:00:01','logout','alice'), ('2024-01-01 00:00:00','login','alice');"
curl -s -XDELETE "$OS/e2e_mysql_append?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$ASID" > /dev/null
if $BIN validate -c "$ACONFIG" 2>&1 | grep "all checks passed" > /dev/null ; then
  ok "validate accepts a keyless table declared append_only"
else
  bad "validate refused an append_only table with no primary key"
fi
sync_spawn "$ACONFIG"
await_count e2e_mysql_append 2
check "the load files three rows as two documents: the duplicate is the same one" "$(os_count e2e_mysql_append)" "2"
my "INSERT INTO events_log VALUES ('2024-01-01 00:00:02','login','bob');"
await_count e2e_mysql_append 3
check "a streamed row is a new document" "$(os_count e2e_mysql_append)" "3"
# the same row again, then a fresh one to wait on: the stream hashes as the
# load did, so the count moves by one, not two
my "INSERT INTO events_log VALUES ('2024-01-01 00:00:02','login','bob');"
my "INSERT INTO events_log VALUES ('2024-01-01 00:00:03','logout','bob');"
await_count e2e_mysql_append 4
check "a streamed duplicate is the document it already is" "$(os_count e2e_mysql_append)" "4"
# Nothing can say which document a changed row is, so the pipeline halts by
# name rather than guess or skip. The log is cumulative across sections, so
# only a new line counts.
halts_before=$(grep -c "an UPDATE arrived on an append-only table" "$LOG" || true)
my "UPDATE events_log SET kind='x';"
for _ in $(seq 1 30); do
  [ "$(grep -c 'an UPDATE arrived on an append-only table' "$LOG" || true)" -gt "$halts_before" ] && break
  sleep 1
done
if [ "$(grep -c 'an UPDATE arrived on an append-only table' "$LOG" || true)" -gt "$halts_before" ]; then
  ok "an UPDATE on an append-only table halts the pipeline"
else
  bad "an UPDATE on an append-only table was not refused"
fi
stop_sync

say "21. a column routes a section's documents to one shard"
# The PostgreSQL suite's section 29 (#109) on the binlog path: routing is
# derived in the engine from the row, so a moved document has to be written
# under the new routing and removed under the old here too. Nothing to alter
# first — binlog_row_image=FULL is already a prerequisite of this source.
stop_sync
RTCONFIG=$(mktemp /tmp/pg2osync-mysql-routing.XXXXXX)
RTSID=990009
cat > "$RTCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $RTSID

[target]
url = "$OS"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 21))"

[sync.tenanted]
table = "sourcedb.tenanted"
index = "e2e_mysql_routing"
routing = "tenant"
TOML
routing_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS tenanted;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_routing?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$RTCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup' EXIT

my "DROP TABLE IF EXISTS tenanted;"
my "CREATE TABLE tenanted(id bigint primary key, tenant varchar(20), name varchar(20));"
my "INSERT INTO tenanted VALUES (1,'acme','first'),(2,'globex','second');"
curl -s -XDELETE "$OS/e2e_mysql_routing?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$RTSID" > /dev/null
# Three shards rather than the default one: on a single shard every document
# is reachable without its routing, and the assertions below would pass with
# no routing at all.
curl -s -XPUT "$OS/e2e_mysql_routing" -H 'Content-Type: application/json' \
  -d '{"settings":{"number_of_shards":3}}' > /dev/null
if $BIN validate -c "$RTCONFIG" 2>&1 | grep "all checks passed" > /dev/null ; then
  ok "validate accepts a routing column"
else
  bad "validate refused a routing column"
fi
sync_spawn "$RTCONFIG"
await_count e2e_mysql_routing 2
check "the load writes both rows" "$(os_count e2e_mysql_routing)" "2"
check "a document is found under its tenant's routing" "$(os_rstatus e2e_mysql_routing 1 acme)" "200"
check "and not without it" "$(os_status e2e_mysql_routing 1)" "404"

my "INSERT INTO tenanted VALUES (3,'acme','third');"
for _ in $(seq 1 30); do
  [ "$(os_rstatus e2e_mysql_routing 3 acme)" = "200" ] && break
  sleep 1
done
check "a streamed row lands under its tenant's routing" "$(os_rstatus e2e_mysql_routing 3 acme)" "200"

# the acceptance test: the value that decides the shard can change
my "UPDATE tenanted SET tenant='globex' WHERE id=1;"
for _ in $(seq 1 30); do
  [ "$(os_rstatus e2e_mysql_routing 1 globex)" = "200" ] && [ "$(os_rstatus e2e_mysql_routing 1 acme)" = "404" ] && break
  sleep 1
done
check "a moved document is found under its new routing" "$(os_rstatus e2e_mysql_routing 1 globex)" "200"
check "and is gone from the old one" "$(os_rstatus e2e_mysql_routing 1 acme)" "404"
refresh
check "one copy, not two" "$(os_count e2e_mysql_routing)" "3"

my "DELETE FROM tenanted WHERE id=3;"
for _ in $(seq 1 30); do
  [ "$(os_rstatus e2e_mysql_routing 3 acme)" = "404" ] && break
  sleep 1
done
check "a delete removes the document on the shard that holds it" "$(os_rstatus e2e_mysql_routing 3 acme)" "404"
stop_sync

say "22. a many-to-many relation embeds through its junction table"
# `through` (#141) on the binlog path: the aggregation gains one join and both
# the junction and the child are streamed. binlog_row_image = FULL is already a
# prerequisite, so a junction DELETE always carries the column that names the
# parent — the REPLICA IDENTITY caveat of the PostgreSQL suite does not arise.
stop_sync
TCONFIG=$(mktemp /tmp/pg2osync-mysql-through.XXXXXX)
TSID=990010
cat > "$TCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $TSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 22))"

[sync.books]
table = "sourcedb.books"
index = "e2e_mysql_through"

[[sync.books.children]]
table = "sourcedb.authors"
field = "authors"
through = "sourcedb.book_author"
foreign_key = "book_id"
through_key = "author_id"

# the same child table as its own index, so an embedded element can be compared
# against the very row it came from
[sync.authors]
table = "sourcedb.authors"
index = "e2e_mysql_through_author"
TOML
through_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS book_author; DROP TABLE IF EXISTS authors; DROP TABLE IF EXISTS books;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_through,e2e_mysql_through_author,e2e_mysql_through_capped?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$TCONFIG" "${TCONFIG}.capped"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup' EXIT

my "DROP TABLE IF EXISTS book_author; DROP TABLE IF EXISTS authors; DROP TABLE IF EXISTS books;"
my "CREATE TABLE books(id bigint PRIMARY KEY, title varchar(32));"
my "CREATE TABLE authors(id bigint PRIMARY KEY, name varchar(32));"
my "CREATE TABLE book_author(book_id bigint, author_id bigint,
                             PRIMARY KEY (book_id, author_id), INDEX(author_id));"
my "INSERT INTO books VALUES (1,'first'),(2,'second'),(3,'unwritten');"
my "INSERT INTO authors VALUES (7,'ada'),(8,'grace'),(9,'edsger');"
my "INSERT INTO book_author VALUES (1,7),(1,8),(2,7);"
curl -s -XDELETE "$OS/e2e_mysql_through,e2e_mysql_through_author?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$TSID" > /dev/null

vout=$($BIN validate -c "$TCONFIG" 2>&1 || true)
if grep -q "all checks passed" <<< "$vout"; then
  ok "validate accepts a many-to-many child"
else
  bad "validate refused a many-to-many child: $vout"
fi
if grep -q "child sourcedb.authors through sourcedb.book_author" <<< "$vout"; then
  ok "validate names the junction and both of its columns"
else
  bad "validate says nothing about the junction: $vout"
fi

sync_spawn "$TCONFIG"
await_count e2e_mysql_through 3
check "the load embeds both authors of a book" "$(os_len e2e_mysql_through 1 authors)" "2"
check "a book nobody wrote gets an empty array" "$(os_len e2e_mysql_through 3 authors)" "0"
check "and has the field at all" "$(os_has e2e_mysql_through 3 authors)" "True"
# the point of aggregating in Rust: the element is the row, byte for byte
await_count e2e_mysql_through_author 3
in_array=$(curl -s "$OS/e2e_mysql_through/_doc/2" \
  | jqf "[a for a in ((d.get('_source') or {}).get('authors') or []) if a.get('id')==7]")
as_doc=$(curl -s "$OS/e2e_mysql_through_author/_doc/7" | jqf "[d.get('_source') or {}]")
if [ "$in_array" = "$as_doc" ]; then
  ok "an embedded child is the same JSON as the row itself ($in_array)"
else
  bad "an embedded child differs from the row itself (array $in_array, doc $as_doc)"
fi

my "INSERT INTO book_author VALUES (2,9);"
await_len e2e_mysql_through 2 authors 2
check "a junction INSERT adds the author to the book" "$(os_len e2e_mysql_through 2 authors)" "2"
my "DELETE FROM book_author WHERE book_id=2 AND author_id=9;"
await_len e2e_mysql_through 2 authors 1
check "a junction DELETE takes them away again" "$(os_len e2e_mysql_through 2 authors)" "1"

# a changed CHILD row names no parent at all: the junction is asked which
# parents it belongs to, and every one of them is rewritten
my "UPDATE authors SET name='ada lovelace' WHERE id=7;"
await_jq e2e_mysql_through 1 "sorted(a['name'] for a in d['_source']['authors'])[0]" "ada lovelace"
await_jq e2e_mysql_through 2 "d['_source']['authors'][0]['name']" "ada lovelace"
check "a renamed author reaches their first book" \
  "$(curl -s "$OS/e2e_mysql_through/_doc/1" | jqf "sorted(a['name'] for a in d['_source']['authors'])[0]")" \
  "ada lovelace"
check "and their second one" \
  "$(curl -s "$OS/e2e_mysql_through/_doc/2" | jqf "d['_source']['authors'][0]['name']")" "ada lovelace"

# many junction rows in one statement: one document, the whole collection
my "INSERT INTO authors SELECT 100 + seq, CONCAT('writer ', seq) FROM
      (SELECT 1 seq UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 UNION SELECT 5
       UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9
       UNION SELECT 10) t;"
my "INSERT INTO book_author SELECT 3, id FROM authors WHERE id > 100;"
await_len e2e_mysql_through 3 authors 10
check "one statement of 10 junction rows lands whole" "$(os_len e2e_mysql_through 3 authors)" "10"
stop_sync

# max_rows caps a many-to-many collection the way it caps any other, and the
# rows kept are the lowest-keyed ones
cat > "${TCONFIG}.capped" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $TSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 22))"

[sync.books]
table = "sourcedb.books"
index = "e2e_mysql_through_capped"

[[sync.books.children]]
table = "sourcedb.authors"
field = "authors"
through = "sourcedb.book_author"
foreign_key = "book_id"
through_key = "author_id"
max_rows = 2
TOML
curl -s -XDELETE "$OS/e2e_mysql_through_capped?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$TSID" > /dev/null
sync_spawn "${TCONFIG}.capped"
await_count e2e_mysql_through_capped 3
check "a capped collection embeds max_rows of them" "$(os_len e2e_mysql_through_capped 3 authors)" "2"
check "and says it is not the whole collection" \
  "$(os_field e2e_mysql_through_capped 3 authors_truncated)" "True"
check "naming how many there are" "$(os_field e2e_mysql_through_capped 3 authors_total)" "10"
check "the rows kept are the lowest-keyed ones" \
  "$(curl -s "$OS/e2e_mysql_through_capped/_doc/3" | jqf "[a['id'] for a in d['_source']['authors']]")" \
  "[101, 102]"
check "an uncapped book says nothing extra" \
  "$(os_has e2e_mysql_through_capped 1 authors_truncated)" "False"
stop_sync

say "23. a keyed pseudonym over the binlog"
# The engine is source-agnostic and the op lives there, so this only has to
# show the binlog path reaching it: equal values, equal tokens (#143).
PSCONFIG=$(mktemp /tmp/pg2osync-mysql-pseudonym.XXXXXX)
PSSID=$((RANDOM + 6600))
export PG2OSYNC_E2E_PSEUDONYM_KEY=$(python3 -c "print('cd' * 64)")
cat > "$PSCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $PSSID

[target]
url = "$OS"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 23))"

[sync.people]
table = "sourcedb.pseudo_people"
index = "e2e_mysql_pseudo"

[sync.people.transform]
email = { op = "pseudonym", key_env = "PG2OSYNC_E2E_PSEUDONYM_KEY" }
TOML
pseudo_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS pseudo_people;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_pseudo?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$PSCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup' EXIT

my "DROP TABLE IF EXISTS pseudo_people;"
my "CREATE TABLE pseudo_people(id bigint primary key, email varchar(64));"
my "INSERT INTO pseudo_people VALUES (1,'alice@example.com'),(2,'alice@example.com'),(3,'bob@example.com');"
curl -s -XDELETE "$OS/e2e_mysql_pseudo?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$PSSID" > /dev/null

sync_spawn "$PSCONFIG"
await_count e2e_mysql_pseudo 3
one=$(os_field e2e_mysql_pseudo 1 email)
check "two rows sharing an address share a token" "$one" "$(os_field e2e_mysql_pseudo 2 email)"
case "$one" in
  *@*) bad "the token is the plaintext ($one)" ;;
  *) ok "the token is not the address ($one)" ;;
esac
stop_sync
unset PG2OSYNC_E2E_PSEUDONYM_KEY

say "24. SIGHUP re-reads the configuration without a restart"
# The PostgreSQL suite's section 35 (#145) on the binlog path: the reload is
# source-agnostic — the settings live in the engine and the refusals in the
# classifier — so what this proves is that the same signal reaches the same
# places while a binlog stream is open. A changed batch_size moves the batch
# boundary without a reconnect, an identity change is refused by name, and a
# file that does not parse leaves the process running.
RLCONFIG=$(mktemp /tmp/pg2osync-mysql-reload.XXXXXX)
RLSID=990011
RLLOG=/tmp/pg2osync-mysql-e2e-reload-$TAG.log
: > "$RLLOG"
rl_metric() { curl -s 127.0.0.1:$((PORT_BASE + 24))/metrics | awk -v pat="$1" '!/^#/ && $0 ~ pat && !found { print $2; found=1 }'; }
rl_write_config() {
  cat > "$RLCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $RLSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 24))"

[engine]
batch_size = $1
checkpoint_interval_ms = 200

[sync.reload]
table = "sourcedb.reload_probe"
index = "e2e_mysql_reload"
$2
TOML
}
rl_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS reload_probe;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_reload?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$RLCONFIG" "$RLLOG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup' EXIT

my "DROP TABLE IF EXISTS reload_probe;"
my "CREATE TABLE reload_probe(id bigint primary key, v varchar(40));"
my "INSERT INTO reload_probe VALUES (1,'seed');"
curl -s -XDELETE "$OS/e2e_mysql_reload?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$RLSID" > /dev/null
rl_write_config 500 ""

sync_spawn "$RLCONFIG" "$RLLOG"
RLPID=$SYNC_PID
await_count e2e_mysql_reload 1
check "the pipeline is up on the batch_size it started with" "$(os_count e2e_mysql_reload)" "1"
batches_before=$(rl_metric '^pg2osync_batches_flushed\{')
reconnects_before=$(rl_metric '^pg2osync_reconnects_total\{')

# One transaction of 200 rows: no commit boundary cuts it, so the only thing
# that can split it into batches is the size the engine is reading now.
rl_write_config 5 ""
kill -HUP "$RLPID"
for _ in $(seq 1 30); do
  grep -q "applied: batch_size=5" "$RLLOG" && break
  sleep 1
done
if grep -q "applied: batch_size=5" "$RLLOG"; then
  ok "SIGHUP applied the new batch_size and said so"
else
  bad "the reload did not apply: $(grep -i reload "$RLLOG" | tail -3)"
fi
check "the process is the same process" "$(kill -0 "$RLPID" 2> /dev/null && echo alive)" "alive"

# The engine copies the settings at the top of a batch turn, so a turn that was
# already waiting when the HUP landed still runs on the old size — one turn of
# lag, the documented cost. A sentinel row spends that turn, so the big
# transaction below is guaranteed to meet the reloaded size.
my "INSERT INTO reload_probe VALUES (999, 'sentinel');"
await_count e2e_mysql_reload 2
check "the sentinel row went through on the old turn" "$(os_count e2e_mysql_reload)" "2"
batches_before=$(rl_metric '^pg2osync_batches_flushed\{')

# one statement, so the binlog carries one transaction of two hundred rows
rows=$(python3 -c "print(','.join(\"(%d,'v%d')\" % (n, n) for n in range(1000, 1200)))")
my "INSERT INTO reload_probe VALUES $rows;"
await_count e2e_mysql_reload 201
check "every row of the transaction is indexed" "$(os_count e2e_mysql_reload)" "202"
batches_after=$(rl_metric '^pg2osync_batches_flushed\{')
grew=$((batches_after - batches_before))
# 200 rows at 5 a batch is around forty requests; at 500 it would have been one
if [ "$grew" -ge 20 ]; then
  ok "the reloaded batch_size cut the transaction into $grew batches, not one"
else
  bad "the batch boundary did not move: $grew batches for 200 rows"
fi
check "and nothing reconnected to do it" "$(rl_metric '^pg2osync_reconnects_total\{')" "$reconnects_before"
check "the reload is counted as applied" \
  "$(rl_metric '^pg2osync_config_reloads_total\{source="[^"]*",result="applied"\}')" "1"

# An identity change is refused in place: the section keeps running as it was,
# because every document already written is filed the old way.
rl_write_config 5 'id = "reload-{id}"'
kill -HUP "$RLPID"
for _ in $(seq 1 30); do
  grep -q "id changed from None" "$RLLOG" && break
  sleep 1
done
if grep -qF '[sync.reload] id changed from None to Some("reload-{id}")' "$RLLOG" \
  && grep -qF "pg2osync reindex --table sourcedb.reload_probe" "$RLLOG"; then
  ok "an identity change is refused by name, pointing at the rebuild"
else
  bad "the identity change was not refused clearly: $(grep -i 'id changed' "$RLLOG" | tail -1)"
fi
check "and it is counted as refused" \
  "$(rl_metric '^pg2osync_config_reloads_total\{source="[^"]*",result="refused"\}')" "1"

my "INSERT INTO reload_probe VALUES (2001,'after-the-refusal');"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e_mysql_reload 2001)" = "200" ] && break
  sleep 1
done
check "the section is still filing rows under the id it was running with" \
  "$(os_field e2e_mysql_reload 2001 v)" "after-the-refusal"
check "so the refused template was never used" "$(os_status e2e_mysql_reload 'reload-2001')" "404"

# A file that does not parse changes nothing, and above all does not stop the
# process: a config pushed by a deployment tool must not be able to take a
# pipeline down.
printf '[source]\nthis is not toml' > "$RLCONFIG"
kill -HUP "$RLPID"
for _ in $(seq 1 30); do
  grep -q "was not reloaded and nothing changed" "$RLLOG" && break
  sleep 1
done
if grep -q "was not reloaded and nothing changed" "$RLLOG"; then
  ok "a file that does not parse is reported and applied to nothing"
else
  bad "a broken file was not reported: $(grep -i reload "$RLLOG" | tail -3)"
fi
check "the process is still alive" "$(kill -0 "$RLPID" 2> /dev/null && echo alive)" "alive"
check "and the broken read is counted as invalid" \
  "$(rl_metric '^pg2osync_config_reloads_total\{source="[^"]*",result="invalid"\}')" "1"

my "INSERT INTO reload_probe VALUES (2002,'still-streaming');"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_status e2e_mysql_reload 2002)" = "200" ] && break
  sleep 1
done
check "the stream is still advancing after the bad file" \
  "$(os_field e2e_mysql_reload 2002 v)" "still-streaming"
stop_sync

say "25. a count from a child table, kept live"
# The PostgreSQL suite's section 37 (#179) on the binlog path. The aggregate is
# one more shape of child, so what this proves is that the binlog side names the
# same parents: a child change moves the number without the parent changing, a
# row crossing the `where` boundary is counted or not, and a row moved to
# another parent is counted where it now belongs — the before-image the binlog
# always carries being what says where it was.
AGCONFIG=$(mktemp /tmp/pg2osync-mysql-agg.XXXXXX)
AGSID=$((RANDOM + 7700))
cat > "$AGCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $AGSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 25))"

[sync.contacts]
table = "sourcedb.agg_contact"
index = "e2e_mysql_agg"

[[sync.contacts.aggregates]]
field = "open_deals"
table = "sourcedb.agg_deal"
foreign_key = "contact_id"
op = "count"
where = "status_type = 1"
TOML
agg_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS agg_deal, agg_contact;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_agg?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$AGCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup' EXIT

my "DROP TABLE IF EXISTS agg_deal, agg_contact;"
my "CREATE TABLE agg_contact(id bigint primary key, name varchar(40));"
my "CREATE TABLE agg_deal(id bigint primary key, contact_id bigint, status_type int, INDEX(contact_id));"
my "INSERT INTO agg_contact VALUES (1,'acme'),(2,'globex'),(3,'initech');"
# contact 1 has two open deals and one the filter leaves out, contact 2 one
# closed deal, contact 3 nothing at all
my "INSERT INTO agg_deal VALUES (1,1,1),(2,1,1),(3,1,2),(4,2,2);"
curl -s -XDELETE "$OS/e2e_mysql_agg?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$AGSID" > /dev/null

# captured first: a `grep -q` that matches mid-output closes the pipe, and under
# pipefail the signalled validate would fail the whole test
out=$($BIN validate -c "$AGCONFIG" 2>&1 || true)
if grep -q "aggregate open_deals counts sourcedb.agg_deal" <<< "$out"; then
  ok "validate runs the aggregate against the table"
else
  bad "validate did not report the aggregate it checked: $out"
fi

sync_spawn "$AGCONFIG"
await_count e2e_mysql_agg 3
check "the load counts what the filter matches" "$(os_field e2e_mysql_agg 1 open_deals)" "2"
check "a parent whose rows the filter leaves out counts none" \
  "$(os_field e2e_mysql_agg 2 open_deals)" "0"
check "and a parent with no rows at all still carries the field" \
  "$(os_field e2e_mysql_agg 3 open_deals)" "0"

# every assertion below changes only the child table: the parent row is never
# touched, and the number still moves
my "INSERT INTO agg_deal VALUES (5,2,1);"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_field e2e_mysql_agg 2 open_deals)" = "1" ] && break
  sleep 1
done
check "an inserted child row bumps the parent's count" "$(os_field e2e_mysql_agg 2 open_deals)" "1"

my "DELETE FROM agg_deal WHERE id = 1;"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_field e2e_mysql_agg 1 open_deals)" = "1" ] && break
  sleep 1
done
check "a deleted child row drops it" "$(os_field e2e_mysql_agg 1 open_deals)" "1"

# the row was always there; it only just started matching `where`
my "UPDATE agg_deal SET status_type = 1 WHERE id = 3;"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_field e2e_mysql_agg 1 open_deals)" = "2" ] && break
  sleep 1
done
check "a row crossing into the filter is counted" "$(os_field e2e_mysql_agg 1 open_deals)" "2"
my "UPDATE agg_deal SET status_type = 2 WHERE id = 3;"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_field e2e_mysql_agg 1 open_deals)" = "1" ] && break
  sleep 1
done
check "and one crossing back out is not" "$(os_field e2e_mysql_agg 1 open_deals)" "1"

# the acceptance test: the parent it left is as wrong as the one it joined
my "UPDATE agg_deal SET contact_id = 3 WHERE id = 5;"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_field e2e_mysql_agg 3 open_deals)" = "1" ] && [ "$(os_field e2e_mysql_agg 2 open_deals)" = "0" ] && break
  sleep 1
done
check "a row moved to another parent counts there" "$(os_field e2e_mysql_agg 3 open_deals)" "1"
check "and no longer where it was" "$(os_field e2e_mysql_agg 2 open_deals)" "0"
stop_sync

say "26. a delimited column fanned out, each element its own join parent"
# The PostgreSQL suite's section 38 (#180) on the binlog path: `by` cuts a
# varchar into elements and `parent = "{element}"` files each of them under the
# note it names, so a member dropped from the list has to lose its document
# here too. binlog_row_image = FULL already gives the diff the old row.
stop_sync
ELCONFIG=$(mktemp /tmp/pg2osync-mysql-element.XXXXXX)
ELMAPPING=$(dirname "$ELCONFIG")/pg2osync-mysql-element-mapping-$TAG.json
ELSID=990012
cat > "$ELCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $ELSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[api]
enabled = true
bind = "127.0.0.1:$((PORT_BASE + 32))"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 26))"

[sync.enote]
table = "sourcedb.enotes"
index = "e2e_mysql_element"
id = "note-{id}"
mapping_file = "pg2osync-mysql-element-mapping-$TAG.json"

[sync.enote.join]
field = "relation"
name = "note"

[sync.elink]
table = "sourcedb.elinks"
index = "e2e_mysql_element"
id = "link-{id}"

[sync.elink.fan_out]
field = "member_ids"
by = ","
id = "link-{id}-{member_ids}"

[sync.elink.join]
field = "relation"
name = "member"
parent = "{element}"
TOML
# three shards, so a routed read proves the routing; see section 21
cat > "$ELMAPPING" <<'JSON'
{"settings":{"number_of_shards":3},"mappings":{"properties":{"relation":{"type":"join","relations":{"note":["member"]}}}}}
JSON
element_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS elinks, enotes;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_element?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$ELCONFIG" "$ELMAPPING"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup' EXIT

my "DROP TABLE IF EXISTS elinks, enotes;"
my "CREATE TABLE enotes(id bigint primary key, title varchar(40));"
my "CREATE TABLE elinks(id bigint primary key, member_ids varchar(80));"
my "INSERT INTO enotes VALUES (1,'first'),(2,'second'),(3,'third');"
# spaces on purpose: fan-out trims each piece
my "INSERT INTO elinks VALUES (9,'1, 2');"
curl -s -XDELETE "$OS/e2e_mysql_element?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$ELSID" > /dev/null
if $BIN validate -c "$ELCONFIG" 2>&1 | grep "all checks passed" > /dev/null ; then
  ok "validate accepts a fanned section whose elements are the parents"
else
  bad "validate refused the element-parent pair"
fi
sync_spawn "$ELCONFIG"
await_count e2e_mysql_element 5
check "the load writes three notes and one document per member" "$(os_count e2e_mysql_element)" "5"
check "an element document is found under the note it names" "$(os_rstatus e2e_mysql_element link-9-1 note-1)" "200"
check "the element is the trimmed piece, and it names its own parent" \
  "$(curl -s "$OS/e2e_mysql_element/_doc/link-9-2?routing=note-2" \
      | jqf "d['_source']['member_ids'] + ' ' + d['_source']['relation']['parent']")" \
  "2 note-2"

# the acceptance test: the list shrinks and exactly that document goes
my "UPDATE elinks SET member_ids='1,3' WHERE id=9;"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_rstatus e2e_mysql_element link-9-3 note-3)" = "200" ] && break
  sleep 1
done
check "a member added to the list gains a document" "$(os_rstatus e2e_mysql_element link-9-3 note-3)" "200"
synced
check "the member dropped from the list loses its document" "$(os_rstatus e2e_mysql_element link-9-2 note-2)" "404"
check "and the member that stayed is untouched" "$(os_rstatus e2e_mysql_element link-9-1 note-1)" "200"
refresh
check "one document per member, and no orphan" "$(os_count e2e_mysql_element)" "5"
stop_sync

say "27. a one-to-one child flattened onto the parent document"
# The PostgreSQL suite's section 39 (#181) on the binlog path: the element is
# lifted onto the parent instead of nested, and the lifted field has to stay
# live through a change to the child alone and through its deletion.
stop_sync
FLCONFIG=$(mktemp /tmp/pg2osync-mysql-flatten.XXXXXX)
FLSID=990017
cat > "$FLCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $FLSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 27))"

[sync.contacts]
table = "sourcedb.flat_contact"
index = "e2e_mysql_flat"

[[sync.contacts.children]]
table = "sourcedb.flat_company"
field = "company"
foreign_key = "contact_id"
single = true
flatten = true
columns = ["customer_name"]

[sync.contacts.children.fields]
customer_name = "company_name"
TOML
flatten_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS flat_company, flat_contact;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_flat?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$FLCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup; flatten_cleanup' EXIT

my "DROP TABLE IF EXISTS flat_company, flat_contact;"
my "CREATE TABLE flat_contact(id bigint primary key, name varchar(40));"
my "CREATE TABLE flat_company(id bigint primary key, contact_id bigint, customer_name varchar(40), INDEX(contact_id));"
my "INSERT INTO flat_contact VALUES (1,'ada'),(2,'grace');"
# contact 2 has no company at all: nothing is lifted onto it
my "INSERT INTO flat_company VALUES (100,1,'acme');"
curl -s -XDELETE "$OS/e2e_mysql_flat?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$FLSID" > /dev/null

# captured first: a refusal exits non-zero, which under pipefail would hide a
# grep that matched
sed '/^single = true$/d' "$FLCONFIG" > "${FLCONFIG}.bad"
out=$($BIN validate -c "${FLCONFIG}.bad" 2>&1 || true)
if grep -q "flatten needs single = true" <<< "$out"; then
  ok "validate refuses flatten on a relation nothing declares one-to-one"
else
  bad "validate accepted flatten without single: $out"
fi
rm -f "${FLCONFIG}.bad"

sync_spawn "$FLCONFIG"
await_count e2e_mysql_flat 2
check "the load lifts the child column under its new name" \
  "$(os_field e2e_mysql_flat 1 company_name)" "acme"
check "the field the child would have nested under is absent" \
  "$(os_has e2e_mysql_flat 1 company)" "False"
check "a parent with no child row carries none of it" \
  "$(os_has e2e_mysql_flat 2 company_name)" "False"

# the acceptance test: the parent row is never touched, and the flat field moves
my "UPDATE flat_company SET customer_name = 'acme-renamed' WHERE id = 100;"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_field e2e_mysql_flat 1 company_name)" = "acme-renamed" ] && break
  sleep 1
done
check "a change to the child alone moves the parent's flat field" \
  "$(os_field e2e_mysql_flat 1 company_name)" "acme-renamed"

my "DELETE FROM flat_company WHERE id = 100;"
for _ in $(seq 1 30); do
  refresh
  [ "$(os_has e2e_mysql_flat 1 company_name)" = "False" ] && break
  sleep 1
done
check "the deleted child row takes the lifted field with it" \
  "$(os_has e2e_mysql_flat 1 company_name)" "False"
check "and the parent document is still there" "$(os_field e2e_mysql_flat 1 name)" "ada"
stop_sync

say "28. a table joins and leaves the pipeline on SIGHUP"
# The PostgreSQL suite's section 40 (#170) on the binlog path. There is no
# publication to join here, so what admits a table is the filter the reload
# swaps — and the ordering claim is the same one either way: a row written
# while the reload is running is in no log anybody would read again unless the
# filter is swapped before the load reads its first chunk. A tight insert loop
# runs across the whole window and the index is compared with the table.
ADCONFIG=$(mktemp /tmp/pg2osync-mysql-addtable.XXXXXX)
ADSID=990013
ADLOG=/tmp/pg2osync-mysql-e2e-addtable-$TAG.log
: > "$ADLOG"
ad_metric() { curl -s 127.0.0.1:$((PORT_BASE + 28))/metrics | awk -v pat="$1" '!/^#/ && $0 ~ pat && !found { print $2; found=1 }'; }
ad_write_config() {
  cat > "$ADCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $ADSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 28))"

[engine]
checkpoint_interval_ms = 200

[sync.anchor]
table = "sourcedb.add_anchor"
index = "e2e_mysql_add_anchor"
$1
TOML
}
add_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS add_anchor, add_late, add_lines;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_add_anchor,e2e_mysql_add_late?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$ADCONFIG" "$ADLOG" "/tmp/pg2osync-mysql-addstop-$TAG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup; flatten_cleanup; add_cleanup' EXIT

my "DROP TABLE IF EXISTS add_anchor, add_late, add_lines;" > /dev/null 2>&1
my "CREATE TABLE add_anchor(id BIGINT PRIMARY KEY, v VARCHAR(64));" > /dev/null
my "CREATE TABLE add_late(id BIGINT PRIMARY KEY, v VARCHAR(64));" > /dev/null
my "CREATE TABLE add_lines(id BIGINT PRIMARY KEY, late_id BIGINT);" > /dev/null
my "INSERT INTO add_anchor VALUES (1,'anchor');" > /dev/null
my "INSERT INTO add_late SELECT seq, CONCAT('before-', seq) FROM (WITH RECURSIVE s(seq) AS (SELECT 1 UNION ALL SELECT seq+1 FROM s WHERE seq < 500) SELECT seq FROM s) g;" > /dev/null
curl -s -XDELETE "$OS/e2e_mysql_add_anchor,e2e_mysql_add_late?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$ADSID" > /dev/null
# a finished load record from a previous run would skip the read this
# section is about
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-mysql-${ADSID}-sourcedb_add_late" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-mysql-${ADSID}-sourcedb_add_anchor" > /dev/null

ad_write_config ""
sync_spawn "$ADCONFIG" "$ADLOG"
ADPID=$SYNC_PID
await_count e2e_mysql_add_anchor 1
check "the pipeline is streaming one table" "$(os_count e2e_mysql_add_anchor)" "1"
ad_reconnects_before=$(ad_metric '^pg2osync_reconnects_total\{')

# The ordering proof: writes run continuously from before the SIGHUP until
# after the load has finished, so some of them land in every phase there is.
rm -f "/tmp/pg2osync-mysql-addstop-$TAG"
ad_before=$(my "SELECT count(*) FROM add_late;")
( id=100000
  while [ ! -f "/tmp/pg2osync-mysql-addstop-$TAG" ]; do
    my "INSERT INTO add_late VALUES ($id, 'during-$id');" > /dev/null 2>&1
    id=$((id + 1))
  done ) &
AD_WRITER=$!
wait_until 30 "add_late writer started" my_count_gt add_late "$ad_before" || true

ad_write_config '
[sync.late]
table = "sourcedb.add_late"
index = "e2e_mysql_add_late"'
kill -HUP "$ADPID"
for _ in $(seq 1 120); do
  grep -q "sourcedb.add_late is synced" "$ADLOG" && break
  sleep 1
done
if grep -q "sourcedb.add_late is synced" "$ADLOG"; then
  ok "the reload read the added table beside the stream and said so"
else
  bad "the table never joined: $(grep -i 'sync.late' "$ADLOG" | tail -3)"
fi
# keep writing past the load, so the stream half is exercised too
ad_at_sync=$(my "SELECT count(*) FROM add_late;")
wait_until 30 "add_late writer past load" my_count_gt add_late "$ad_at_sync" || true
touch "/tmp/pg2osync-mysql-addstop-$TAG"
wait "$AD_WRITER" 2> /dev/null || true

check "the process is the same process" "$(kill -0 "$ADPID" 2> /dev/null && echo alive)" "alive"
check "and nothing reconnected to do it" \
  "$(ad_metric '^pg2osync_reconnects_total\{')" "$ad_reconnects_before"
check "the reload is counted as applied" \
  "$(ad_metric '^pg2osync_config_reloads_total\{source="[^"]*",result="applied"\}')" "1"

ad_rows=$(my "SELECT count(*) FROM add_late;")
await_count e2e_mysql_add_late "$ad_rows"
check "the rows that were already there arrived" "$(os_field e2e_mysql_add_late 1 v)" "before-1"
# the assertion the whole section exists for
check "and so did every row written while the reload was running" \
  "$(os_count e2e_mysql_add_late)" "$ad_rows"

my "UPDATE add_late SET v = 'streamed' WHERE id = 1;" > /dev/null
for _ in $(seq 1 60); do
  refresh
  [ "$(os_field e2e_mysql_add_late 1 v)" = "streamed" ] && break
  sleep 1
done
check "the added table is streaming, not just loaded" \
  "$(os_field e2e_mysql_add_late 1 v)" "streamed"

# Removing it stops the routing and leaves the index exactly as it is.
ad_write_config ""
kill -HUP "$ADPID"
for _ in $(seq 1 60); do
  grep -q "sourcedb.add_late is no longer synced" "$ADLOG" && break
  sleep 1
done
if grep -qF 'index "e2e_mysql_add_late" is left exactly as it is' "$ADLOG"; then
  ok "the removal names the index it is leaving behind"
else
  bad "the removal did not say what happens to the index: $(grep -i 'no longer synced' "$ADLOG" | tail -2)"
fi
# Written first, so a row of the anchor table arriving is proof the stream got
# this far: a straggler is then absent because it was dropped, not because
# nothing has been read yet.
my "INSERT INTO add_late VALUES (900001,'after-the-removal');" > /dev/null
my "INSERT INTO add_anchor VALUES (2,'still-streaming');" > /dev/null
await_count e2e_mysql_add_anchor 2
check "the anchor table is still streaming" "$(os_count e2e_mysql_add_anchor)" "2"
check "a row written after the removal is not indexed" \
  "$(os_status e2e_mysql_add_late 900001)" "404"
check "its index is left exactly as it was" "$(os_status e2e_mysql_add_late 1)" "200"

# A section whose shape the stream was built with is still a restart.
ad_write_config '
[sync.withkids]
table = "sourcedb.add_late"
index = "e2e_mysql_add_late"

[[sync.withkids.children]]
table = "sourcedb.add_lines"
field = "lines"
foreign_key = "late_id"'
kill -HUP "$ADPID"
for _ in $(seq 1 30); do
  grep -q "Add it and restart" "$ADLOG" && break
  sleep 1
done
if grep -qF "Add it and restart" "$ADLOG"; then
  ok "a new section declaring children is refused with the restart it needs"
else
  bad "the unswappable section was not refused: $(grep -i 'sync.withkids' "$ADLOG" | tail -2)"
fi
check "and it is counted as refused" \
  "$(ad_metric '^pg2osync_config_reloads_total\{source="[^"]*",result="refused"\}')" "1"
check "the process survived that too" "$(kill -0 "$ADPID" 2> /dev/null && echo alive)" "alive"
stop_sync

say "29. an upgrade from 1.x keeps the version generation 1.x had opened"
# A 1.x pipeline that had failed over left versions this far up in the target.
# Its checkpoint is not resumed from, but loading under base 0 would have every
# write refused as older than what is indexed, and the index would go stale
# without an error.
LEGACY_BASE=$((1 << 45))
my "TRUNCATE shop_users;"
my "INSERT INTO shop_users (id,name,email) VALUES (1,'upgraded','u@test.io');"
curl -s -XDELETE "$OS/e2e_mysql_users?ignore_unavailable=true" > /dev/null
# the document 1.5.2 kept for this stream, in its own layout: a numeric token
# and the base riding in the position text
curl -s -XPUT "$OS/.pg2osync_meta/_doc/mysql-990001?refresh=true" \
  -H 'Content-Type: application/json' -d "{
    \"source\": \"mysql\", \"stream\": \"990001\", \"slot_name\": \"990001\",
    \"publication\": \"\", \"position\": \"binlog.000001:4;base=$LEGACY_BASE\",
    \"token\": $((LEGACY_BASE + (1 << 32) + 4)), \"instance_id\": \"\",
    \"updated_at_epoch\": 1700000000, \"schema_version\": 2}" > /dev/null
start_sync
await_count e2e_mysql_users 1
loaded=$(curl -s "$OS/e2e_mysql_users/_doc/1" | jqf "d.get('_version', 0)")
if [ "$loaded" -gt "$LEGACY_BASE" ]; then
  ok "the load versions above the 1.x generation ($loaded)"
else
  bad "the load versioned below the 1.x generation ($loaded, base $LEGACY_BASE)"
fi
upgraded=$(curl -s "$OS/.pg2osync_meta/_doc/mysql-990001" | jqf "d['_source'].get('position', '')")
case "$upgraded" in
  *";base=$LEGACY_BASE"*) ok "the first current checkpoint carries the generation on" ;;
  *) bad "the first current checkpoint dropped the generation ($upgraded)" ;;
esac
check "and replaced the 1.x layout" \
  "$(curl -s "$OS/.pg2osync_meta/_doc/mysql-990001" | jqf "d['_source'].get('schema_version')")" "3"
my "UPDATE shop_users SET name='streamed-after-upgrade' WHERE id=1;"
synced
check "a streamed change lands over the loaded document" \
  "$(os_field e2e_mysql_users 1 name)" "streamed-after-upgrade"
stop_sync

say "30. a re-snapshot before the first run after an upgrade waits for that run"
# Run before any v3 pipeline has started, the re-snapshot finds only the 1.x
# checkpoint, and the generation carried over from it is settled against where
# the server is when it is asked. Settled here, it could differ from the one the
# run settles next, and the target would refuse the stream's changes to every
# document written under the higher one.
LEGACY_VERSION=$((LEGACY_BASE + (1 << 32) + 4))
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-990001?refresh=true" > /dev/null
curl -s -XPUT "$OS/.pg2osync_meta/_doc/mysql-990001?refresh=true" \
  -H 'Content-Type: application/json' -d "{
    \"source\": \"mysql\", \"stream\": \"990001\", \"slot_name\": \"990001\",
    \"publication\": \"\", \"position\": \"binlog.000001:4;base=$LEGACY_BASE\",
    \"token\": $LEGACY_VERSION, \"instance_id\": \"\",
    \"updated_at_epoch\": 1700000000, \"schema_version\": 2}" > /dev/null
# What 1.x had indexed, at the version 1.x gave it: far above anything base 0
# reaches, and below what the carried-over generation writes. Section 29 left
# the document higher than that, so it starts over from an empty index.
curl -s -XDELETE "$OS/e2e_mysql_users?ignore_unavailable=true" > /dev/null
curl -s -XPUT "$OS/e2e_mysql_users/_doc/1?version=$LEGACY_VERSION&version_type=external&refresh=true" \
  -H 'Content-Type: application/json' -d '{"id":1,"name":"indexed-by-1x"}' > /dev/null
check "1.x's document is in place" "$(os_field e2e_mysql_users 1 name)" "indexed-by-1x"
my "UPDATE shop_users SET name='loaded-after-upgrade' WHERE id=1;"
if resnapshot_refusal=$($BIN resnapshot -c "$CONFIG" --table sourcedb.shop_users 2>&1); then
  bad "a re-snapshot with only the 1.x checkpoint was accepted"
else
  ok "a re-snapshot with only the 1.x checkpoint is refused"
fi
echo "$resnapshot_refusal" >> "$LOG"
if grep -qF 'start `pg2osync run` first' <<< "$resnapshot_refusal"; then
  ok "and the refusal says to start the pipeline first"
else
  bad "the refusal does not say to start the pipeline first"
fi
if grep -q "re-reading" <<< "$resnapshot_refusal"; then
  bad "the refused re-snapshot still announced a re-read"
else
  ok "and it announced no re-read before refusing"
fi
check "it wrote nothing" "$(os_field e2e_mysql_users 1 name)" "indexed-by-1x"
# A rebuild reads through the same load, so it waits for the same run; it has
# to say so before it creates its fresh index, or every retry leaves an empty
# one behind.
refusal=$($BIN reindex -c "$CONFIG" --table sourcedb.shop_users --alias e2e_mysql_users_live 2>&1 || true)
echo "$refusal" >> "$LOG"
if echo "$refusal" | grep -F 'start `pg2osync run` first' > /dev/null ; then
  ok "a rebuild with only the 1.x checkpoint is refused the same way"
else
  bad "a rebuild with only the 1.x checkpoint was not refused ($refusal)"
fi
check "and it created no index to fill" \
  "$(curl -s "$OS/_cat/indices/e2e_mysql_users-*?h=index" | wc -l | tr -d ' ')" "0"
check "and left the 1.x checkpoint alone" \
  "$(curl -s "$OS/.pg2osync_meta/_doc/mysql-990001" | jqf "d['_source'].get('schema_version')")" "2"
start_sync
for _ in $(seq 1 60); do
  [ "$(os_field e2e_mysql_users 1 name)" = "loaded-after-upgrade" ] && break
  sleep 0.5
done
check "the run's initial load read the table instead" \
  "$(os_field e2e_mysql_users 1 name)" "loaded-after-upgrade"
stop_sync
# Once the run has written its checkpoint the generation is settled, and a
# re-snapshot versions in it.
my "UPDATE shop_users SET name='resnapshotted-after-upgrade' WHERE id=1;"
$BIN resnapshot -c "$CONFIG" --table sourcedb.shop_users >> "$LOG" 2>&1
refresh
check "the re-snapshot replaced what 1.x had indexed" \
  "$(os_field e2e_mysql_users 1 name)" "resnapshotted-after-upgrade"
resnapshotted=$(curl -s "$OS/e2e_mysql_users/_doc/1" | jqf "d.get('_version', 0)")
if [ "$resnapshotted" -gt "$LEGACY_VERSION" ]; then
  ok "it versioned above the 1.x generation ($resnapshotted)"
else
  bad "it versioned below the 1.x generation ($resnapshotted, 1.x at $LEGACY_VERSION)"
fi

# A stream that never ran has no checkpoint: what is deleted while a table is
# read would never be taken out of the index.
FCONFIG=$(mktemp /tmp/pg2osync-mysql-fresh.XXXXXX)
sed -e 's/^server_id = .*/server_id = 990099/' "$CONFIG" > "$FCONFIG"
if fresh_refusal=$($BIN resnapshot -c "$FCONFIG" --table sourcedb.shop_users 2>&1); then
  bad "a re-snapshot without a checkpoint was accepted"
else
  ok "a re-snapshot without a checkpoint is refused"
fi
echo "$fresh_refusal" >> "$LOG"
if grep -qF 'no checkpoint' <<< "$fresh_refusal" && ! grep -q "re-reading" <<< "$fresh_refusal"; then
  ok "before it reads anything, saying why"
else
  bad "the refusal of a re-snapshot without a checkpoint does not say why"
fi
rm -f "$FCONFIG"


say "31. a second level of children, nested inside each element"
# The MySQL half of section 41 of the PostgreSQL suite: the same tables, rows
# and configuration, and the loaded documents compared against the same file,
# so the two sources cannot shape a two-level document differently without
# one suite going red. Then the stream: a grandchild change walks up to its
# root, from both images where it moved.
NCONFIG=$(mktemp /tmp/pg2osync-mysql-nested.XXXXXX)
NSID=990018
cat > "$NCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $NSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 29))"

[sync.orders]
table = "sourcedb.nest_order"
index = "e2e_mysql_nested"

[[sync.orders.children]]
table = "sourcedb.nest_line"
field = "lines"
foreign_key = "order_id"
exclude_columns = ["id", "secret"]

[[sync.orders.children.children]]
table = "sourcedb.nest_option"
field = "options"
foreign_key = "line_id"
max_rows = 2

[sync.orders.children.children.fields]
color = "colour"

[[sync.orders.children]]
table = "sourcedb.nest_ship"
field = "shipment"
foreign_key = "order_id"
single = true

[[sync.orders.children.children]]
table = "sourcedb.nest_event"
field = "events"
foreign_key = "ship_id"
TOML
NEST_TABLES="nest_event, nest_ship, nest_option, nest_line, nest_order"
nested_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS $NEST_TABLES;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_nested?ignore_unavailable=true" > /dev/null 2>&1 || true
  rm -f "$NCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup; flatten_cleanup; add_cleanup; nested_cleanup' EXIT

my "DROP TABLE IF EXISTS $NEST_TABLES;"
my "CREATE TABLE nest_order(id bigint PRIMARY KEY, name varchar(32));
    CREATE TABLE nest_line(id bigint PRIMARY KEY, order_id bigint, sku varchar(32),
                           secret varchar(32), INDEX(order_id));
    CREATE TABLE nest_option(id bigint PRIMARY KEY, line_id bigint, color varchar(32),
                             FOREIGN KEY (line_id) REFERENCES nest_line(id) ON DELETE CASCADE);
    CREATE TABLE nest_ship(id bigint PRIMARY KEY, order_id bigint, carrier varchar(32),
                           INDEX(order_id));
    CREATE TABLE nest_event(id bigint PRIMARY KEY, ship_id bigint, status varchar(32),
                            INDEX(ship_id));"
my "INSERT INTO nest_order VALUES (1,'first'),(2,'second');
    INSERT INTO nest_line VALUES (10,1,'a','x'),(11,1,'b','x'),(20,2,'c','x');
    INSERT INTO nest_option VALUES (100,10,'red'),(101,10,'blue'),(102,10,'green'),(200,20,'black');
    INSERT INTO nest_ship VALUES (30,1,'post');
    INSERT INTO nest_event VALUES (300,30,'sent'),(301,30,'delivered');"
curl -s -XDELETE "$OS/e2e_mysql_nested?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$NSID" > /dev/null

nested() { curl -s "$OS/e2e_mysql_nested/_doc/$1" | jqf "$2"; }
line_of() { echo "next(l for l in d['_source']['lines'] if l['sku']=='$1')"; }
# what a loaded document is beside the one both suites expect, or "same"
nested_parity() {
  curl -s "$OS/e2e_mysql_nested/_doc/$1" | python3 -c "import sys,json
d=json.load(sys.stdin).get('_source')
want=json.load(open('dev/nested-parity.json'))['$1']
print('same' if d==want else json.dumps(d, sort_keys=True))"
}
# waits until a python expression over one document reads as wanted
await_nested() {
  for _ in $(seq 1 30); do
    refresh
    [ "$(nested "$1" "$2")" = "$3" ] && return 0
    sleep 1
  done
}

vout=$($BIN validate -c "$NCONFIG" 2>&1 || true)
if grep -q "all checks passed" <<< "$vout" \
  && grep -q "second level sourcedb.nest_option inside sourcedb.nest_line" <<< "$vout"; then
  ok "validate accepts and names the second level"
else
  bad "validate on a second level: $vout"
fi

sync_spawn "$NCONFIG"
await_count e2e_mysql_nested 2
check "the load embeds the first level" "$(os_len e2e_mysql_nested 1 lines)" "2"
check "and the second inside each element, capped" \
  "$(nested 1 "[o['colour'] for o in $(line_of a)['options']]")" "['red', 'blue']"
check "the cap is reported inside the element it cut" \
  "$(nested 1 "($(line_of a)['options_truncated'], $(line_of a)['options_total'])")" "(True, 3)"
check "and not on the root" "$(os_has e2e_mysql_nested 1 options_truncated)" "False"
check "the element key is gone and the projection held" \
  "$(nested 1 "sorted($(line_of a).keys())")" \
  "['options', 'options_total', 'options_truncated', 'order_id', 'sku']"
check "a loaded two-level document is the one PostgreSQL writes too" "$(nested_parity 1)" "same"
check "and so is one with no one-to-one intermediate" "$(nested_parity 2)" "same"

my "INSERT INTO nest_option VALUES (110,11,'white');"
await_nested 1 "len($(line_of b)['options'])" 1
check "a second-level INSERT reaches its root" "$(nested 1 "len($(line_of b)['options'])")" "1"

my "UPDATE nest_option SET color='grey' WHERE id=200;"
await_nested 2 "$(line_of c)['options'][0]['colour']" grey
check "a second-level UPDATE reaches its root" "$(nested 2 "$(line_of c)['options'][0]['colour']")" "grey"

my "UPDATE nest_option SET line_id=11 WHERE id=200;"
await_nested 2 "len($(line_of c)['options'])" 0
check "a second-level row moved away leaves the root it left" "$(nested 2 "len($(line_of c)['options'])")" "0"
check "and joins the one it moved to" "$(nested 1 "sorted(o['colour'] for o in $(line_of b)['options'])")" "['grey', 'white']"

my "DELETE FROM nest_option WHERE id=110;"
await_nested 1 "len($(line_of b)['options'])" 1
check "a second-level DELETE reaches its root" "$(nested 1 "len($(line_of b)['options'])")" "1"

my "UPDATE nest_line SET order_id=2 WHERE id=11;"
await_nested 2 "len(d['_source']['lines'])" 2
check "an intermediate row moved to another root takes its second level along" \
  "$(nested 2 "[o['colour'] for o in $(line_of b)['options']]")" "['grey']"
check "and leaves the root it left" "$(os_len e2e_mysql_nested 1 lines)" "1"

my "INSERT INTO nest_option VALUES (201,11,'pink'),(202,11,'cyan');"
await_nested 2 "$(line_of b).get('options_total')" 3
check "a streamed second level past max_rows is cut inside its element" \
  "$(nested 2 "([o['colour'] for o in $(line_of b)['options']], $(line_of b).get('options_truncated'), $(line_of b).get('options_total'))")" \
  "(['grey', 'pink'], True, 3)"
my "DELETE FROM nest_option WHERE id=202;"
await_nested 2 "'options_total' in $(line_of b)" False
check "and back under it, the element stops saying so" \
  "$(nested 2 "sorted(k for k in $(line_of b) if k.startswith('options_'))")" "[]"

my "INSERT INTO nest_event VALUES (302,30,'returned');"
await_nested 1 "len(d['_source']['shipment']['events'])" 3
check "a second level under a one-to-one intermediate streams too" \
  "$(nested 1 "[e['status'] for e in d['_source']['shipment']['events']]")" "['sent', 'delivered', 'returned']"

# The intermediate's own delete is what names the root, whether or not the
# server writes the rows its cascade removed to the binlog as well.
my "DELETE FROM nest_line WHERE id=10;"
await_nested 1 "len(d['_source']['lines'])" 0
check "an intermediate deleted with a cascade takes its second level with it" \
  "$(os_len e2e_mysql_nested 1 lines),$(my "SELECT count(*) FROM nest_option WHERE line_id=10;")" "0,0"
my "INSERT INTO nest_option VALUES (210,20,'teal');"
await_nested 2 "len($(line_of c)['options'])" 1
check "the stream carried on past the cascade" \
  "$(nested 2 "[o['colour'] for o in $(line_of c)['options']]")" "['teal']"
stop_sync


say "32. a running pipeline with nothing to stream holds off a rebuild"
# MySQL lists no reader for a binlog stream and the checkpoint only moves when
# something is written, so an idle pipeline left nothing for a rebuild to see:
# it kept writing the index the alias left, and its checkpoint moved past
# those changes. The lease it refreshes is what shows it now.
LCONFIG=$(mktemp /tmp/pg2osync-mysql-lease.XXXXXX)
LSID=990019
LALIAS=e2e_mysql_lease_live
cat > "$LCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $LSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 30))"

[sync.lease_probe]
table = "sourcedb.lease_probe"
index = "e2e_mysql_lease"
TOML
# one name at a time: a wildcard DELETE is refused by Elasticsearch by default
drop_lease_indices() {
  for name in $(curl -s "$OS/_cat/indices/e2e_mysql_lease*?h=index" 2> /dev/null); do
    curl -s -XDELETE "$OS/$name" > /dev/null 2>&1 || true
  done
}
lease_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS lease_probe;" > /dev/null 2>&1 || true
  drop_lease_indices
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$LSID" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$LSID" > /dev/null 2>&1 || true
  rm -f "$LCONFIG" "${LCONFIG}.new"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup; flatten_cleanup; add_cleanup; nested_cleanup; lease_cleanup' EXIT

my "DROP TABLE IF EXISTS lease_probe; CREATE TABLE lease_probe(id bigint primary key, v varchar(40));"
my "INSERT INTO lease_probe VALUES (1,'one'),(2,'two'),(3,'three');"
drop_lease_indices
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$LSID" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$LSID" > /dev/null
sync_spawn "$LCONFIG"
await_count e2e_mysql_lease 3
check "the pipeline loaded the table" "$(os_count e2e_mysql_lease)" "3"
check "status shows the running pipeline's lease" \
  "$($BIN status -c "$LCONFIG" 2>&1 | grep -c '^lease: held by ')" "1"
ckpt_idle=$(curl -s "$OS/.pg2osync_meta/_doc/mysql-$LSID" | jqf "d['_source']['position']")

refusal=$($BIN reindex -c "$LCONFIG" --table sourcedb.lease_probe --alias "$LALIAS" 2>&1 || true)
echo "$refusal" >> "$LOG"
case "$refusal" in
  *"lease of the MySQL stream with server_id $LSID was refreshed while this was checking"*"Stop the pipeline"*)
    ok "a rebuild refuses an idle running pipeline by its lease" ;;
  *) bad "a rebuild ran beside an idle pipeline, or said something else: $refusal" ;;
esac
check "the checkpoint stood still, so only the lease could have said it" \
  "$(curl -s "$OS/.pg2osync_meta/_doc/mysql-$LSID" | jqf "d['_source']['position']")" "$ckpt_idle"
check "and it created no index to fill" \
  "$(curl -s "$OS/_cat/indices/e2e_mysql_lease-*?h=index" | wc -l | tr -d ' ')" "0"
refusal_code=0
refusal=$($BIN switch-alias -c "$LCONFIG" --alias "$LALIAS" 2>&1) || refusal_code=$?
echo "$refusal" >> "$LOG"
case "$refusal" in
  *"lease of the MySQL stream with server_id $LSID was refreshed while this was checking"*"Stop the pipeline"*)
    if [ "$refusal_code" -ne 0 ]; then
      ok "switch-alias refuses it the same way (exit $refusal_code)"
    else
      bad "switch-alias printed refusal but exited 0: $refusal"
    fi ;;
  *) bad "switch-alias moved an alias away from a running pipeline, or said something else (exit $refusal_code): $refusal" ;;
esac
check "and moved nothing" "$(curl -s -o /dev/null -w '%{http_code}' "$OS/_alias/$LALIAS")" "404"

stop_sync
check "a clean stop clears the lease" \
  "$($BIN status -c "$LCONFIG" 2>&1 | grep -c '^lease: none')" "1"
out=$($BIN reindex -c "$LCONFIG" --table sourcedb.lease_probe --alias "$LALIAS" 2>&1 || true)
echo "$out" >> "$LOG"
rebuilt=$(curl -s "$OS/_alias/$LALIAS" | jqf "sorted(d.keys())[0] if d else 'none'")
case "$rebuilt" in
  e2e_mysql_lease-*) ok "with the pipeline stopped the rebuild runs and moves the alias ($rebuilt)" ;;
  *) bad "the rebuild after a clean stop did not move the alias (got '$rebuilt'): $out" ;;
esac
refresh
check "the rebuilt index holds every row" "$(os_count "$rebuilt")" "3"

# A killed pipeline never clears its lease, and the lease it leaves never moves
# again: no evidence, so it must not hold a rebuild off for good.
sed "s#^index = \"e2e_mysql_lease\"\$#index = \"$rebuilt\"#" "$LCONFIG" > "${LCONFIG}.new"
sync_spawn "${LCONFIG}.new"
for _ in $(seq 1 30); do
  [ "$($BIN status -c "${LCONFIG}.new" 2>&1 | grep -c '^lease: held by ')" = "1" ] && break
  sleep 1
done
sync_kill
check "the killed pipeline left its lease behind" \
  "$($BIN status -c "${LCONFIG}.new" 2>&1 | grep -c '^lease: held by ')" "1"
out=$($BIN reindex -c "${LCONFIG}.new" --table sourcedb.lease_probe --alias "$LALIAS" 2>&1 || true)
echo "$out" >> "$LOG"
rebuilt_again=$(curl -s "$OS/_alias/$LALIAS" | jqf "sorted(d.keys())[0] if d else 'none'")
case "$rebuilt_again" in
  "$rebuilt") bad "a killed pipeline's lease blocked the rebuild: $out" ;;
  e2e_mysql_lease-*) ok "a killed pipeline's lease does not block a rebuild ($rebuilt_again)" ;;
  *) bad "the rebuild after a kill did not move the alias (got '$rebuilt_again'): $out" ;;
esac
lease_cleanup

say "rejects --replay for MySQL"
RPCONFIG=$(mktemp /tmp/pg2osync-mysql-replay.XXXXXX)
RPSID=990020
cat > "$RPCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $RPSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[engine]
on_permanent_rejection = "quarantine"
max_rejects = 10

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 31))"

[sync.replay_probe]
table = "sourcedb.replay_probe"
index = "e2e_mysql_replay"
TOML
replay_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS replay_probe;" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/e2e_mysql_replay?ignore_unavailable=true" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$RPSID" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$RPSID" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/.pg2osync_rejects" > /dev/null 2>&1 || true
  rm -f "$RPCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup; flatten_cleanup; add_cleanup; nested_cleanup; lease_cleanup; replay_cleanup' EXIT

# the document holds base64 of the key, which finds no row unless decoded
my "DROP TABLE IF EXISTS replay_probe; CREATE TABLE replay_probe(id varbinary(8) primary key, amount varchar(40));"
my "INSERT INTO replay_probe VALUES (0x01,'not-a-number');"
curl -s -XDELETE "$OS/e2e_mysql_replay?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_rejects" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$RPSID" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$RPSID" > /dev/null
curl -s -XPUT "$OS/e2e_mysql_replay" -H 'Content-Type: application/json' \
  -d '{"mappings":{"properties":{"amount":{"type":"integer"}}}}' > /dev/null
sync_spawn "$RPCONFIG"
for _ in $(seq 1 30); do
  curl -s -XPOST "$OS/.pg2osync_rejects/_refresh" > /dev/null 2>&1 || true
  [ "$(curl -s "$OS/.pg2osync_rejects/_count" 2>/dev/null | jqf "d.get('count', 0)")" = "1" ] && break
  sleep 1
done
check "MySQL bad row is quarantined" \
  "$(curl -s "$OS/.pg2osync_rejects/_count" | jqf "d.get('count', 0)")" "1"
refusal_code=0
refusal=$($BIN rejects -c "$RPCONFIG" --replay 2>&1) || refusal_code=$?
echo "$refusal" >> "$LOG"
if [ "$refusal_code" -ne 0 ] && echo "$refusal" | grep "was refreshed while this was checking" > /dev/null ; then
  ok "MySQL rejects --replay refuses a live pipeline by its lease (exit $refusal_code)"
else
  bad "MySQL rejects --replay did not refuse live pipeline (exit $refusal_code): $refusal"
fi
stop_sync
curl -s -XDELETE "$OS/e2e_mysql_replay" > /dev/null
curl -s -XPUT "$OS/e2e_mysql_replay" -H 'Content-Type: application/json' \
  -d '{"mappings":{"properties":{"amount":{"type":"text"}}}}' > /dev/null
if out=$($BIN rejects -c "$RPCONFIG" --replay 2>&1) && echo "$out" | grep "replayed 1, still refused 0" > /dev/null ; then
  ok "MySQL rejects --replay indexed the current row"
else
  bad "MySQL rejects --replay failed: $out"
fi
refresh
check "MySQL replayed row is indexed" "$(os_field e2e_mysql_replay AQ%3D%3D amount)" "not-a-number"
curl -s -XPOST "$OS/.pg2osync_rejects/_refresh" > /dev/null
check "MySQL quarantine store is empty after replay" \
  "$(curl -s "$OS/.pg2osync_rejects/_count" | jqf "d.get('count', 0)")" "0"
replay_cleanup

say "MySQL initial load halt in chunk 0 of second table resumes remaining tables"
MLCONFIG=$(mktemp /tmp/pg2osync-mysql-load-resume.XXXXXX)
MLSID=990021
cat > "$MLCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $MLSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[engine]
on_permanent_rejection = "halt"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 32))"

[sync.a]
table = "sourcedb.ml_a"
index = "e2e_ml_a"

[sync.b]
table = "sourcedb.ml_b"
index = "e2e_ml_b"

[sync.c]
table = "sourcedb.ml_c"
index = "e2e_ml_c"
TOML
ml_cleanup() {
  sync_kill
  my "DROP TABLE IF EXISTS ml_a, ml_b, ml_c;" > /dev/null 2>&1 || true
  for idx in e2e_ml_a e2e_ml_b e2e_ml_c; do
    curl -s -XDELETE "$OS/$idx?ignore_unavailable=true" > /dev/null 2>&1 || true
  done
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$MLSID" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$MLSID" > /dev/null 2>&1 || true
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-manifest-mysql-$MLSID" > /dev/null 2>&1 || true
  for tbl in sourcedb_ml_a sourcedb_ml_b sourcedb_ml_c; do
    curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-mysql-$MLSID-$tbl" > /dev/null 2>&1 || true
  done
  rm -f "$MLCONFIG"
}
trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup; flatten_cleanup; add_cleanup; nested_cleanup; lease_cleanup; replay_cleanup; ml_cleanup' EXIT

my "DROP TABLE IF EXISTS ml_a, ml_b, ml_c;
  CREATE TABLE ml_a(id bigint primary key, v varchar(40));
  CREATE TABLE ml_b(id bigint primary key, amount varchar(40));
  CREATE TABLE ml_c(id bigint primary key, v varchar(40));
  INSERT INTO ml_a VALUES (1,'a1'),(2,'a2'),(3,'a3');
  INSERT INTO ml_b VALUES (1,'not-a-number'),(2,'200'),(3,'300');
  INSERT INTO ml_c VALUES (1,'c1'),(2,'c2'),(3,'c3');"
for idx in e2e_ml_a e2e_ml_b e2e_ml_c; do
  curl -s -XDELETE "$OS/$idx?ignore_unavailable=true" > /dev/null
done
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$MLSID" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$MLSID" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-manifest-mysql-$MLSID" > /dev/null
for tbl in sourcedb_ml_a sourcedb_ml_b sourcedb_ml_c; do
  curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-mysql-$MLSID-$tbl" > /dev/null
done
curl -s -XPUT "$OS/e2e_ml_b" -H 'Content-Type: application/json' \
  -d '{"mappings":{"properties":{"amount":{"type":"integer"}}}}' > /dev/null

ml_log_start=$(wc -l < "$LOG" | tr -d ' ')
sync_spawn "$MLCONFIG"
ml_pid=$SYNC_PID
ml_exit=0
for _ in $(seq 1 30); do
  if ! kill -0 "$ml_pid" 2>/dev/null; then
    wait "$ml_pid" || ml_exit=$?
    break
  fi
  sleep 0.5
done
if kill -0 "$ml_pid" 2>/dev/null; then
  bad "MySQL initial load halt did not stop on permanent rejection in ml_b chunk 0"
  sync_kill
elif [ "$ml_exit" -ne 0 ]; then
  ok "MySQL initial load halted on permanent rejection in ml_b chunk 0 (exit $ml_exit)"
else
  bad "MySQL initial load exited 0 on permanent rejection in ml_b chunk 0"
fi
refresh
check "ml_a finished before ml_b halted" "$(os_count e2e_ml_a)" "3"
check "refused row 1 in ml_b is not indexed after chunk 0 halt" "$(os_status e2e_ml_b 1)" "404"
check "ml_b wrote no progress document before chunk 0 halt" \
  "$(curl -s -o /dev/null -w '%{http_code}' "$OS/.pg2osync_meta/_doc/load-mysql-$MLSID-sourcedb_ml_b")" "404"
check "ml_c has not started yet" "$(os_count e2e_ml_c)" "0"
check "manifest stays unfinished after chunk 0 halt" \
  "$(curl -s "$OS/.pg2osync_meta/_doc/load-manifest-mysql-$MLSID" | jqf "d.get('_source',{}).get('finished')")" "False"

my "UPDATE ml_b SET amount='100' WHERE id=1;"
sync_spawn "$MLCONFIG"
await_count e2e_ml_b 3
await_count e2e_ml_c 3
refresh
check "after restart ml_a still has all rows" "$(os_count e2e_ml_a)" "3"
check "after restart ml_b has all rows including fixed row 1" "$(os_count e2e_ml_b)" "3"
check "after restart ml_c has all rows" "$(os_count e2e_ml_c)" "3"
manifest_finished="missing"
for _ in $(seq 1 30); do
  manifest_finished=$(curl -s "$OS/.pg2osync_meta/_doc/load-manifest-mysql-$MLSID" | jqf "d.get('_source',{}).get('finished')")
  [ "$manifest_finished" = "True" ] && break
  sleep 0.5
done
check "manifest is marked finished after restart completes" "$manifest_finished" "True"
ml_log=$(tail -n +"$((ml_log_start + 1))" "$LOG")
check "restart skipped already-finished ml_a (loaded once total)" \
  "$(grep -c 'loaded .* from sourcedb\.ml_a' <<< "$ml_log" || true)" "1"
check "restart loaded ml_b once" \
  "$(grep -c 'loaded .* from sourcedb\.ml_b' <<< "$ml_log" || true)" "1"
check "restart loaded ml_c once" \
  "$(grep -c 'loaded .* from sourcedb\.ml_c' <<< "$ml_log" || true)" "1"
stop_sync
ml_cleanup

say "commit visibility under semi-sync AFTER_SYNC (GTID and non-GTID)"
if [ "$(my "SELECT VERSION() LIKE '%MariaDB%';")" = "1" ]; then
  ok "semi-sync AFTER_SYNC MySQL test skipped on MariaDB"
else
  VIS_ORIG_GTID=$(my "SELECT @@GLOBAL.gtid_mode;")
  VIS_PORT=$((PORT_BASE + 33))
  VIS_INSTALLED=0
  if [ "$(my "SELECT COUNT(*) FROM information_schema.plugins WHERE plugin_name = 'rpl_semi_sync_source';")" = "0" ]; then
    my "INSTALL PLUGIN rpl_semi_sync_source SONAME 'semisync_source.so';" > /dev/null
    VIS_INSTALLED=1
  fi
  vis_set_gtid_mode() {
    local target=$1 cur count
    cur=$(my "SELECT @@GLOBAL.gtid_mode;")
    [ "$cur" = "$target" ] && return 0
    if [ "$target" = "OFF" ]; then
      my "SET GLOBAL gtid_mode = ON_PERMISSIVE;" || return 1
      my "SET GLOBAL gtid_mode = OFF_PERMISSIVE;" || return 1
      my "SET GLOBAL gtid_mode = OFF;" || return 1
    elif [ "$target" = "ON" ]; then
      my "SET GLOBAL enforce_gtid_consistency = WARN;" || return 1
      my "SET GLOBAL enforce_gtid_consistency = ON;" || return 1
      cur=$(my "SELECT @@GLOBAL.gtid_mode;")
      [ "$cur" = "OFF" ] && my "SET GLOBAL gtid_mode = OFF_PERMISSIVE;"
      cur=$(my "SELECT @@GLOBAL.gtid_mode;")
      [ "$cur" = "OFF_PERMISSIVE" ] && my "SET GLOBAL gtid_mode = ON_PERMISSIVE;"
      for _ in $(seq 1 30); do
        count=$(my "SELECT COUNT(*) FROM performance_schema.global_status WHERE VARIABLE_NAME = 'ONGOING_ANONYMOUS_TRANSACTION_COUNT' AND VARIABLE_VALUE <> '0';")
        [ "$count" = "0" ] && break
        sleep 1
      done
      my "SET GLOBAL gtid_mode = ON;" || return 1
    fi
  }
  vis_cleanup() {
    sync_kill
    my "SET GLOBAL rpl_semi_sync_source_enabled = OFF;" > /dev/null 2>&1 || true
    [ "$VIS_INSTALLED" = "1" ] && my "UNINSTALL PLUGIN rpl_semi_sync_source;" > /dev/null 2>&1 || true
    vis_set_gtid_mode "$VIS_ORIG_GTID" > /dev/null 2>&1 || true
    my "DROP TABLE IF EXISTS vis_tags, vis_comments, vis_parents;" > /dev/null 2>&1 || true
    curl -s -XDELETE "$OS/e2e_mysql_vis?ignore_unavailable=true" > /dev/null 2>&1 || true
    for sid in 990022 990023; do
      curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$sid" > /dev/null 2>&1 || true
      curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$sid" > /dev/null 2>&1 || true
      curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-manifest-mysql-$sid" > /dev/null 2>&1 || true
    done
    rm -f "${VCONFIG:-}"
  }
  trap 'cleanup; resume_cleanup; types_cleanup; child_cleanup; where_cleanup; events_cleanup; pipe_cleanup; append_cleanup; routing_cleanup; through_cleanup; pseudo_cleanup; rl_cleanup; agg_cleanup; element_cleanup; flatten_cleanup; add_cleanup; nested_cleanup; lease_cleanup; replay_cleanup; ml_cleanup; vis_cleanup' EXIT

  run_vis_case() {
    local mode=$1 sid=$2 note=$3
    local target_gtid="ON"
    [ "$mode" = "nogtid" ] && target_gtid="OFF"
    vis_set_gtid_mode "$target_gtid"
    my "SET GLOBAL rpl_semi_sync_source_enabled = OFF;"
    my "SET GLOBAL rpl_semi_sync_source_wait_point = 'AFTER_SYNC';"
    my "SET GLOBAL rpl_semi_sync_source_wait_for_replica_count = 1;"
    my "SET GLOBAL rpl_semi_sync_source_wait_no_replica = ON;"
    my "SET GLOBAL rpl_semi_sync_source_timeout = 8000;"
    my "DROP TABLE IF EXISTS vis_tags, vis_comments, vis_parents;"
    my "CREATE TABLE vis_parents(id bigint unsigned primary key, title varchar(100) not null) ENGINE=InnoDB;"
    my "CREATE TABLE vis_comments(id int unsigned primary key, parent_id bigint unsigned not null, note varchar(100) not null) ENGINE=InnoDB;"
    my "CREATE TABLE vis_tags(parent_id bigint unsigned not null, tag varchar(50) not null) ENGINE=InnoDB;"
    my "INSERT INTO vis_parents VALUES (1, 'hello');"
    curl -s -XDELETE "$OS/e2e_mysql_vis?ignore_unavailable=true" > /dev/null
    curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$sid" > /dev/null
    curl -s -XDELETE "$OS/.pg2osync_meta/_doc/lease-mysql-$sid" > /dev/null
    curl -s -XDELETE "$OS/.pg2osync_meta/_doc/load-manifest-mysql-$sid" > /dev/null

    VCONFIG=$(mktemp /tmp/pg2osync-mysql-vis.XXXXXX)
    cat > "$VCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $sid

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$VIS_PORT"

[sync.vis_parent]
table = "sourcedb.vis_parents"
index = "e2e_mysql_vis"

[[sync.vis_parent.children]]
table = "sourcedb.vis_comments"
field = "comments"
foreign_key = "parent_id"

[[sync.vis_parent.aggregates]]
table = "sourcedb.vis_tags"
field = "tag_count"
foreign_key = "parent_id"
op = "count"
TOML
    sync_spawn "$VCONFIG"
    local found=0
    for _ in $(seq 1 60); do
      refresh
      if curl -sf "$OS/e2e_mysql_vis/_doc/1" 2>/dev/null | grep '"found":true' > /dev/null ; then
        found=1; break
      fi
      sleep 0.5
    done
    check "[$mode] parent doc loaded before semi-sync insert" "$found" "1"
    local ver_before
    ver_before=$(curl -s "$OS/e2e_mysql_vis/_doc/1" | jqf "d.get('_version', 0)")

    # Unsigned INT key above i32::MAX (3000000000) proves signedness comes from the catalog.
    my "SET GLOBAL rpl_semi_sync_source_enabled = ON;"
    docker exec "$CONTAINER" "$CLIENT" -uroot -p"$ROOT_PASSWORD" sourcedb \
      -e "INSERT INTO vis_comments VALUES (3000000000, 1, '$note');" > /dev/null 2>&1 &
    local sql_pid=$!

    local ack_state=""
    for _ in $(seq 1 50); do
      ack_state=$(my "SELECT STATE FROM information_schema.PROCESSLIST WHERE INFO LIKE 'INSERT INTO vis_comments%' LIMIT 1;" || true)
      [ "$ack_state" = "Waiting for semi-sync ACK from replica" ] && break
      sleep 0.1
    done
    check "[$mode] MySQL holds commit at AFTER_SYNC" "$ack_state" "Waiting for semi-sync ACK from replica"

    local wait_g=""
    for _ in $(seq 1 50); do
      wait_g=$(curl -sf "http://127.0.0.1:$VIS_PORT/metrics" 2>/dev/null | awk '/^pg2osync_waiting_for_commit\{/{print $2}' || true)
      [ "$wait_g" = "1" ] && break
      sleep 0.1
    done
    local still_held
    still_held=$(my "SELECT STATE FROM information_schema.PROCESSLIST WHERE INFO LIKE 'INSERT INTO vis_comments%' LIMIT 1;" || true)
    local health recon ver_during
    health=$(curl -s -o /dev/null -w "%{http_code}" "http://127.0.0.1:$VIS_PORT/healthz")
    recon=$(curl -sf "http://127.0.0.1:$VIS_PORT/metrics" | awk '/^pg2osync_reconnects_total\{/{print $2}')
    refresh
    ver_during=$(curl -s "$OS/e2e_mysql_vis/_doc/1" | jqf "d.get('_version', 0)")
    check "[$mode] healthz stays 200 while waiting" "$health" "200"
    check "[$mode] waiting_for_commit is 1 while commit is held" "${wait_g:-missing}" "1"
    check "[$mode] commit is still held while waiting_for_commit is 1" "$still_held" "Waiting for semi-sync ACK from replica"
    check "[$mode] reconnects_total stays 0 while waiting" "${recon:-missing}" "0"
    check "[$mode] no premature stale write during AFTER_SYNC hold" "$ver_during" "$ver_before"

    wait "$sql_pid" 2>/dev/null || true
    local landed=0
    for _ in $(seq 1 60); do
      refresh
      if curl -s "$OS/e2e_mysql_vis/_doc/1" | grep "$note" > /dev/null ; then
        landed=1; break
      fi
      sleep 0.2
    done
    check "[$mode] unsigned child row 3000000000 landed after commit" "$landed" "1"
    local wait_after recon_after
    wait_after=$(curl -sf "http://127.0.0.1:$VIS_PORT/metrics" | awk '/^pg2osync_waiting_for_commit\{/{print $2}')
    recon_after=$(curl -sf "http://127.0.0.1:$VIS_PORT/metrics" | awk '/^pg2osync_reconnects_total\{/{print $2}')
    check "[$mode] waiting_for_commit returns to 0 after commit" "${wait_after:-missing}" "0"
    check "[$mode] reconnects_total stays 0 after commit" "${recon_after:-missing}" "0"

    if [ "$mode" = "nogtid" ]; then
      # Keyless InnoDB aggregate table locks by its foreign-key column under AFTER_SYNC.
      local ver_before_tag
      ver_before_tag=$(curl -s "$OS/e2e_mysql_vis/_doc/1" | jqf "d.get('_version', 0)")
      my "SET GLOBAL rpl_semi_sync_source_enabled = OFF; SET GLOBAL rpl_semi_sync_source_enabled = ON;"
      docker exec "$CONTAINER" "$CLIENT" -uroot -p"$ROOT_PASSWORD" sourcedb \
        -e "INSERT INTO vis_tags VALUES (1, 'keyless-tag');" > /dev/null 2>&1 &
      local tag_pid=$!
      local tag_ack=""
      for _ in $(seq 1 50); do
        tag_ack=$(my "SELECT STATE FROM information_schema.PROCESSLIST WHERE INFO LIKE 'INSERT INTO vis_tags%' LIMIT 1;" || true)
        [ "$tag_ack" = "Waiting for semi-sync ACK from replica" ] && break
        sleep 0.1
      done
      check "[nogtid-keyless] MySQL holds commit at AFTER_SYNC" "$tag_ack" "Waiting for semi-sync ACK from replica"
      local tag_wait=""
      for _ in $(seq 1 50); do
        tag_wait=$(curl -sf "http://127.0.0.1:$VIS_PORT/metrics" 2>/dev/null | awk '/^pg2osync_waiting_for_commit\{/{print $2}' || true)
        [ "$tag_wait" = "1" ] && break
        sleep 0.1
      done
      refresh
      local ver_during_tag
      ver_during_tag=$(curl -s "$OS/e2e_mysql_vis/_doc/1" | jqf "d.get('_version', 0)")
      check "[nogtid-keyless] waiting_for_commit is 1 while commit is held" "${tag_wait:-missing}" "1"
      check "[nogtid-keyless] no premature stale write during AFTER_SYNC hold" "$ver_during_tag" "$ver_before_tag"
      wait "$tag_pid" 2>/dev/null || true
      local tag_count=0
      for _ in $(seq 1 60); do
        refresh
        tag_count=$(curl -s "$OS/e2e_mysql_vis/_doc/1" | jqf "d.get('_source',{}).get('tag_count', 0)")
        [ "$tag_count" = "1" ] && break
        sleep 0.2
      done
      check "[nogtid-keyless] keyless aggregate updated after commit" "$tag_count" "1"

      # Savepoint rollback must not discard kept rows in the same transaction.
      my "SET GLOBAL rpl_semi_sync_source_enabled = OFF;"
      my "BEGIN; INSERT INTO vis_comments VALUES (3000000001, 1, 'sp-kept-1'); SAVEPOINT sp1; INSERT INTO vis_comments VALUES (3000000002, 1, 'sp-discarded'); ROLLBACK TO SAVEPOINT sp1; INSERT INTO vis_comments VALUES (3000000003, 1, 'sp-kept-2'); RELEASE SAVEPOINT sp1; COMMIT;"
      local sp_ok=0
      for _ in $(seq 1 60); do
        refresh
        if curl -s "$OS/e2e_mysql_vis/_doc/1" | grep "sp-kept-2" > /dev/null ; then
          sp_ok=1; break
        fi
        sleep 0.2
      done
      check "[nogtid-savepoint] kept row after ROLLBACK TO SAVEPOINT landed" "$sp_ok" "1"
      local sp_doc
      sp_doc=$(curl -s "$OS/e2e_mysql_vis/_doc/1")
      check "[nogtid-savepoint] kept row before SAVEPOINT present" \
        "$(grep -q 'sp-kept-1' <<< "$sp_doc" && echo yes || echo no)" "yes"
      check "[nogtid-savepoint] rolled-back row absent" \
        "$(grep -q 'sp-discarded' <<< "$sp_doc" && echo yes || echo no)" "no"
    fi

    stop_sync
    rm -f "$VCONFIG"
    VCONFIG=""
  }

  run_vis_case gtid 990022 "from-semisync-gtid"
  run_vis_case nogtid 990023 "from-semisync-nogtid"
  vis_cleanup
fi

say "child TRUNCATE refreshes parents without a following transaction"
CTCONFIG=$(mktemp /tmp/pg2osync-ct.XXXXXX)
CTSID=990041
cat > "$CTCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $CTSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 34))"

[sync.ct_parent]
table = "sourcedb.ct_parent"
index = "e2e_mysql_ct"

[[sync.ct_parent.children]]
table = "sourcedb.ct_child"
field = "items"
foreign_key = "parent_id"
TOML
my "DROP TABLE IF EXISTS ct_child, ct_parent; CREATE TABLE ct_parent(id int PRIMARY KEY, name varchar(16)); CREATE TABLE ct_child(id int PRIMARY KEY, parent_id int, sku varchar(16), INDEX(parent_id)); INSERT INTO ct_parent VALUES (1,'one'); INSERT INTO ct_child VALUES (10,1,'a'),(11,1,'b');"
curl -s -XDELETE "$OS/e2e_mysql_ct?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$CTSID?ignore_unavailable=true" > /dev/null
sync_spawn "$CTCONFIG"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_len e2e_mysql_ct 1 items)" = "2" ] && break
  sleep 0.5
done
check "child rows loaded before TRUNCATE" "$(os_len e2e_mysql_ct 1 items)" "2"
ct_ckpt_before=$(curl -s "$OS/.pg2osync_meta/_doc/mysql-$CTSID" | jqf "(d.get('_source') or {}).get('position','')")
my "TRUNCATE TABLE ct_child;"
for _ in $(seq 1 40); do
  refresh
  [ "$(os_len e2e_mysql_ct 1 items)" = "0" ] && break
  sleep 0.5
done
ct_ckpt_after=""
for _ in $(seq 1 20); do
  ct_ckpt_after=$(curl -s "$OS/.pg2osync_meta/_doc/mysql-$CTSID" | jqf "(d.get('_source') or {}).get('position','')")
  [ -n "$ct_ckpt_after" ] && [ "$ct_ckpt_after" != "$ct_ckpt_before" ] && break
  sleep 0.25
done
stop_sync
check "child TRUNCATE cleared parent items with no following transaction" "$(os_len e2e_mysql_ct 1 items)" "0"
if [ -n "$ct_ckpt_after" ] && [ "$ct_ckpt_after" != "$ct_ckpt_before" ]; then
  ok "checkpoint advanced after child TRUNCATE ($ct_ckpt_before -> $ct_ckpt_after)"
else
  bad "checkpoint did not advance after child TRUNCATE ($ct_ckpt_before -> $ct_ckpt_after)"
fi
my "DROP TABLE IF EXISTS ct_child, ct_parent;"
rm -f "$CTCONFIG"

say "BINARY(16) key ending in 0x00 with children"
BKCONFIG=$(mktemp /tmp/pg2osync-bk.XXXXXX)
BKSID=990042
cat > "$BKCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $BKSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 35))"

[sync.bk_parent]
table = "sourcedb.bk_parent"
index = "e2e_mysql_bk"

[[sync.bk_parent.children]]
table = "sourcedb.bk_child"
field = "items"
foreign_key = "parent_id"
TOML
BKZERO="00112233445566778899aabbccddee00"
BKID=$(python3 -c "import base64; print(base64.b64encode(bytes.fromhex('$BKZERO')).decode())")
BKID_ENC=$(python3 -c "import urllib.parse; print(urllib.parse.quote('$BKID', safe=''))")
my "DROP TABLE IF EXISTS bk_child, bk_parent; CREATE TABLE bk_parent(id binary(16) PRIMARY KEY, name varchar(16)); CREATE TABLE bk_child(id int PRIMARY KEY, parent_id binary(16), sku varchar(16), INDEX(parent_id)); INSERT INTO bk_parent VALUES (UNHEX('$BKZERO'),'z'); INSERT INTO bk_child VALUES (1,UNHEX('$BKZERO'),'loaded');"
curl -s -XDELETE "$OS/e2e_mysql_bk?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$BKSID?ignore_unavailable=true" > /dev/null
sync_spawn "$BKCONFIG"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_count e2e_mysql_bk)" = "1" ] && break
  sleep 0.5
done
check "BINARY(16) ending in 0x00 finds child on load" \
  "$(curl -s "$OS/e2e_mysql_bk/_doc/$BKID_ENC" | jqf "len((d.get('_source') or {}).get('items') or [])")" "1"
my "INSERT INTO bk_child VALUES (2,UNHEX('$BKZERO'),'streamed');"
for _ in $(seq 1 40); do
  refresh
  [ "$(curl -s "$OS/e2e_mysql_bk/_doc/$BKID_ENC" | jqf "len((d.get('_source') or {}).get('items') or [])")" = "2" ] && break
  sleep 0.5
done
check "BINARY(16) ending in 0x00 finds child on stream" \
  "$(curl -s "$OS/e2e_mysql_bk/_doc/$BKID_ENC" | jqf "len((d.get('_source') or {}).get('items') or [])")" "2"
my "UPDATE bk_parent SET name='z2' WHERE id=UNHEX('$BKZERO');"
for _ in $(seq 1 40); do
  refresh
  [ "$(curl -s "$OS/e2e_mysql_bk/_doc/$BKID_ENC" | jqf "(d.get('_source') or {}).get('name')")" = "z2" ] && break
  sleep 0.5
done
stop_sync
check "streamed parent UPDATE keeps same _id with trailing 0x00" "$(os_count e2e_mysql_bk)" "1"
my "DROP TABLE IF EXISTS bk_child, bk_parent;"
rm -f "$BKCONFIG"

say "ENUM with 300 labels followed by another column"
ENCONFIG=$(mktemp /tmp/pg2osync-en.XXXXXX)
ENSID=990043
ENLABELS=$(python3 -c "print(','.join(f\"'v{i}'\" for i in range(1, 301)))")
cat > "$ENCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $ENSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 36))"

[sync.en_probe]
table = "sourcedb.en_probe"
index = "e2e_mysql_en"
TOML
my "DROP TABLE IF EXISTS en_probe; CREATE TABLE en_probe(id int PRIMARY KEY, e enum($ENLABELS), n int); INSERT INTO en_probe VALUES (1,'v257',42);"
curl -s -XDELETE "$OS/e2e_mysql_en?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$ENSID?ignore_unavailable=true" > /dev/null
sync_spawn "$ENCONFIG"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_count e2e_mysql_en)" = "1" ] && break
  sleep 0.5
done
my "INSERT INTO en_probe VALUES (2,'v258',99);"
for _ in $(seq 1 40); do
  refresh
  [ "$(os_count e2e_mysql_en)" = "2" ] && break
  sleep 0.5
done
stop_sync
check "wide ENUM loaded label" "$(os_field e2e_mysql_en 1 e)" "v257"
check "wide ENUM loaded next column" "$(os_field e2e_mysql_en 1 n)" "42"
check "wide ENUM streamed label" "$(os_field e2e_mysql_en 2 e)" "v258"
check "wide ENUM streamed next column" "$(os_field e2e_mysql_en 2 n)" "99"
my "DROP TABLE IF EXISTS en_probe;"
rm -f "$ENCONFIG"

say "MySQL parent key not named id without primary_key: children and aggregate"
NPKMCONFIG=$(mktemp /tmp/pg2osync-npkm.XXXXXX)
NPKMSID=990044
cat > "$NPKMCONFIG" <<TOML
[source]
flavor = "mysql"
url_env = "PG2OSYNC_MYSQL_URL"
server_id = $NPKMSID

[target]
url = "$OS"
flavor = "$TARGET_FLAVOR"

[metrics]
bind = "127.0.0.1:$((PORT_BASE + 37))"

[sync.customers]
table = "sourcedb.npkm_customers"
index = "e2e_mysql_npkm"

[[sync.customers.children]]
table = "sourcedb.npkm_orders"
field = "orders"
foreign_key = "customer_id"

[[sync.customers.aggregates]]
table = "sourcedb.npkm_orders"
field = "order_count"
foreign_key = "customer_id"
TOML
my "DROP TABLE IF EXISTS npkm_orders, npkm_customers; CREATE TABLE npkm_customers(customer_id int PRIMARY KEY, name varchar(16)); CREATE TABLE npkm_orders(order_id int PRIMARY KEY, customer_id int, sku varchar(16), INDEX(customer_id)); INSERT INTO npkm_customers VALUES (10,'Alice'),(20,'Bob'); INSERT INTO npkm_orders VALUES (100,10,'a'),(101,10,'b');"
curl -s -XDELETE "$OS/e2e_mysql_npkm?ignore_unavailable=true" > /dev/null
curl -s -XDELETE "$OS/.pg2osync_meta/_doc/mysql-$NPKMSID?ignore_unavailable=true" > /dev/null
sync_spawn "$NPKMCONFIG"
for _ in $(seq 1 60); do
  refresh
  [ "$(os_count e2e_mysql_npkm)" = "2" ] && break
  sleep 0.5
done
check "MySQL non-id parent loaded children" "$(os_len e2e_mysql_npkm 10 orders)" "2"
check "MySQL non-id parent loaded aggregate" "$(os_field e2e_mysql_npkm 10 order_count)" "2"
my "INSERT INTO npkm_orders VALUES (102,10,'c');"
for _ in $(seq 1 40); do
  refresh
  [ "$(os_field e2e_mysql_npkm 10 order_count)" = "3" ] && break
  sleep 0.5
done
check "MySQL non-id parent stream insert children" "$(os_len e2e_mysql_npkm 10 orders)" "3"
my "UPDATE npkm_orders SET customer_id=20 WHERE order_id=102;"
for _ in $(seq 1 40); do
  refresh
  [ "$(os_field e2e_mysql_npkm 20 order_count)" = "1" ] && [ "$(os_field e2e_mysql_npkm 10 order_count)" = "2" ] && break
  sleep 0.5
done
check "MySQL non-id parent stream move updates both" "$(os_field e2e_mysql_npkm 10 order_count)/$(os_field e2e_mysql_npkm 20 order_count)" "2/1"
my "DELETE FROM npkm_orders WHERE order_id=101;"
for _ in $(seq 1 40); do
  refresh
  [ "$(os_field e2e_mysql_npkm 10 order_count)" = "1" ] && break
  sleep 0.5
done
check "MySQL non-id parent stream delete updates aggregate" "$(os_field e2e_mysql_npkm 10 order_count)" "1"
stop_sync
my "DROP TABLE IF EXISTS npkm_orders, npkm_customers;"
curl -s -XDELETE "$OS/e2e_mysql_npkm?ignore_unavailable=true" > /dev/null
rm -f "$NPKMCONFIG"

printf "\n\033[1mRESULT: %d passed, %d failed\033[0m\n" "$PASS" "$FAIL"
[ "$FAIL" = "0" ]
