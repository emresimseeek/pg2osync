#!/usr/bin/env bash
# Compare initial load performance of 1,000,000 ~1 KB rows into a two-node
# OpenSearch 3.10.1 cluster with number_of_replicas=1:
#   - old (2.0.1-style): PUT number_of_replicas=0, refresh_interval=-1 before
#     load, then restore to 1 / null and wait for cluster green
#   - new: leave number_of_replicas=1 and default refresh_interval untouched
#
# Runs both modes alternating, 3 times each, using identical containers and
# CPU/memory limits. Reports rows/s, time until green, and total cluster CPU
# seconds (cgroup usage_usec delta across both OpenSearch nodes).
#
# Usage: ./dev/measure-bulk-settings.sh
set -euo pipefail

cd "$(dirname "$0")/.."
BIN=${PG2OSYNC_BIN:-./target/release/pg2osync}
OS_IMAGE=${OS_IMAGE:-opensearchproject/opensearch:3.10.1}
PG_IMAGE=${PG_IMAGE:-postgres:17}
ROWS=${ROWS:-1000000}
RUNS=${RUNS:-3}
OS_CPUS=${OS_CPUS:-2}
OS_MEM=${OS_MEM:-2g}
PG_CPUS=${PG_CPUS:-2}
PG_MEM=${PG_MEM:-1g}
# half seconds one load may take
LOAD_LIMIT=${LOAD_LIMIT:-3600}

STAMP="$(date +%Y%m%d-%H%M%S)-$$"
NET="pg2osync-mbs-${STAMP}"
PG_C="pg2osync-mbs-pg-${STAMP}"
OS1_C="pg2osync-mbs-os1-${STAMP}"
OS2_C="pg2osync-mbs-os2-${STAMP}"
OS_PORT=${OS_PORT:-19200}
PG_PORT=${PG_PORT:-15432}
METRICS_PORT=${METRICS_PORT:-19100}
CFG=$(mktemp /tmp/pg2osync-mbs.XXXXXX)
LOG=$(mktemp /tmp/pg2osync-mbs-log.XXXXXX)
PID=""

cleanup() {
  if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
    kill -9 "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
  docker rm -fv "$OS1_C" "$OS2_C" "$PG_C" > /dev/null 2>&1 || true
  docker network rm "$NET" > /dev/null 2>&1 || true
  rm -f "$CFG" "$LOG"
}
trap cleanup EXIT

if [ ! -x "$BIN" ]; then
  echo "missing release binary at $BIN (build with cargo build --release --bin pg2osync)" >&2
  exit 1
fi

echo "creating network $NET and containers ($OS_IMAGE x2, $PG_IMAGE)"
docker network create "$NET" > /dev/null
docker run -d --name "$PG_C" --network "$NET" \
  --cpus "$PG_CPUS" --memory "$PG_MEM" \
  -p "127.0.0.1:${PG_PORT}:5432" \
  -e POSTGRES_PASSWORD=pgpw -e POSTGRES_USER=postgres -e POSTGRES_DB=bench \
  "$PG_IMAGE" \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4 > /dev/null

docker run -d --name "$OS1_C" --network "$NET" \
  --cpus "$OS_CPUS" --memory "$OS_MEM" \
  -p "127.0.0.1:${OS_PORT}:9200" \
  -e "cluster.name=mbs-${STAMP}" \
  -e "node.name=os1" \
  -e "discovery.seed_hosts=${OS1_C},${OS2_C}" \
  -e "cluster.initial_cluster_manager_nodes=os1,os2" \
  -e "DISABLE_SECURITY_PLUGIN=true" \
  -e "OPENSEARCH_JAVA_OPTS=-Xms1g -Xmx1g" \
  "$OS_IMAGE" > /dev/null

docker run -d --name "$OS2_C" --network "$NET" \
  --cpus "$OS_CPUS" --memory "$OS_MEM" \
  -e "cluster.name=mbs-${STAMP}" \
  -e "node.name=os2" \
  -e "discovery.seed_hosts=${OS1_C},${OS2_C}" \
  -e "cluster.initial_cluster_manager_nodes=os1,os2" \
  -e "DISABLE_SECURITY_PLUGIN=true" \
  -e "OPENSEARCH_JAVA_OPTS=-Xms1g -Xmx1g" \
  "$OS_IMAGE" > /dev/null

OS_URL="http://127.0.0.1:${OS_PORT}"
PG_URL="postgres://postgres:pgpw@127.0.0.1:${PG_PORT}/bench"

echo "waiting for 2-node OpenSearch cluster"
for _ in $(seq 1 120); do
  nodes=$(curl -sf "$OS_URL/_cluster/health" | python3 -c "import sys,json; print(json.load(sys.stdin).get('number_of_data_nodes',0))" 2>/dev/null || echo 0)
  [ "$nodes" = "2" ] && break
  sleep 1
done
[ "$nodes" = "2" ] || { echo "OpenSearch did not form a 2-node cluster" >&2; exit 1; }

echo "waiting for PostgreSQL and seeding $ROWS rows (~1 KB each)"
for _ in $(seq 1 60); do
  docker exec "$PG_C" pg_isready -h 127.0.0.1 -U postgres -d bench > /dev/null 2>&1 && break
  sleep 1
done
docker exec "$PG_C" psql -U postgres -d bench -c \
  "CREATE TABLE bench_items (id bigint primary key, payload text);
   INSERT INTO bench_items SELECT g, repeat('x', 960) || g::text FROM generate_series(1, ${ROWS}) g;" > /dev/null

cpu_usec() {
  local c="$1"
  docker exec "$c" sh -c 'awk "/usage_usec/{print \$2}" /sys/fs/cgroup/cpu.stat 2>/dev/null || cat /sys/fs/cgroup/cpuacct/cpuacct.usage 2>/dev/null || echo 0'
}

wait_green() {
  local idx="$1"
  for _ in $(seq 1 300); do
    st=$(curl -sf "$OS_URL/_cluster/health/${idx}" | python3 -c "import sys,json; print(json.load(sys.stdin).get('status',''))" 2>/dev/null || echo "")
    [ "$st" = "green" ] && return 0
    sleep 1
  done
  echo "index $idx did not reach green in 300s" >&2
  return 1
}

run_one() {
  local mode="$1"
  local iter="$2"
  local idx="mbs_${mode}_${iter}"
  local slot="mbs_${mode}_${iter}"

  curl -sf -XDELETE "$OS_URL/${idx}?ignore_unavailable=true" > /dev/null || true
  curl -sf -XDELETE "$OS_URL/.pg2osync_meta/_doc/postgres-${slot}" > /dev/null || true
  docker exec "$PG_C" psql -U postgres -d bench -c \
    "SELECT pg_drop_replication_slot('${slot}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='${slot}');
     DROP PUBLICATION IF EXISTS ${slot}_pub;" > /dev/null 2>&1 || true

  curl -sf -XPUT "$OS_URL/${idx}" -H 'Content-Type: application/json' \
    -d '{"settings":{"number_of_shards":2,"number_of_replicas":1}}' > /dev/null

  cat > "$CFG" <<TOML
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "${slot}"
publication = "${slot}_pub"

[target]
url = "${OS_URL}"
flavor = "opensearch"

[metrics]
bind = "127.0.0.1:${METRICS_PORT}"

[sync.items]
table = "public.bench_items"
index = "${idx}"
TOML

  local c1_before c2_before t0 t_loaded t_green rows_s load_s green_s cpu_s
  c1_before=$(cpu_usec "$OS1_C")
  c2_before=$(cpu_usec "$OS2_C")
  t0=$(date +%s.%N)

  if [ "$mode" = "old" ]; then
    curl -sf -XPUT "$OS_URL/${idx}/_settings" -H 'Content-Type: application/json' \
      -d '{"index":{"number_of_replicas":0,"refresh_interval":"-1"}}' > /dev/null
  fi

  PG2OSYNC_SOURCE_URL="$PG_URL" "$BIN" run -c "$CFG" > "$LOG" 2>&1 &
  PID=$!

  local ready=0
  for _ in $(seq 1 "$LOAD_LIMIT"); do
    if ! kill -0 "$PID" 2>/dev/null; then
      echo "pg2osync exited early during $mode #$iter:" >&2
      tail -n 30 "$LOG" >&2
      return 1
    fi
    if curl -sf "http://127.0.0.1:${METRICS_PORT}/readyz" > /dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 0.5
  done
  if [ "$ready" != 1 ]; then
    echo "$mode #$iter: the load was not ready after $((LOAD_LIMIT / 2))s:" >&2
    tail -n 30 "$LOG" >&2
    return 1
  fi
  local indexed
  curl -sf -XPOST "$OS_URL/${idx}/_refresh" > /dev/null
  indexed=$(curl -sf "$OS_URL/${idx}/_count" | python3 -c "import sys,json; print(json.load(sys.stdin)['count'])")
  if [ "$indexed" != "$ROWS" ]; then
    echo "$mode #$iter: $indexed documents for $ROWS rows" >&2
    return 1
  fi
  t_loaded=$(date +%s.%N)

  if [ "$mode" = "old" ]; then
    curl -sf -XPUT "$OS_URL/${idx}/_settings" -H 'Content-Type: application/json' \
      -d '{"index":{"number_of_replicas":1,"refresh_interval":null}}' > /dev/null
  fi
  curl -sf -XPOST "$OS_URL/${idx}/_refresh" > /dev/null
  wait_green "$idx"
  t_green=$(date +%s.%N)

  local c1_after c2_after
  c1_after=$(cpu_usec "$OS1_C")
  c2_after=$(cpu_usec "$OS2_C")

  kill "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
  PID=""
  # every run has a slot of its own and the server has a fixed number of them;
  # the server releases one a moment after its reader is gone
  local dropped=0
  for _ in $(seq 1 30); do
    if docker exec "$PG_C" psql -U postgres -d bench -qc \
      "SELECT pg_drop_replication_slot('${slot}'); DROP PUBLICATION ${slot}_pub;" > /dev/null 2>&1; then
      dropped=1
      break
    fi
    sleep 1
  done
  [ "$dropped" = 1 ] || { echo "cannot drop replication slot ${slot}" >&2; return 1; }

  read -r load_s green_s rows_s cpu_s < <(python3 -c "
t0=$t0; tl=$t_loaded; tg=$t_green; r=$ROWS
c=(($c1_after-$c1_before)+($c2_after-$c2_before))/1e6
ls=tl-t0; gs=tg-t0
print(f'{ls:.2f} {gs:.2f} {r/ls:.0f} {c:.2f}')
")
  printf "%-4s #%-2d  load=%6.2fs  to_green=%6.2fs  rows/s=%7s  cluster_cpu=%6.2fs\n" \
    "$mode" "$iter" "$load_s" "$green_s" "$rows_s" "$cpu_s"
}

echo "=== Running $RUNS alternating pairs (rows=$ROWS) ==="
for i in $(seq 1 "$RUNS"); do
  run_one old "$i"
  run_one new "$i"
done
