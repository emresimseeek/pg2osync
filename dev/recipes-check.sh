#!/usr/bin/env bash
# Extract SQL, TOML, YAML, commands, and expected JSON from docs/recipes/*.md,
# run them against throwaway containers, and compare the resulting documents.
#
# Usage:
#   ./dev/recipes-check.sh                 # run default PG/Quorix/MySQL/Helm recipes
#   ./dev/recipes-check.sh first-sync-postgresql quorix
#   ./dev/recipes-check.sh opensearch      # starts OpenSearch 3.10.1 (heavier)
#   ./dev/recipes-check.sh operator        # checks operator manifests (kind when RECIPE_KIND=1)
#
# Environment:
#   PG2OSYNC_IMAGE         default: ghcr.io/emresimseeek/pg2osync:2.1.0
#   PG2OSYNC_VERIFY_IMAGE  default: pg2osync:e2e (has [verify] from main after 2.1.0)
#   QUORIX_IMAGE           default: ghcr.io/emresimseeek/quorix:1.3.0
#   POSTGRES_IMAGE         default: postgres:17-alpine
#   MYSQL_IMAGE            default: mysql:8.0
#   OPENSEARCH_IMAGE       default: opensearchproject/opensearch:3.10.1
#   RECIPE_TIMEOUT         seconds to wait for a document (default: 60)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RECIPES_DIR="$REPO_ROOT/docs/recipes"

PG2OSYNC_IMAGE="${PG2OSYNC_IMAGE:-ghcr.io/emresimseeek/pg2osync:2.1.0}"
PG2OSYNC_VERIFY_IMAGE="${PG2OSYNC_VERIFY_IMAGE:-pg2osync:e2e}"
QUORIX_IMAGE="${QUORIX_IMAGE:-ghcr.io/emresimseeek/quorix:1.3.0}"
POSTGRES_IMAGE="${POSTGRES_IMAGE:-postgres:17-alpine}"
MYSQL_IMAGE="${MYSQL_IMAGE:-mysql:8.0}"
OPENSEARCH_IMAGE="${OPENSEARCH_IMAGE:-opensearchproject/opensearch:3.10.1}"
RECIPE_TIMEOUT="${RECIPE_TIMEOUT:-60}"

RUN_ID="$$-$(date +%s)"
TMPDIR_BASE="$(mktemp -d "${TMPDIR:-/tmp}/pg2osync-recipes.${RUN_ID}.XXXXXX")"
CONTAINERS=()
NETWORK=""
PG_NAME=""
QX_NAME=""
QX_URL=""
MYSQL_NAME=""
OS_NAME=""
OS_URL=""
KIND_CLUSTER_ACTIVE=""

cleanup() {
  local rc=$?
  if [ -n "$KIND_CLUSTER_ACTIVE" ]; then
    kind delete cluster --name "$KIND_CLUSTER_ACTIVE" >/dev/null 2>&1 || true
  fi
  for c in ${CONTAINERS[@]+"${CONTAINERS[@]}"}; do
    docker rm -fv "$c" >/dev/null 2>&1 || true
  done
  if [ -n "$NETWORK" ]; then
    docker network rm "$NETWORK" >/dev/null 2>&1 || true
  fi
  rm -rf "$TMPDIR_BASE"
  exit "$rc"
}
trap cleanup EXIT INT TERM

log() {
  printf '[recipes-check] %s\n' "$*"
}

die() {
  printf '[recipes-check] FAIL: %s\n' "$*" >&2
  exit 1
}

# Extract sections from a recipe markdown file into a directory:
#   sql.sql, config.toml, config.yaml, command.sh, expected.json, check.sh
extract_recipe() {
  local md="$1"
  local out="$2"
  mkdir -p "$out"
  python3 - "$md" "$out" <<'PY'
import pathlib, re, sys

md_path = pathlib.Path(sys.argv[1])
out = pathlib.Path(sys.argv[2])
text = md_path.read_text(encoding="utf-8")

sections = {}
cur = None
buf = []
for line in text.splitlines():
    if line.startswith("## "):
        if cur is not None:
            sections[cur] = "\n".join(buf)
        cur = line[3:].strip().lower()
        buf = []
    else:
        if cur is not None:
            buf.append(line)
if cur is not None:
    sections[cur] = "\n".join(buf)

def first_block(section_name, lang):
    body = sections.get(section_name, "")
    m = re.search(rf"```{lang}\s*\n(.*?)\n```", body, re.S)
    return m.group(1) if m else None

mapping = [
    ("source sql", "sql", "sql.sql"),
    ("configuration", "toml", "config.toml"),
    ("configuration", "yaml", "config.yaml"),
    ("command", "sh", "command.sh"),
    ("resulting document", "json", "expected.json"),
    ("check", "sh", "check.sh"),
    ("future partitions", "sql", "future.sql"),
]
for sec, lang, fname in mapping:
    content = first_block(sec, lang)
    if content is not None:
        (out / fname).write_text(content + "\n", encoding="utf-8")

# Optional extra blocks for composite-keys second case
ck_body = sections.get("composite key with a unique `id` column (no `replica identity full`)", "")
if ck_body:
    sqls = re.findall(r"```sql\s*\n(.*?)\n```", ck_body, re.S)
    tomls = re.findall(r"```toml\s*\n(.*?)\n```", ck_body, re.S)
    if len(sqls) >= 1:
        (out / "ck2_setup.sql").write_text(sqls[0] + "\n", encoding="utf-8")
    if len(sqls) >= 2:
        (out / "ck2_mut.sql").write_text(sqls[1] + "\n", encoding="utf-8")
    if tomls:
        (out / "ck2.toml").write_text(tomls[0] + "\n", encoding="utf-8")
PY
}

doc_path_from_recipe() {
  local dir="$1"
  python3 - "$dir" <<'PY'
import json, pathlib, re, sys

d = pathlib.Path(sys.argv[1])
expected = json.loads((d / "expected.json").read_text(encoding="utf-8"))
doc_id = expected.get("_id")

index = None
if (d / "check.sh").exists():
    chk = (d / "check.sh").read_text(encoding="utf-8")
    m = re.search(r"http://(?:localhost|127\.0\.0\.1):9200/([^/\s]+)/_doc/([^\s|'\"?]+)", chk)
    if m:
        index = m.group(1)
        if doc_id is None:
            doc_id = m.group(2)

if index is None and (d / "config.toml").exists():
    txt = (d / "config.toml").read_text(encoding="utf-8")
    m_sec = re.search(r"^\[sync\.([^\].]+)\]", txt, re.M)
    m_idx = re.search(r'^index\s*=\s*"([^"]+)"', txt, re.M)
    if m_idx:
        index = m_idx.group(1)
    elif m_sec:
        index = m_sec.group(1)

if not index or doc_id is None:
    sys.exit("could not determine index/_doc/id for recipe")

print(f"{index}\t{doc_id}")
PY
}

source_url_from_recipe() {
  local dir="$1"
  local kind="${2:-pg}"
  python3 - "$dir" "$kind" <<'PY'
import pathlib, re, sys

d = pathlib.Path(sys.argv[1])
kind = sys.argv[2]
default = "postgres://postgres:postgres@pg:5432/appdb" if kind == "pg" else "mysql://sync_user:sync_pass@mysql:3306/appdb"
if (d / "command.sh").exists():
    txt = (d / "command.sh").read_text(encoding="utf-8")
    m = re.search(r'export\s+PG2OSYNC_SOURCE_URL="([^"]+)"', txt)
    if m:
        url = (
            m.group(1)
            .replace("localhost:5432", "pg:5432")
            .replace("127.0.0.1:5432", "pg:5432")
            .replace("localhost:3306", "mysql:3306")
            .replace("127.0.0.1:3306", "mysql:3306")
        )
        print(url)
        sys.exit(0)
print(default)
PY
}

rewrite_toml_for_net() {
  local src="$1"
  local dst="$2"
  local target_host="${3:-quorix}"
  sed -E \
    -e "s|http://localhost:9200|http://${target_host}:9200|g" \
    -e "s|http://127\.0\.0\.1:9200|http://${target_host}:9200|g" \
    -e 's|bind = "127\.0\.0\.1:9100"|bind = "0.0.0.0:9100"|g' \
    "$src" > "$dst"
}

compare_doc() {
  local actual_file="$1"
  local expected_file="$2"
  local label="$3"
  python3 - "$actual_file" "$expected_file" "$label" <<'PY'
import json, sys

actual_raw = json.load(open(sys.argv[1], encoding="utf-8"))
expected = json.load(open(sys.argv[2], encoding="utf-8"))
label = sys.argv[3]

if "_id" in expected and "_source" in expected:
    actual = {"_id": actual_raw.get("_id"), "_source": actual_raw.get("_source")}
else:
    actual = actual_raw.get("_source")

if actual != expected:
    print(f"MISMATCH in {label}:", file=sys.stderr)
    print(f"  expected: {json.dumps(expected, sort_keys=True)}", file=sys.stderr)
    print(f"  actual:   {json.dumps(actual, sort_keys=True)}", file=sys.stderr)
    sys.exit(1)
print(f"[recipes-check] OK {label}: document matches")
PY
}

ensure_network() {
  if [ -z "$NETWORK" ]; then
    NETWORK="pg2osync-rcp-net-${RUN_ID}"
    docker network create "$NETWORK" >/dev/null
  fi
}

ensure_pg() {
  ensure_network
  if [ -n "$PG_NAME" ]; then
    return
  fi
  PG_NAME="pg2osync-rcp-pg-${RUN_ID}"
  CONTAINERS+=("$PG_NAME")
  log "starting PostgreSQL ($POSTGRES_IMAGE)"
  docker run -d --name "$PG_NAME" --network "$NETWORK" --network-alias pg \
    -e POSTGRES_USER=postgres \
    -e POSTGRES_PASSWORD=postgres \
    -e POSTGRES_DB=appdb \
    "$POSTGRES_IMAGE" \
    postgres -c wal_level=logical -c max_wal_senders=10 -c max_replication_slots=10 >/dev/null
  local i
  for i in $(seq 1 60); do
    docker exec "$PG_NAME" pg_isready -h 127.0.0.1 -U postgres -d appdb >/dev/null 2>&1 && return 0
    sleep 1
  done
  die "PostgreSQL did not become ready"
}

ensure_quorix() {
  ensure_network
  if [ -n "$QX_NAME" ]; then
    return
  fi
  QX_NAME="pg2osync-rcp-qx-${RUN_ID}"
  CONTAINERS+=("$QX_NAME")
  log "starting Quorix ($QUORIX_IMAGE)"
  docker run -d --name "$QX_NAME" --network "$NETWORK" --network-alias quorix \
    -p 127.0.0.1::9200 \
    "$QUORIX_IMAGE" >/dev/null
  local port
  port="$(docker port "$QX_NAME" 9200/tcp | head -n1 | awk -F: '{print $NF}')"
  QX_URL="http://127.0.0.1:${port}"
  local i
  for i in $(seq 1 60); do
    curl -sf "$QX_URL/" >/dev/null 2>&1 && return 0
    sleep 1
  done
  die "Quorix did not become ready"
}

ensure_opensearch() {
  ensure_network
  if [ -n "$OS_NAME" ]; then
    return
  fi
  OS_NAME="pg2osync-rcp-os-${RUN_ID}"
  CONTAINERS+=("$OS_NAME")
  log "starting OpenSearch ($OPENSEARCH_IMAGE)"
  docker run -d --name "$OS_NAME" --network "$NETWORK" --network-alias opensearch \
    -p 127.0.0.1::9200 \
    -e discovery.type=single-node \
    -e DISABLE_SECURITY_PLUGIN=true \
    -e OPENSEARCH_JAVA_OPTS="-Xms512m -Xmx512m" \
    "$OPENSEARCH_IMAGE" >/dev/null
  local port
  port="$(docker port "$OS_NAME" 9200/tcp | head -n1 | awk -F: '{print $NF}')"
  OS_URL="http://127.0.0.1:${port}"
  local i
  for i in $(seq 1 90); do
    curl -sf "$OS_URL/_cluster/health" >/dev/null 2>&1 && return 0
    sleep 2
  done
  die "OpenSearch did not become ready"
}

ensure_mysql() {
  ensure_network
  if [ -n "$MYSQL_NAME" ]; then
    return
  fi
  MYSQL_NAME="pg2osync-rcp-my-${RUN_ID}"
  CONTAINERS+=("$MYSQL_NAME")
  log "starting MySQL ($MYSQL_IMAGE)"
  docker run -d --name "$MYSQL_NAME" --network "$NETWORK" --network-alias mysql \
    -e MYSQL_ROOT_PASSWORD=mysqlpw \
    -e MYSQL_DATABASE=appdb \
    "$MYSQL_IMAGE" \
    --log-bin=mysql-bin --binlog-format=ROW --binlog-row-image=FULL \
    --gtid-mode=ON --enforce-gtid-consistency=ON --server-id=101 >/dev/null
  local i
  for i in $(seq 1 60); do
    docker exec "$MYSQL_NAME" mysqladmin ping -h 127.0.0.1 -pmysqlpw >/dev/null 2>&1 && return 0
    sleep 2
  done
  die "MySQL did not become ready"
}

reset_pg() {
  docker exec "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 -c "
    DO \$\$
    DECLARE r record;
    BEGIN
      FOR r IN SELECT evtname FROM pg_event_trigger WHERE evtname LIKE 'events_%' LOOP
        EXECUTE format('DROP EVENT TRIGGER IF EXISTS %I', r.evtname);
      END LOOP;
      FOR r IN SELECT slot_name FROM pg_replication_slots WHERE slot_type = 'logical' LOOP
        BEGIN
          PERFORM pg_drop_replication_slot(r.slot_name);
        EXCEPTION WHEN others THEN NULL;
        END;
      END LOOP;
      FOR r IN SELECT pubname FROM pg_publication LOOP
        EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.pubname);
      END LOOP;
      FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'public' LOOP
        EXECUTE format('DROP TABLE IF EXISTS public.%I CASCADE', r.tablename);
      END LOOP;
    END \$\$;
    DROP FUNCTION IF EXISTS public.set_partition_replica_identity_full();
    DROP ROLE IF EXISTS sync_user;
  " >/dev/null
}

reset_target() {
  local turl="$1"
  local idx
  for idx in $(curl -sf "$turl/_cat/indices?h=index" 2>/dev/null || true); do
    case "$idx" in
      ""|".*") continue ;;
    esac
    curl -sf -X DELETE "$turl/$idx" >/dev/null 2>&1 || true
  done
  curl -sf -X DELETE "$turl/.pg2osync_meta" >/dev/null 2>&1 || true
  curl -sf -X DELETE "$turl/.pg2osync_rejects" >/dev/null 2>&1 || true
}

wait_for_doc() {
  local base_url="$1"
  local index="$2"
  local doc_id="$3"
  local out="$4"
  local deadline=$(( $(date +%s) + RECIPE_TIMEOUT ))
  local url="${base_url}/${index}/_doc/${doc_id}"
  while [ "$(date +%s)" -lt "$deadline" ]; do
    curl -sf -X POST "${base_url}/${index}/_refresh" >/dev/null 2>&1 || true
    if curl -sf "$url" -o "$out" 2>/dev/null; then
      if python3 - "$out" <<'PY' 2>/dev/null
import json, sys
d = json.load(open(sys.argv[1], encoding="utf-8"))
sys.exit(0 if d.get("found") is True else 1)
PY
      then
        return 0
      fi
    fi
    sleep 1
  done
  return 1
}

wait_for_404() {
  local base_url="$1"
  local index="$2"
  local doc_id="$3"
  local deadline=$(( $(date +%s) + RECIPE_TIMEOUT ))
  local url="${base_url}/${index}/_doc/${doc_id}"
  while [ "$(date +%s)" -lt "$deadline" ]; do
    curl -sf -X POST "${base_url}/${index}/_refresh" >/dev/null 2>&1 || true
    local code
    code="$(curl -s -o /dev/null -w '%{http_code}' "$url" || true)"
    [ "$code" = "404" ] && return 0
    sleep 1
  done
  return 1
}

run_pg_recipe() {
  local name="$1"
  local target_kind="${2:-quorix}"
  local image="${3:-$PG2OSYNC_IMAGE}"
  local md="$RECIPES_DIR/${name}.md"
  [ -f "$md" ] || die "missing recipe file: $md"

  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  [ -f "$rdir/sql.sql" ] || die "$name: missing SQL block"
  [ -f "$rdir/config.toml" ] || die "$name: missing TOML block"
  [ -f "$rdir/expected.json" ] || die "$name: missing expected JSON block"

  ensure_pg
  local turl=""
  local thost="quorix"
  if [ "$target_kind" = "opensearch" ]; then
    ensure_opensearch
    turl="$OS_URL"
    thost="opensearch"
  else
    ensure_quorix
    turl="$QX_URL"
  fi
  reset_pg
  reset_target "$turl"

  log "[$name] applying source SQL"
  docker exec -i "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 < "$rdir/sql.sql" >/dev/null

  mkdir -p "$rdir/cfg"
  rewrite_toml_for_net "$rdir/config.toml" "$rdir/cfg/pg2osync.toml" "$thost"
  local src_url
  src_url="$(source_url_from_recipe "$rdir" pg)"

  log "[$name] running validate"
  docker run --rm --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" \
    -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$image" validate -c /cfg/pg2osync.toml

  local runner="pg2osync-rcp-run-${name}-${RUN_ID}"
  CONTAINERS+=("$runner")
  log "[$name] starting run ($image)"
  docker run -d --name "$runner" --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" \
    -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$image" run -c /cfg/pg2osync.toml >/dev/null

  local info index doc_id
  info="$(doc_path_from_recipe "$rdir")"
  index="${info%%$'\t'*}"
  doc_id="${info#*$'\t'}"

  if ! wait_for_doc "$turl" "$index" "$doc_id" "$rdir/actual.json"; then
    docker logs "$runner" >&2 || true
    die "[$name] document ${index}/_doc/${doc_id} did not appear within ${RECIPE_TIMEOUT}s"
  fi

  compare_doc "$rdir/actual.json" "$rdir/expected.json" "$name"

  if [ "$name" = "soft-delete-and-filters" ]; then
    wait_for_404 "$turl" "articles" "2" || die "[$name] filtered row 2 appeared"
    wait_for_404 "$turl" "articles" "3" || die "[$name] soft-deleted row 3 appeared"
    docker exec "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 \
      -c "UPDATE public.articles SET deleted_at = now() WHERE id = 1;" >/dev/null
    wait_for_404 "$turl" "articles" "1" || die "[$name] soft-deleting row 1 did not remove document"
    log "OK $name: rows 2 and 3 excluded, updating deleted_at removed row 1"
  fi

  if [ "$name" = "counted-tables" ]; then
    wait_for_doc "$turl" "contacts" "43" "$rdir/zero.json" || die "[$name] parent 43 missing"
    python3 - "$rdir/zero.json" <<'PY'
import json, sys
src = json.load(open(sys.argv[1], encoding="utf-8"))["_source"]
assert src.get("open_deals") == 0, f"expected open_deals=0, got {src}"
PY
    log "OK $name: parent 43 carries open_deals=0"
  fi

  if [ "$name" = "partitions" ]; then
    local rels
    rels="$(docker exec "$PG_NAME" psql -U postgres -d appdb -tAc "SELECT string_agg(relname || '=' || relreplident::text, ',' ORDER BY relname) FROM pg_class WHERE relispartition AND relkind = 'r' AND relname LIKE 'events_%';")"
    [ "$rels" = "events_2026_01=f,events_2026_02=f" ] || die "[$name] unexpected leaf relreplident: $rels"
    log "OK $name: leaf partitions have relreplident=f ($rels)"
    docker exec -i "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 < "$rdir/future.sql" >/dev/null
    local rel3
    rel3="$(docker exec "$PG_NAME" psql -U postgres -d appdb -tAc "SELECT relreplident::text FROM pg_class WHERE relname = 'events_2026_03';")"
    [ "$rel3" = "f" ] || die "[$name] future partition events_2026_03 got relreplident='$rel3', expected 'f'"
    log "OK $name: event trigger set events_2026_03 relreplident=f"
  fi

  if [ "$name" = "permissions-and-rls" ]; then
    local role_flags
    role_flags="$(docker exec "$PG_NAME" psql -U postgres -d appdb -tAc "SELECT rolreplication || ',' || rolbypassrls FROM pg_roles WHERE rolname = 'sync_user';")"
    [ "$role_flags" = "true,true" ] || die "[$name] unexpected sync_user flags: $role_flags"
    log "OK $name: sync_user has rolreplication=true,rolbypassrls=true"
  fi

  if [ "$name" = "composite-keys" ]; then
    wait_for_doc "$turl" "tenant_orders" "globex:1001" "$rdir/globex.json" || die "[$name] globex:1001 missing"
    log "OK $name: second tenant document globex:1001 present"
    docker rm -fv "$runner" >/dev/null 2>&1 || true

    # Prove second case: composite PK (tenant_id, id) with id = "{id}" and DEFAULT replica identity
    reset_pg
    reset_target "$turl"
    docker exec -i "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 < "$rdir/ck2_setup.sql" >/dev/null
    cat > "$rdir/cfg/ck2.toml" <<EOF
[source]
url_env = "PG2OSYNC_SOURCE_URL"
slot_name = "pg2osync_composite_uuid"
publication = "pg2osync_pub"

[target]
url = "http://${thost}:9200"

[metrics]
enabled = true
bind = "0.0.0.0:9100"

EOF
    cat "$rdir/ck2.toml" >> "$rdir/cfg/ck2.toml"
    local ck2="pg2osync-rcp-ck2-${RUN_ID}"
    CONTAINERS+=("$ck2")
    docker run -d --name "$ck2" --network "$NETWORK" \
      -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
      "$image" run -c /cfg/ck2.toml >/dev/null
    local uuid="11111111-1111-1111-1111-111111111111"
    wait_for_doc "$turl" "tenant_items" "$uuid" "$rdir/ck2_ins.json" || { docker logs "$ck2" >&2 || true; die "[$name] tenant_items insert missing"; }
    # Verify UPDATE line then DELETE line from recipe
    head -n1 "$rdir/ck2_mut.sql" | docker exec -i "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 >/dev/null
    local deadline=$(( $(date +%s) + 30 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
      curl -sf -X POST "${turl}/tenant_items/_refresh" >/dev/null 2>&1 || true
      if curl -sf "${turl}/tenant_items/_doc/${uuid}" | grep '"closed"' > /dev/null ; then
        break
      fi
      sleep 1
    done
    curl -sf "${turl}/tenant_items/_doc/${uuid}" | grep '"closed"' > /dev/null || { docker logs "$ck2" >&2 || true; die "[$name] tenant_items update did not land"; }
    tail -n1 "$rdir/ck2_mut.sql" | docker exec -i "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 >/dev/null
    wait_for_404 "$turl" "tenant_items" "$uuid" || { docker logs "$ck2" >&2 || true; die "[$name] tenant_items delete did not land"; }
    log "OK $name: composite PK with unique id={id} handled INSERT/UPDATE/DELETE with REPLICA IDENTITY DEFAULT"
    docker rm -fv "$ck2" >/dev/null 2>&1 || true
  fi

  if [ "$name" = "verify" ]; then
    curl -sf -X POST "${turl}/products/_doc/1" -H 'Content-Type: application/json' \
      -d '{"id":1,"name":"corrupted","price":"999.00"}' >/dev/null
    curl -sf -X POST "${turl}/products/_refresh" >/dev/null 2>&1 || true
    # Wait for verify pass to repair doc 1 (pass starts promptly on startup)
    local deadline=$(( $(date +%s) + 90 ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
      curl -sf -X POST "${turl}/products/_refresh" >/dev/null 2>&1 || true
      curl -sf "${turl}/products/_doc/1" -o "$rdir/repaired.json" || true
      if grep -q '"espresso machine"' "$rdir/repaired.json" 2>/dev/null; then
        break
      fi
      sleep 2
    done
    compare_doc "$rdir/repaired.json" "$rdir/expected.json" "$name (after repair)"
  fi

  docker rm -fv "$runner" >/dev/null 2>&1 || true
}

run_mysql_recipe() {
  local name="mysql-mariadb"
  local md="$RECIPES_DIR/${name}.md"
  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  ensure_mysql
  ensure_quorix
  reset_target "$QX_URL"

  docker exec "$MYSQL_NAME" mysql -uroot -pmysqlpw appdb -e "DROP TABLE IF EXISTS products; DROP USER IF EXISTS 'sync_user'@'%';" >/dev/null 2>&1 || true
  log "[$name] applying source SQL"
  docker exec -i "$MYSQL_NAME" mysql -uroot -pmysqlpw appdb < "$rdir/sql.sql" >/dev/null

  mkdir -p "$rdir/cfg"
  rewrite_toml_for_net "$rdir/config.toml" "$rdir/cfg/pg2osync.toml" "quorix"
  local src_url
  src_url="$(source_url_from_recipe "$rdir" mysql)"

  log "[$name] running validate"
  docker run --rm --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" validate -c /cfg/pg2osync.toml

  local runner="pg2osync-rcp-mysql-${RUN_ID}"
  CONTAINERS+=("$runner")
  log "[$name] starting run"
  docker run -d --name "$runner" --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" run -c /cfg/pg2osync.toml >/dev/null

  wait_for_doc "$QX_URL" "products" "1" "$rdir/actual.json" || { docker logs "$runner" >&2 || true; die "[$name] products/_doc/1 missing"; }
  compare_doc "$rdir/actual.json" "$rdir/expected.json" "$name"
  docker rm -fv "$runner" >/dev/null 2>&1 || true
}

run_rejected_rows() {
  local name="rejected-rows"
  local md="$RECIPES_DIR/${name}.md"
  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  ensure_pg
  ensure_quorix
  reset_pg
  reset_target "$QX_URL"

  log "[$name] applying source SQL and strict mapping"
  docker exec -i "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 < "$rdir/sql.sql" >/dev/null
  curl -sf -X PUT "$QX_URL/orders" -H 'Content-Type: application/json' \
    -d '{"mappings":{"properties":{"id":{"type":"long"},"amount":{"type":"integer"}}}}' >/dev/null

  mkdir -p "$rdir/cfg"
  rewrite_toml_for_net "$rdir/config.toml" "$rdir/cfg/pg2osync.toml" "quorix"
  local src_url="postgres://postgres:postgres@pg:5432/appdb"

  local runner="pg2osync-rcp-rej-${RUN_ID}"
  CONTAINERS+=("$runner")
  docker run -d --name "$runner" --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" run -c /cfg/pg2osync.toml >/dev/null

  wait_for_doc "$QX_URL" "orders" "1" "$rdir/ok1.json" || { docker logs "$runner" >&2 || true; die "[$name] orders/_doc/1 missing"; }
  local deadline=$(( $(date +%s) + 30 ))
  local rej_out=""
  while [ "$(date +%s)" -lt "$deadline" ]; do
    rej_out="$(docker run --rm --network "$NETWORK" -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" "$PG2OSYNC_IMAGE" rejects -c /cfg/pg2osync.toml 2>&1 || true)"
    if echo "$rej_out" | grep "orders" > /dev/null ; then
      break
    fi
    sleep 1
  done
  echo "$rej_out" | grep "orders" > /dev/null || { docker logs "$runner" >&2 || true; die "[$name] row 2 was not quarantined: $rej_out"; }
  log "OK $name: row 2 quarantined while row 1 landed"

  docker exec "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 \
    -c "UPDATE public.orders SET amount = '200' WHERE id = 2;" >/dev/null
  docker stop -t 15 "$runner" >/dev/null
  docker rm "$runner" >/dev/null
  docker run --rm --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" rejects -c /cfg/pg2osync.toml --replay
  wait_for_doc "$QX_URL" "orders" "2" "$rdir/actual.json" || die "[$name] orders/_doc/2 missing after replay"
  compare_doc "$rdir/actual.json" "$rdir/expected.json" "$name"
}

run_metrics_and_alerts() {
  local name="metrics-and-alerts"
  local md="$RECIPES_DIR/${name}.md"
  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  ensure_pg
  ensure_quorix
  reset_pg
  reset_target "$QX_URL"

  docker exec "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 \
    -c "CREATE TABLE public.products (id bigint PRIMARY KEY, name text NOT NULL);" >/dev/null

  mkdir -p "$rdir/cfg"
  rewrite_toml_for_net "$rdir/config.toml" "$rdir/cfg/pg2osync.toml" "quorix"
  local src_url="postgres://postgres:postgres@pg:5432/appdb"
  local tok="recipe-test-token-123"
  local runner="pg2osync-rcp-met-${RUN_ID}"
  CONTAINERS+=("$runner")

  docker run -d --name "$runner" --network "$NETWORK" -p 127.0.0.1::9100 \
    -v "$rdir/cfg:/cfg:ro" \
    -e "PG2OSYNC_SOURCE_URL=$src_url" \
    -e "PG2OSYNC_METRICS_TOKEN=$tok" \
    "$PG2OSYNC_IMAGE" run -c /cfg/pg2osync.toml >/dev/null
  local mport
  mport="$(docker port "$runner" 9100/tcp | head -n1 | awk -F: '{print $NF}')"
  local deadline=$(( $(date +%s) + 30 ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    curl -sf "http://127.0.0.1:${mport}/healthz" >/dev/null 2>&1 && break
    sleep 1
  done

  local unauth auth ready
  unauth="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${mport}/metrics")"
  [ "$unauth" = "401" ] || die "[$name] expected 401 without token, got $unauth"
  auth="$(curl -sf -H "Authorization: Bearer $tok" "http://127.0.0.1:${mport}/metrics" | grep '^pg2osync_source_state' || true)"
  [ -n "$auth" ] || die "[$name] missing pg2osync_source_state with token"
  ready="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${mport}/readyz")"
  log "OK $name: /metrics unauth=$unauth, bearer token returned metrics, /healthz=200, /readyz=$ready"
  docker rm -fv "$runner" >/dev/null 2>&1 || true
}

run_rebuild_index() {
  local name="rebuild-index"
  local md="$RECIPES_DIR/${name}.md"
  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  ensure_pg
  ensure_quorix
  reset_pg
  reset_target "$QX_URL"

  log "[$name] applying source SQL"
  docker exec -i "$PG_NAME" psql -U postgres -d appdb -v ON_ERROR_STOP=1 < "$rdir/sql.sql" >/dev/null

  mkdir -p "$rdir/cfg"
  rewrite_toml_for_net "$rdir/config.toml" "$rdir/cfg/users-v2.toml" "quorix"
  sed -e 's/pg2osync_users_v2/pg2osync_users_v1/g' -e 's/users_v2/users_v1/g' \
    "$rdir/cfg/users-v2.toml" > "$rdir/cfg/users-v1.toml"

  local src_url="postgres://postgres:postgres@pg:5432/appdb"
  local v1="pg2osync-rcp-v1-${RUN_ID}"
  local v2="pg2osync-rcp-v2-${RUN_ID}"
  CONTAINERS+=("$v1" "$v2")

  docker run -d --name "$v1" --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" run -c /cfg/users-v1.toml >/dev/null
  wait_for_doc "$QX_URL" "users_v1" "1" "$rdir/v1.json" || { docker logs "$v1" >&2 || true; die "[$name] users_v1 did not load"; }
  curl -sf -X POST "$QX_URL/_aliases" -H 'Content-Type: application/json' \
    -d '{"actions":[{"add":{"index":"users_v1","alias":"users"}}]}' >/dev/null

  docker run -d --name "$v2" --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" run -c /cfg/users-v2.toml >/dev/null
  wait_for_doc "$QX_URL" "users_v2" "1" "$rdir/v2.json" || { docker logs "$v2" >&2 || true; die "[$name] users_v2 did not load"; }

  docker run --rm --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" status -c /cfg/users-v2.toml --caught-up --timeout 60

  docker stop -t 15 "$v2" >/dev/null
  docker rm "$v2" >/dev/null
  docker run --rm --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" switch-alias -c /cfg/users-v2.toml --alias users

  docker run -d --name "$v2" --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" run -c /cfg/users-v2.toml >/dev/null
  docker stop -t 15 "$v1" >/dev/null
  docker rm "$v1" >/dev/null
  docker run --rm --network "$NETWORK" \
    -v "$rdir/cfg:/cfg:ro" -e "PG2OSYNC_SOURCE_URL=$src_url" \
    "$PG2OSYNC_IMAGE" drop-slot -c /cfg/users-v1.toml

  local alias_target
  alias_target="$(curl -sf "$QX_URL/_alias/users" | python3 -c 'import json,sys; print(",".join(sorted(json.load(sys.stdin).keys())))')"
  [ "$alias_target" = "users_v2" ] || die "[$name] alias users points to '$alias_target', expected 'users_v2'"

  wait_for_doc "$QX_URL" "users" "1" "$rdir/actual.json" || die "[$name] users/_doc/1 missing through alias"
  compare_doc "$rdir/actual.json" "$rdir/expected.json" "$name"

  local old_slot
  old_slot="$(docker exec "$PG_NAME" psql -U postgres -d appdb -tAc "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pg2osync_users_v1';")"
  [ "$old_slot" = "0" ] || die "[$name] old slot pg2osync_users_v1 still exists"
  log "OK $name: alias switched to users_v2 and old slot dropped"
  docker rm -fv "$v2" >/dev/null 2>&1 || true
}

run_helm() {
  local name="helm"
  local md="$RECIPES_DIR/${name}.md"
  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  [ -f "$rdir/config.yaml" ] || die "$name: missing YAML block"

  if command -v helm >/dev/null 2>&1; then
    helm lint "$REPO_ROOT/deploy/helm/pg2osync"
    helm template pg2osync "$REPO_ROOT/deploy/helm/pg2osync" -f "$rdir/config.yaml" > "$rdir/rendered.yaml"
    grep -q "kind: Deployment" "$rdir/rendered.yaml" || die "[$name] rendered chart missing Deployment"
    grep -q "public.products" "$rdir/rendered.yaml" || die "[$name] rendered chart missing public.products"
    log "OK $name: helm lint and helm template passed"
  else
    log "SKIP $name: helm is not installed"
  fi
}

run_operator() {
  local name="operator"
  local md="$RECIPES_DIR/${name}.md"
  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  [ -f "$rdir/config.yaml" ] || die "$name: missing YAML block"

  grep -q "kind: Pg2osync" "$rdir/config.yaml" || die "[$name] missing kind: Pg2osync"
  grep -q "secretRefs:" "$rdir/config.yaml" || die "[$name] missing secretRefs"
  kubectl kustomize "$REPO_ROOT/deploy/operator" > "$rdir/op.yaml"
  grep -q "kind: CustomResourceDefinition" "$rdir/op.yaml" || die "[$name] kustomize missing CRD"
  grep -q "kind: Deployment" "$rdir/op.yaml" || die "[$name] kustomize missing Deployment"
  log "OK $name: operator kustomize and CR structure valid"
}

run_failover() {
  local name="failover"
  local md="$RECIPES_DIR/${name}.md"
  local rdir="$TMPDIR_BASE/$name"
  extract_recipe "$md" "$rdir"
  [ -f "$rdir/sql.sql" ] || die "$name: missing SQL block"
  [ -f "$rdir/config.toml" ] || die "$name: missing TOML block"
  [ -f "$rdir/expected.json" ] || die "$name: missing expected JSON block"

  # Full live two-server GTID failover uses dev/failover-probe.sh
  log "[$name] validating failover recipe structure; run dev/failover-probe.sh for two-server GTID promotion"
  grep -q 'server_id = 940401' "$rdir/config.toml" || die "[$name] missing server_id"
  grep -q 'flavor = "mysql"' "$rdir/config.toml" || die "[$name] missing flavor = mysql"
  log "OK $name: recipe structure valid (see dev/failover-probe.sh for live promotion)"
}

run_kind_helm_operator() {
  local cluster="${KIND_CLUSTER:-pg2osync-recipes}"
  local node_image="${KIND_NODE_IMAGE:-kindest/node:v1.34.11@sha256:44e222ee2132dab25ff87301682f89eb82c7880ea3a1bf543bfe9708fd08d67d}"
  local op_image="${PG2OSYNC_OPERATOR_IMAGE:-pg2osync-operator:e2e}"
  local kdir="$TMPDIR_BASE/kind"
  mkdir -p "$kdir"
  local kc="$kdir/kubeconfig"

  log "[kind] creating cluster $cluster"
  kind create cluster --name "$cluster" --image "$node_image" --kubeconfig "$kc" --wait 120s >/dev/null
  export KUBECONFIG="$kc"

  KIND_CLUSTER_ACTIVE="$cluster"
  log "[kind] loading cached images"
  local img arch platform
  for img in "$POSTGRES_IMAGE" "$QUORIX_IMAGE" "$PG2OSYNC_IMAGE" "$op_image"; do
    arch="$(docker image inspect --format '{{.Architecture}}' "$img")"
    platform="linux/${arch}"
    docker save "$img" | docker exec -i "${cluster}-control-plane" \
      ctr --namespace=k8s.io images import --platform "$platform" - >/dev/null
  done

  kubectl create namespace pg2osync >/dev/null
  cat > "$kdir/deps.yaml" <<YAML
apiVersion: apps/v1
kind: Deployment
metadata:
  name: postgres
  namespace: pg2osync
spec:
  replicas: 1
  selector:
    matchLabels: { app: postgres }
  template:
    metadata:
      labels: { app: postgres }
    spec:
      containers:
        - name: postgres
          image: ${POSTGRES_IMAGE}
          imagePullPolicy: IfNotPresent
          args: ["postgres", "-c", "wal_level=logical", "-c", "max_wal_senders=10", "-c", "max_replication_slots=10"]
          env:
            - { name: POSTGRES_USER, value: postgres }
            - { name: POSTGRES_PASSWORD, value: postgres }
            - { name: POSTGRES_DB, value: appdb }
          ports: [{ containerPort: 5432 }]
---
apiVersion: v1
kind: Service
metadata:
  name: postgres
  namespace: pg2osync
spec:
  selector: { app: postgres }
  ports: [{ port: 5432, targetPort: 5432 }]
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: quorix
  namespace: pg2osync
spec:
  replicas: 1
  selector:
    matchLabels: { app: quorix }
  template:
    metadata:
      labels: { app: quorix }
    spec:
      containers:
        - name: quorix
          image: ${QUORIX_IMAGE}
          imagePullPolicy: IfNotPresent
          ports: [{ containerPort: 9200 }]
---
apiVersion: v1
kind: Service
metadata:
  name: quorix
  namespace: pg2osync
spec:
  selector: { app: quorix }
  ports: [{ port: 9200, targetPort: 9200 }]
YAML
  kubectl apply -f "$kdir/deps.yaml" >/dev/null
  kubectl -n pg2osync rollout status deployment/postgres --timeout=120s
  kubectl -n pg2osync rollout status deployment/quorix --timeout=120s

  local ready_i
  for ready_i in $(seq 1 60); do
    kubectl -n pg2osync exec deploy/postgres -- pg_isready -h 127.0.0.1 -U postgres -d appdb >/dev/null 2>&1 && break
    sleep 1
  done
  kubectl -n pg2osync exec deploy/postgres -- pg_isready -h 127.0.0.1 -U postgres -d appdb >/dev/null 2>&1 \
    || die "[kind] postgres did not become ready"

  kubectl -n pg2osync exec deploy/postgres -- psql -h 127.0.0.1 -U postgres -d appdb -v ON_ERROR_STOP=1 -c "
    CREATE TABLE public.products (id bigint PRIMARY KEY, name text NOT NULL, price numeric(10, 2) NOT NULL);
    INSERT INTO public.products VALUES (1, 'espresso machine', 249.00), (2, 'burr grinder', 129.50);
  " >/dev/null

  kubectl -n pg2osync create secret generic pg2osync-credentials \
    --from-literal=PG2OSYNC_SOURCE_URL='postgres://postgres:postgres@postgres:5432/appdb' \
    --from-literal=PG2OSYNC_TARGET_PASSWORD='' >/dev/null

  # 1. Helm recipe
  extract_recipe "$RECIPES_DIR/helm.md" "$kdir/helm"
  sed -e 's|http://opensearch.search.svc:9200|http://quorix:9200|g' \
      -e 's|slot_name: pg2osync|slot_name: pg2osync_helm|g' \
      -e '/username:/d' \
      -e '/password_env:/d' \
      "$kdir/helm/config.yaml" > "$kdir/helm-values.yaml"
  log "[helm-kind] installing Helm chart"
  helm install pg2osync "$REPO_ROOT/deploy/helm/pg2osync" \
    --namespace pg2osync -f "$kdir/helm-values.yaml" \
    --set image.pullPolicy=IfNotPresent >/dev/null
  kubectl -n pg2osync rollout status deployment/pg2osync --timeout=120s
  local hz
  hz="$(kubectl get --raw "/api/v1/namespaces/pg2osync/services/pg2osync:9100/proxy/healthz")"
  [ -n "$hz" ] || die "[helm-kind] /healthz empty"
  kubectl -n pg2osync port-forward svc/quorix 19209:9200 >/dev/null 2>&1 &
  local pf_pid=$!
  sleep 2
  local found=0
  local i
  for i in $(seq 1 60); do
    curl -sf -X POST http://127.0.0.1:19209/products/_refresh >/dev/null 2>&1 || true
    if curl -sf http://127.0.0.1:19209/products/_doc/1 2>/dev/null | grep '"espresso machine"' > /dev/null ; then
      found=1
      break
    fi
    sleep 1
  done
  if [ "$found" != "1" ]; then
    kill "$pf_pid" >/dev/null 2>&1 || true
    wait "$pf_pid" >/dev/null 2>&1 || true
    kubectl -n pg2osync logs deploy/pg2osync --tail=40 >&2 || true
    die "[helm-kind] products/_doc/1 missing"
  fi
  log "OK helm (kind): rollout succeeded, /healthz answered ($hz), products/_doc/1 landed in Quorix"
  helm uninstall pg2osync -n pg2osync >/dev/null
  kubectl -n pg2osync wait --for=delete pod -l app.kubernetes.io/name=pg2osync --timeout=60s >/dev/null 2>&1 || true
  kubectl -n pg2osync exec deploy/postgres -- psql -h 127.0.0.1 -U postgres -d appdb -c "SELECT pg_drop_replication_slot('pg2osync_helm'); DROP PUBLICATION IF EXISTS pg2osync_pub;" >/dev/null 2>&1 || true
  curl -sf -X DELETE http://127.0.0.1:19209/products >/dev/null 2>&1 || true
  curl -sf -X DELETE http://127.0.0.1:19209/.pg2osync_meta >/dev/null 2>&1 || true
  kill "$pf_pid" >/dev/null 2>&1 || true
  wait "$pf_pid" >/dev/null 2>&1 || true

  # 2. Operator recipe
  extract_recipe "$RECIPES_DIR/operator.md" "$kdir/operator"
  kubectl kustomize "$REPO_ROOT/deploy/operator" | sed \
    -e "s|ghcr.io/emresimseeek/pg2osync-operator:2.1.0|${op_image}|g" \
    -e "s|imagePullPolicy: Always|imagePullPolicy: IfNotPresent|g" \
    > "$kdir/op-manifests.yaml"
  log "[operator-kind] installing operator manifests"
  kubectl apply -f "$kdir/op-manifests.yaml" >/dev/null
  kubectl -n pg2osync rollout status deployment/pg2osync-operator --timeout=120s
  kubectl apply -f "$kdir/operator/config.yaml" >/dev/null
  for i in $(seq 1 60); do
    kubectl -n pg2osync get deployment/shop >/dev/null 2>&1 && break
    sleep 1
  done
  kubectl -n pg2osync rollout status deployment/shop --timeout=120s
  kubectl -n pg2osync port-forward svc/quorix 19209:9200 >/dev/null 2>&1 &
  pf_pid=$!
  sleep 2
  found=0
  for i in $(seq 1 60); do
    curl -sf -X POST http://127.0.0.1:19209/products/_refresh >/dev/null 2>&1 || true
    if curl -sf http://127.0.0.1:19209/products/_doc/1 2>/dev/null | grep '"espresso machine"' > /dev/null ; then
      found=1
      break
    fi
    sleep 1
  done
  kill "$pf_pid" >/dev/null 2>&1 || true
  wait "$pf_pid" >/dev/null 2>&1 || true
  [ "$found" = "1" ] || { kubectl -n pg2osync logs deploy/shop --tail=40 >&2 || true; die "[operator-kind] products/_doc/1 missing"; }

  local ready
  ready="$(kubectl -n pg2osync get pg2osync shop -o jsonpath='{.status.ready}')"
  [ "$ready" = "true" ] || die "[operator-kind] Pg2osync status.ready='$ready', expected 'true'"

  kubectl -n pg2osync delete pg2osync shop >/dev/null
  kubectl -n pg2osync wait --for=delete deployment/shop --timeout=60s >/dev/null
  local slot_left
  slot_left="$(kubectl -n pg2osync exec deploy/postgres -- psql -h 127.0.0.1 -U postgres -d appdb -tAc "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'pg2osync_shop';")"
  [ "$slot_left" = "1" ] || die "[operator-kind] expected slot pg2osync_shop to survive CR deletion, got count=$slot_left"
  log "OK operator (kind): CR deployed, status.ready=true, products/_doc/1 landed, deleting CR kept slot pg2osync_shop"

  kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
  KIND_CLUSTER_ACTIVE=""
}

run_one() {
  case "$1" in
    first-sync-postgresql|quorix|embedded-tables|partitions|permissions-and-rls|composite-keys|counted-tables|many-to-many|rename-and-transform|soft-delete-and-filters)
      run_pg_recipe "$1" quorix "$PG2OSYNC_IMAGE"
      ;;
    opensearch)
      run_pg_recipe "$1" opensearch "$PG2OSYNC_IMAGE"
      ;;
    verify)
      run_pg_recipe "$1" quorix "$PG2OSYNC_VERIFY_IMAGE"
      ;;
    mysql-mariadb)
      run_mysql_recipe
      ;;
    rejected-rows)
      run_rejected_rows
      ;;
    metrics-and-alerts)
      run_metrics_and_alerts
      ;;
    rebuild-index)
      run_rebuild_index
      ;;
    helm)
      run_helm
      ;;
    operator)
      run_operator
      ;;
    kind)
      run_kind_helm_operator
      ;;
    failover)
      run_failover
      ;;
    *)
      die "unknown recipe: $1"
      ;;
  esac
}

if [ "$#" -gt 0 ]; then
  TARGETS=("$@")
else
  TARGETS=(
    first-sync-postgresql
    quorix
    embedded-tables
    partitions
    permissions-and-rls
    composite-keys
    counted-tables
    many-to-many
    rename-and-transform
    soft-delete-and-filters
    rejected-rows
    metrics-and-alerts
    rebuild-index
    mysql-mariadb
    verify
    helm
    operator
    failover
  )
fi

for t in "${TARGETS[@]}"; do
  run_one "$t"
done

log "RESULT: all ${#TARGETS[@]} recipe check(s) completed"
