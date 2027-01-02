#!/usr/bin/env bash
# The source and the target must be reached although one name of the DNS search
# list is answered with SERVFAIL. musl gives up on the whole list at that answer,
# which left a pipeline standing for as long as a cluster's upstream resolver
# gave it.
#
#   ./dev/e2e-dns-search.sh <pipeline image> [postgres|mysql]
#
# A DNS server of its own knows the source and the target by name only. The
# source connection verifies the certificate against that name. Passes when a
# row of the first load and one written afterwards are in the index, so the SQL
# connection, the replication connection and the target were all reached.
set -euo pipefail

image=${1:?usage: $0 <pipeline image> [postgres|mysql]}
flavor=${2:-postgres}
python=python:3.12-alpine@sha256:3ed2b2d6f92e4b4fce1ae0ea0e6759f05799626387ec288962e947565ab7d3dc
opensearch=opensearchproject/opensearch:2.19.6@sha256:be67c71b8d0e5edf1e9825145501c0136c3b8221206e1ce782ce17b04d0280b5
postgres=postgres:17-alpine@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325
mysql=mysql:8.0@sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b
source_name=db.test.internal
target_name=target.test.internal
dns=pg2osync-dns-$$
source=pg2osync-dns-source-$$
target=pg2osync-dns-target-$$
pipeline=pg2osync-dns-run-$$
work=$(mktemp -d)
trap 'docker rm -f "$dns" "$source" "$target" "$pipeline" >/dev/null 2>&1; rm -rf "$work"' EXIT

address() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }

running() {
  [ "$(docker inspect -f '{{.State.Running}}' "$1")" = true ] || { docker logs "$1" 2>&1 | tail -20; exit 1; }
}

# A certificate for the source's name, and nothing else.
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=test-ca \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign \
  -keyout "$work/ca.key" -out "$work/ca.pem" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=$source_name" \
  -keyout "$work/server.key" -out "$work/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE\n' "$source_name" >"$work/ext"
openssl x509 -req -days 2 -in "$work/server.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" \
  -CAcreateserial -extfile "$work/ext" -out "$work/server.pem" 2>/dev/null
chmod 755 "$work"
chmod 644 "$work"/*

docker run -d --name "$target" -e discovery.type=single-node -e DISABLE_SECURITY_PLUGIN=true \
  -e DISABLE_INSTALL_DEMO_CONFIG=true -e OPENSEARCH_JAVA_OPTS='-Xms512m -Xmx512m' "$opensearch" >/dev/null

# the server wants a key that only it can read
take_certificates='cp /certs/server.pem /certs/server.key /certs/ca.pem /tmp/ && chown'
if [ "$flavor" = postgres ]; then
  docker run -d --name "$source" -e POSTGRES_PASSWORD=password -v "$work:/certs:ro" \
    --entrypoint sh "$postgres" -c "$take_certificates postgres /tmp/server.key && chmod 600 /tmp/server.key &&
      exec docker-entrypoint.sh postgres -c wal_level=logical -c ssl=on \
        -c ssl_cert_file=/tmp/server.pem -c ssl_key_file=/tmp/server.key" >/dev/null
  # Over TCP: during initialization the server listens on its socket only.
  sql() { docker exec "$source" psql -h 127.0.0.1 -U postgres -qc "$1"; }
  table=public.items
  url="postgres://postgres:password@$source_name:5432/postgres"
  settings='slot_name = "pg2osync"
publication = "pg2osync_pub"'
  create='create table if not exists items (id int primary key)'
else
  docker run -d --name "$source" -e MYSQL_ROOT_PASSWORD=password -e MYSQL_DATABASE=db \
    -v "$work:/certs:ro" --entrypoint sh "$mysql" -c "$take_certificates mysql /tmp/server.key &&
      exec docker-entrypoint.sh mysqld --ssl-ca=/tmp/ca.pem --ssl-cert=/tmp/server.pem --ssl-key=/tmp/server.key" >/dev/null
  sql() { docker exec -e MYSQL_PWD=password "$source" mysql -h 127.0.0.1 -uroot db -e "$1"; }
  table=db.items
  url="mysql://root:password@$source_name:3306/db"
  settings='server_id = 990001'
  create='create table if not exists items (id int primary key)'
fi
until sql "$create" >/dev/null 2>&1; do running "$source"; sleep 1; done
sql 'insert into items values (1)'
until docker exec "$target" curl -sf localhost:9200 >/dev/null 2>&1; do running "$target"; sleep 1; done

docker run -d --name "$dns" "$python" python3 -u -c '
import socket, struct, sys

names = dict(pair.split("=") for pair in sys.argv[1:])
server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
server.bind(("0.0.0.0", 53))
print("READY")
while True:
    query, client = server.recvfrom(4096)
    labels, at = [], 12
    while query[at]:
        labels.append(query[at + 1 : at + 1 + query[at]])
        at += 1 + query[at]
    asked = b".".join(labels).decode().lower()
    kind = struct.unpack("!H", query[at + 1 : at + 3])[0]
    broken = asked.removesuffix(".internal") in names
    rcode, answer = (2 if broken else 0 if asked in names else 3), b""
    if asked in names and kind == 1:
        answer = struct.pack("!HHHIH", 0xC00C, 1, 1, 5, 4) + socket.inet_aton(names[asked])
    header = query[:2] + struct.pack("!HHHHH", 0x8180 | rcode, 1, bool(answer), 0, 0)
    server.sendto(header + query[12 : at + 5] + answer, client)
' "$source_name=$(address "$source")" "$target_name=$(address "$target")" >/dev/null
until docker logs "$dns" 2>&1 | grep READY > /dev/null ; do running "$dns"; sleep 1; done

cat >"$work/pg2osync.toml" <<TOML
[source]
flavor = "$flavor"
url_env = "PG2OSYNC_SOURCE_URL"
sslmode = "verify-full"
sslrootcert = "/etc/pg2osync/ca.pem"
$settings

[target]
flavor = "opensearch"
url = "http://$target_name:9200"

[sync.items]
table = "$table"
TOML
chmod 644 "$work/pg2osync.toml"

docker run -d --name "$pipeline" --dns "$(address "$dns")" --dns-search internal --dns-option ndots:5 \
  -e PG2OSYNC_SOURCE_URL="$url" -v "$work/pg2osync.toml:/etc/pg2osync/pg2osync.toml:ro" \
  -v "$work/ca.pem:/etc/pg2osync/ca.pem:ro" "$image" >/dev/null

arrived() {
  for _ in $(seq 60); do
    docker exec "$target" curl -sf "localhost:9200/items/_doc/$1" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "FAIL: row $1 of the $flavor source did not arrive; the pipeline says:" >&2
  docker logs "$pipeline" 2>&1 | tail -8 >&2
  exit 1
}
arrived 1
sql 'insert into items values (2)'
arrived 2
echo "ok: source and target reached by name ($flavor)"
