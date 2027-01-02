# Failover

Resume streaming after a primary database promotion without running a full initial load or losing writes whose new binlog coordinates are lower than the old primary's.

## Source SQL

On MySQL 8.0+, both the primary and replica need row-based binary logging with GTIDs enabled (`--log-bin=mysql-bin --binlog-format=ROW --binlog-row-image=FULL --gtid-mode=ON --enforce-gtid-consistency=ON --log-replica-updates=ON`):

```sql
CREATE TABLE fo (
    id int PRIMARY KEY,
    v  varchar(40) NOT NULL
);

INSERT INTO fo VALUES (1, 'one'), (2, 'two');
```

## Configuration

Use the same `server_id` and index so the promoted primary continues from the GTID checkpoint stored in `.pg2osync_meta` and opens a new version generation when the new primary's binlog coordinate is lower.

```toml
[source]
flavor = "mysql"
url_env = "PG2OSYNC_SOURCE_URL"
server_id = 940401

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.fo]
table = "appdb.fo"
index = "fo"
```

## Command

After promoting the replica (`STOP REPLICA; RESET REPLICA ALL;`), stop the old process, point `PG2OSYNC_SOURCE_URL` at the new primary, and start pg2osync again:

```sh
# 1. On the promoted replica:
mysql -e "STOP REPLICA; RESET REPLICA ALL;"

# 2. Point pg2osync at the new primary and restart:
export PG2OSYNC_SOURCE_URL="mysql://sync_user:sync_pass@new-primary:3306/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

On PostgreSQL 17+, set `slot_failover = true` under `[source]` so logical replication slots are created with `failover = true` and survive standby promotion when slot synchronization is configured.

## Resulting document

Updates written on the promoted primary land over the earlier primary's documents under the new version generation:

```json
{
  "_id": "1",
  "_source": {
    "id": 1,
    "v": "changed-after-failover"
  }
}
```

## Check

Verify post-failover rows land, the checkpoint holds a `;gtid=` position, and the pipeline opened a new generation instead of reloading. In production, alert on `pg2osync_source_connected == 0`, `increase(pg2osync_reconnects_total[15m]) > 5`, `pg2osync_slot_lost == 1` (PostgreSQL), and `pg2osync_recovery_incomplete == 1`.

```sh
curl -s http://localhost:9200/fo/_doc/1 | jq '{_id, _source}'
curl -s http://localhost:9200/.pg2osync_meta/_doc/mysql-940401 | jq ._source.position
```

## Details

See [After a failover](../sources/postgresql.md#after-a-failover) and [Slot hygiene](../sources/postgresql.md#slot-hygiene) for PostgreSQL timelines and `slot_failover`, and run `dev/failover-probe.sh` to reproduce a live MySQL GTID failover.
