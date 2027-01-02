# Sync from MySQL and MariaDB

Copy a MySQL or MariaDB table into a search index and stream changes from the binary log in real time.

## Source SQL

Ensure binary logging is enabled (`log_bin`, `binlog_format = ROW`, and `binlog_row_image = FULL`). MySQL 8.0+ enables these by default; MariaDB requires `log_bin` in `my.cnf` and a restart.

```sql
CREATE TABLE products (
    id    bigint PRIMARY KEY,
    name  varchar(255) NOT NULL,
    price decimal(10, 2) NOT NULL
);

INSERT INTO products (id, name, price) VALUES
    (1, 'espresso machine', 249.00),
    (2, 'burr grinder', 129.50);

CREATE USER 'sync_user'@'%' IDENTIFIED BY 'sync_pass';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'sync_user'@'%';
```

## Configuration

Set `flavor = "mysql"` and a `server_id` that is unique among the server's replicas. Put the connection URL in `PG2OSYNC_SOURCE_URL`.

```toml
[source]
flavor = "mysql"
url_env = "PG2OSYNC_SOURCE_URL"
server_id = 424242

[target]
url = "http://localhost:9200"

[metrics]
enabled = true
bind = "127.0.0.1:9100"

[sync.products]
table = "appdb.products"
index = "products"
```

## Command

You can also print the MySQL setup script for any config with `pg2osync setup-sql -c pg2osync.toml`.

```sh
export PG2OSYNC_SOURCE_URL="mysql://sync_user:sync_pass@localhost:3306/appdb"
pg2osync validate -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

## Resulting document

MySQL `decimal` values are written as strings to keep decimal precision.

```json
{
  "_id": "1",
  "_source": {
    "id": 1,
    "name": "espresso machine",
    "price": "249.00"
  }
}
```

## Check

Read the document back and check the checkpoint status. In production, alert on `pg2osync_position_lag` and `pg2osync_source_state{state="halted"} == 1`.

```sh
curl -s http://localhost:9200/products/_doc/1 | jq '{_id, _source}'
pg2osync status -c pg2osync.toml
```

## Details

See [MySQL / MariaDB source](../sources/mysql.md) for TLS modes, authentication plugins, `LOCK TABLES` on MySQL before 8.0.22 without GTID, and `PARTIAL_JSON` restrictions.
