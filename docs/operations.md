# Operations

## Metrics

`GET http://<bind>/metrics` returns Prometheus text exposition. Defaults to
`127.0.0.1:9100`; set `[metrics] bind = "0.0.0.0:9100"` in a container.

Moving off loopback is what containers and Kubernetes need, and it is also the
moment the endpoint becomes reachable by anything that can route to the pod.
The exposition holds no credentials and no row data, but it does name every
table being synced and how far behind the pipeline is. Two ways to close that,
and they compose:

- `[metrics] token_env = "PG2OSYNC_METRICS_TOKEN"` requires a bearer token on
  `/metrics`. The process warns at startup when it is bound off loopback
  without one.
- A `NetworkPolicy` that admits only the Prometheus namespace to port 9100.
  This is the baseline Kubernetes pattern and is worth having either way.

Probes use `/healthz`, which is never authenticated — see [Health](#health)
for what it does and does not answer for.

| Series | Type | Meaning |
|---|---|---|
| `pg2osync_events_total{source,type}` | counter | Change events received from the source |
| `pg2osync_batches_flushed{source}` | counter | Requests the target accepted |
| `pg2osync_toast_readbacks_total{source}` | counter | Source rows returned to complete unchanged TOASTed columns |
| `pg2osync_waiting_for_commit{source}` | gauge | 1 while waiting for a commit of the source to become visible, or before the first copy for the transactions that were open then, 0 otherwise |
| `pg2osync_sink_errors_total{source}` | counter | Sink write failures |
| `pg2osync_sink_auth_errors_total{source}` | counter | Sink authentication or authorization failures (HTTP 401/403) |
| `pg2osync_sink_auth_failed{source}` | gauge | 1 while the sink is failing authentication or authorization, 0 otherwise |
| `pg2osync_recovery_incomplete{source}` | gauge | 1 while documents of deleted rows may be left because a sweep cannot run, 0 otherwise |
| `pg2osync_lease_state{source}` | gauge | Lease state: `0` pending, `1` held, `2` fenced, `3` lost |
| `pg2osync_lease_waiting{source[,holder]}` | gauge | 1 while waiting for another pipeline's lease to stop moving (with `holder` label), 0 otherwise |
| `pg2osync_rejected_total{source}` | counter | Documents the target refused that were quarantined instead of written |
| `pg2osync_transform_unconverted_total{source}` | counter | Values a configured transform could not convert, indexed as they were |
| `pg2osync_schema_drift_total{source,table}` | counter | Times a table changed shape under the running pipeline. The change is never applied, so the index and the table disagree until the index is rebuilt |
| `pg2osync_config_reloads_total{source,result}` | counter | Configuration reloads by outcome: `applied`, `invalid`, `refused` or `failed` |
| `pg2osync_reconnects_total{source}` | counter | Source reconnect attempts |
| `pg2osync_source_connected{source}` | gauge | 1 while streaming, 0 while reconnecting |
| `pg2osync_source_state{source,state}` | gauge | Exactly one `1` per source, on the state it is in: `starting`, `loading`, `streaming`, `reconnecting`, `halted`, `stopped` |
| `pg2osync_latency_ms{source,quantile}` | summary | Source commit to indexed |
| `pg2osync_position_current{source}` | gauge | Highest source position received, as a number: the WAL LSN on PostgreSQL, `(binlog file index << 32) \| offset` on MySQL |
| `pg2osync_position_confirmed{source}` | gauge | Highest position durably checkpointed, as the same number |
| `pg2osync_position_lag{source}` | gauge | Difference between the two: WAL bytes on PostgreSQL; on MySQL bytes within one binlog file, and `2^32` more per rotation in between. The three position gauges are absent in `mode = "poll"`, which has no source position |
| `pg2osync_slot_retained_bytes{source,slot}` | gauge | WAL a slot forbids the source from recycling (`restart_lsn`) — the number that fills a disk |
| `pg2osync_slot_confirmed_lag_bytes{source,slot}` | gauge | WAL bytes between the source head and `confirmed_flush_lsn` |
| `pg2osync_slot_safe_wal_size_bytes{source,slot}` | gauge | WAL that may still be written before the slot is lost (negative once past `max_slot_wal_keep_size`); **absent** when `max_slot_wal_keep_size` is unlimited |
| `pg2osync_slot_wal_status{source,slot,status}` | gauge | 1 for the server's own verdict: `reserved`, `extended`, `unreserved`, `lost` |
| `pg2osync_slot_lost{source,slot}` | gauge | 1 when `wal_status = 'lost'` or `invalidation_reason` is set (PostgreSQL 17+) |
| `pg2osync_slot_active{source,slot}` | gauge | 1 while something is streaming that slot |
| `pg2osync_verify_running{source}` | gauge | 1 while a [verify](#verifying-the-index) pass is under way. This and the other `verify` series are absent unless `[verify]` is enabled |
| `pg2osync_verify_paused{source}` | gauge | 1 while a pass waits for the pipeline to catch up |
| `pg2osync_verify_last_completed_timestamp_seconds{source}` | gauge | When the last complete pass ended; absent until one has |
| `pg2osync_verify_rows_total{source,table}` | counter | Rows compared with their documents. `table` is the `[sync.<key>]` name |
| `pg2osync_verify_documents_total{source,table}` | counter | Documents looked up for a row |
| `pg2osync_verify_differences_total{source,table,kind}` | counter | Documents that differ: `missing`, `different` or `orphan` |
| `pg2osync_verify_repairs_total{source,table}` | counter | Documents written or deleted to match the tables |
| `pg2osync_verify_awaiting_delete_marker_total{source,table}` | counter | Missing documents left to a later pass, because the target still keeps the marker of their delete |
| `pg2osync_verify_unsettled_total{source,table}` | counter | Documents that changed for as long as they were looked at |
| `pg2osync_verify_superseded_total{source,table}` | counter | Repairs that a newer write of the document overtook |
| `pg2osync_verify_expired_total{source,table}` | counter | Differences not repaired within the time a repair has |
| `pg2osync_verify_unjudged_total{source,table}` | counter | Documents of which it cannot be told whether their row is there: their `_id` or `_source` gives no key that would certainly find it. They are never deleted |
| `pg2osync_verify_never_equal_total{source,table}` | counter | Repairs after which the document still differed from what was written. After five in a table a pass writes no more of its differing documents |
| `pg2osync_verify_pass_rows{source,table}` | gauge | Rows the pass under way, or the last one, has compared |
| `pg2osync_verify_not_compared{source,table,reason}` | gauge | 1 for what a pass leaves out |

### The `source` label

Every series carries `source="<name>"`: the `[source] name` of the config it
came from, or the file's stem when the key is left out — `orders.toml` is
`orders`. A process started with `--config-dir` runs one pipeline per file and
serves them all from this one endpoint, so the label is what tells the
pipelines apart. The `pg2osync_slot_*` gauges carry it too, because the same
slot name on two hosts is two slots, and without the label it would be one
series overwriting itself.

A single-`--config` process gets the label as well. That changes nothing for a
query that does not mention it — a label is additive, and
`pg2osync_position_lag > 1e8` still matches — but it does change what an
aggregate means: `sum(rate(pg2osync_events_total[5m]))` over a multi-source
process is every pipeline in it added together, which is rarely the question.
Add `by (source)` to anything that sums, and `source=~"$source"` to a dashboard
variable, and a dashboard written for one source keeps working when a second
file is dropped into the directory. The [dashboard](#dashboard) below already
does both.

### Health

Two endpoints on the metrics listener, neither ever authenticated, because a
kubelet probe has nowhere to keep a token.

`/healthz` is liveness and nothing more: `200` while the process is up and its
port answers, whatever its sources are doing. It deliberately does **not**
aggregate the sources — a `503` because one source of thirty is halted would
have the kubelet restart the twenty-nine that are streaming, in a loop that
cannot fix the configuration the thirtieth keeps rejecting.

`/healthz/<name>` reports liveness for one source:

| Response | When |
|---|---|
| `200` | `starting`, `loading`, `streaming`, `reconnecting` — the source is still expected to produce data |
| `503` | `sink_auth_failed`, `lease_fenced`, `lease_lost`, `lease_waiting`, `halted`, or `stopped` |
| `404` | no source of that name; the body lists the names this process runs |

`/readyz` and `/readyz/<name>` report readiness: `200` only when `streaming`
with `slot_lost` false, sink auth healthy, and the lease not `fenced` or `lost`;
otherwise `503` with `slot_lost`, `sink_auth_failed`, `lease_fenced`,
`lease_lost`, or the source state (`starting`, `loading`, `reconnecting`,
`halted`, `stopped`). Self-completing recovery loads and sweeps keep the source
in `starting` or `loading` (`503`); operator-blocked `sweeps_due` entries allow
`streaming` (`200`) and remain visible in error logs and `pg2osync status`.
While the pipeline waits for a commit of the source to become visible the body
says `waiting_for_commit`; on its own that does not change the status.

A source whose target does not answer is not halted: it waits, takes its lease
again and continues, while the other sources run on
([what retries and what does not](#what-retries-and-what-does-not)).

A halted source is a state, not an exit. A permanent rejection, an exhausted
quarantine or a `reconnect_max` that ran out is logged as
`source <name> halted: …`, sets `pg2osync_source_state{state="halted"}` to 1
for that name, and leaves the other sources streaming; the process exits
non-zero only once **every** source has halted, which for a single config is
what it always did. Whether one halted source of several is worth a page is
therefore the alert's decision, not the probe's, and the alert for it is
below. `SIGTERM` drains every source and exits 0.

`/synced?source=<name>` is the same shape on the API listener — one process,
one endpoint, the source named per request — and is described with the rest
of [`[api]`](configuration.md#get-synced).

### Dashboard

[`deploy/grafana/pg2osync.json`](https://github.com/emresimseeek/pg2osync/blob/main/deploy/grafana/pg2osync.json)
is a Grafana dashboard built from the series above: Dashboards → New → Import,
paste the file, pick a Prometheus data source. It asks for nothing else — the
data source, the instance and the source are dashboard variables, the last
two defaulting to all of them.

Five rows, in the order an incident is read: overview (connected, lag, the
slot's `wal_status`, retained WAL against its safe size, reconnects), throughput,
latency quantiles, target rejections, and source health. The thresholds are the
alert values below, so a red tile and a firing alert mean the same thing.

The Helm chart can ship it as a ConfigMap for the Grafana sidecar to pick up:

```sh
helm upgrade pg2osync deploy/helm/pg2osync --set grafanaDashboard.enabled=true
```

### What to alert on

```promql
# nothing has been checkpointed for five minutes while events keep arriving,
# judged per source: a busy pipeline beside a stuck one must not mask it
sum without (type) (increase(pg2osync_events_total[5m])) > 0
  and increase(pg2osync_position_confirmed[5m]) == 0

# one source of several has halted: the process is still up and /healthz
# still answers 200, so neither `up` nor the liveness probe will say so
max by (source) (pg2osync_source_state{state="halted"}) == 1

# the pipeline is falling behind instead of catching up
deriv(pg2osync_position_lag[10m]) > 0

# a permanent rejection stops the pipeline
increase(pg2osync_sink_errors_total[5m]) > 0

# a table changed shape: nothing broke, but the index now holds documents in
# the old shape and only a rebuild closes that
increase(pg2osync_schema_drift_total[1h]) > 0

# a slot is pinning WAL and growing: this is what fills the source's disk
deriv(pg2osync_slot_retained_bytes[30m]) > 0 and pg2osync_slot_retained_bytes > 5e9

# the source has already given up on a slot, so resuming it means a full reload
pg2osync_slot_wal_status{status="lost"} == 1
pg2osync_slot_lost == 1

# nothing is reading a slot that exists
pg2osync_slot_active == 0

# the process is gone
up{job="pg2osync"} == 0

# the source has been disconnected rather than briefly interrupted
pg2osync_source_connected == 0

# it keeps losing the connection instead of settling
increase(pg2osync_reconnects_total[15m]) > 5
```

Alert on **source disk** too. An unconsumed PostgreSQL replication slot retains
WAL indefinitely; that fills the database's disk long before it inconveniences
pg2osync.

Set `max_slot_wal_keep_size` before you need it:

```sql
ALTER SYSTEM SET max_slot_wal_keep_size = '10GB';
SELECT pg_reload_conf();
```

It is the one setting that turns a full disk into a recoverable incident. Past
the limit PostgreSQL invalidates the slot instead of retaining more WAL, and
pg2osync then falls back to a full initial load — expensive, but the database
stays up. PostgreSQL 13+.

The initial load watches the same signal. While the slot is past its budget
(`wal_status` anything but `reserved`) the load pauses and lets the change stream
have the throughput, logging `pausing the load: slot … is at wal_status = …`.
A load that takes noticeably longer than expected with that line in the log is
telling you the target cannot absorb the copy and the stream at once: give the
target more capacity, or accept the slower load. If the slot is invalidated
anyway the load fails with `wal_status = lost` and says what to raise, rather
than continuing into a gap.

## Day-to-day commands

Every one takes `-c <file>` and defaults to `pg2osync.toml`, so the common case
needs no flag at all.

| Command | What it does |
|---|---|
| `init --table T` | Write a starter config, qualifying `T` and checking the source has it |
| `validate` | Config, connectivity and server prerequisites, one line each |
| `run` | Initial load plus continuous streaming (main mode); `--allow-recovery` overrides the 24-hour continuity-loss recovery cap |
| `bootstrap` | Create the slot, publication and target indices, then exit |
| `status` | Checkpoint position versus the source's, the running pipeline's lease, continuity state and what each slot retains |
| `setup-sql` | Print the SQL a DBA needs, derived from your config |
| `resnapshot --table T` | Read one table again into its index, without reloading the rest |
| `reconcile` | Name index documents whose row is gone; `--delete` removes them (PostgreSQL sources only) |
| `rejects` | What the target refused, and `--replay` to submit it again (`--table T --id ID` for legacy shared-index rejects) |
| `reindex --table T --alias A` | Rebuild the table's index under a fresh name and flip the alias onto it |
| `switch-alias --alias A` | Point an alias at this config's index, atomically; refused while this stream's pipeline runs |
| `drop-slot` | Drop the slot and publication when decommissioning |

```sh
pg2osync init --table users          # write a starter config, checked against the source
pg2osync setup-sql -c pg2osync.toml  # the SQL a DBA needs, from your config
pg2osync reconcile -c pg2osync.toml  # find index documents whose row is gone
pg2osync validate -c pg2osync.toml   # config, connectivity, server settings
pg2osync status   -c pg2osync.toml   # checkpoint vs the source's position
pg2osync status   -c pg2osync.toml --max-retained-mb 10240   # exit 1 over 10 GB
pg2osync bootstrap -c pg2osync.toml  # create slot/publication/indices, then exit
pg2osync switch-alias -c pg2osync.toml --alias users   # point an alias here, pipeline stopped
pg2osync drop-slot -c pg2osync.toml  # teardown; --publication drops that too

pg2osync validate -c pg2osync.toml && kill -HUP "$(pidof pg2osync)"   # reload
```

That last line is the whole reload workflow. SIGHUP makes the running process
read its file again; the file is validated whole before anything is applied, so
a mistake anywhere in it changes nothing, and `validate` checks exactly what the
reload checks. Batch sizes, the checkpoint interval, the load's rate ceiling,
the retry budget and `[log] filter` take effect on the next batch. A plain
`[sync.*]` section added to the file joins the running pipeline: on PostgreSQL
the table is put into the publication, the reload waits for the stream to pass
that point, and its rows are then read beside the stream — the same two lines
above are the whole workflow, and the log says when the table is synced.
Removing a section stops its rows being routed and leaves its index alone.
Everything
else is refused in place with one `ERROR` line naming the field, both values and
what it would take — a restart, a re-snapshot or a re-index. The full table is
in [Configuration](configuration.md#reloading); `pg2osync_config_reloads_total`
`{result}` counts the outcomes, so a config pushed by a deployment tool is
something an alert can watch rather than something to read logs for.

SIGHUP used to terminate the process, since that is the signal's default
disposition. If anything in your tooling sends it expecting a restart, it now
gets a reload.

`status` output:

```
checkpoint: source=postgres stream=pg2osync position=0/C174158
lease: held by pod-a pid 1, refresh 812 every 5000ms, last at epoch 1764000000 by its own clock (a pipeline that stopped without clearing it leaves it here unchanged)
slot pg2osync (configured): active=true retained_wal=4 kB
slot pg2osync_old: active=false retained_wal=3 GB

1 inactive slot(s) not named in this config: pg2osync_old
each holds WAL until it is dropped. If one is a former slot_name of this
pipeline: SELECT pg_drop_replication_slot('pg2osync_old');
```

`retained_wal` growing over hours means the target is not keeping up, or the
process is not running while the slot still exists. A slot the server has given
up on says so — `wal_status=lost` — and cannot be resumed from at all: a
pipeline using it starts with a full initial load.

The metrics above cover this while the pipeline runs. While it does *not* —
which is the dangerous case, since nobody is reading logs for a process that is
not there — `--max-retained-mb` makes the same check something a scheduler can
run:

```sh
pg2osync status -c pg2osync.toml --max-retained-mb 10240   # exits 1 over 10 GB
```

It looks at every slot on the server, not only the configured one, because an
orphan fills the same disk.

Every logical slot on the server is listed, not only the configured one.
Changing `slot_name` leaves the old slot behind, still pinning WAL with nothing
reading it, and that orphan is invisible to anyone who only asks about the name
in the config. `drop-slot` only ever touches the configured slot, so an orphan
is dropped with the SQL above — deliberately, since a slot may belong to
another consumer.

## Reconciling an index against its source

```sh
pg2osync reconcile -c pg2osync.toml            # report only
pg2osync reconcile -c pg2osync.toml --delete   # and remove them
```

Each index is paged in primary-key order and each page of keys is checked
against the table. A document whose row is gone is named; with `--delete` it is
removed. Only keys move between the two sides, which is what makes this far
cheaper than a reindex.

The key a row is looked up by is taken from the document's `_id`, or, under an
`id` template or a composite key, from a `_source` that renders that `_id`
again. It is never the value the index sorts by. Where neither gives a key for
certain, the document is counted as **left alone** and not removed: a document
written by hand under an `_id` its own content does not make, a key type
other than `int2`, `int4`, `int8`, `oid`, `numeric`, `float4`, `float8`,
`bool`, `text`, `varchar`, `char(n)`, `citext`, `uuid`, `bytea`, `date`,
`timestamp`, `timestamptz`, `inet`, an enum or a domain over one of these; an
`id` template without the key column; in poll mode, a `numeric` key. A key
field the target cannot sort stops the command before it removes anything.

> **Releases up to 2.1.0 could remove documents of rows that exist.** They
> looked rows up by the sort value. `reconcile --delete` was affected where the
> key is `bytea`, where the key field has a lowercasing normalizer,
> `ignore_above` or a `float` mapping, and where the key is `float4` or
> `float8`. `rejects --replay` removed a `bytea`-keyed (on MySQL a
> binary-keyed) document instead of writing it again. Run the report
> (`reconcile` without `--delete`) with this version and compare the index's
> count with the table's; `pg2osync resnapshot` brings removed documents back.

It reads PostgreSQL sources only; on a MySQL source the command refuses to run.
There, documents whose rows are gone are removed by rebuilding the index with
[`reindex`](configuration.md#rebuilding-an-index).

The key column need not be unique within an index — a composite real key with
one declared key column puts several documents under one key — and a key's
documents are always checked together, never split across two pages. More
than 1000 documents sharing one key in one index do not fit in a page, so
reconcile stops with `more than 1000 documents share key … in one index`
rather than check only some of them; `--delete` then removes nothing from
that table's indices.

A table whose index is a template (`index = "events-{tenant}"`) is checked over
every open index the pattern matches, one report line per index. A document
whose row is live but renders a different index is named as well, with the
index its row belongs in, and `--delete` removes it from the index it was found
in. Every matching index counts as the table's, a hand-made one included; an
empty one is listed and left alone. `--delete` waits until every matching index
has been walked, so a walk that fails partway removes nothing. The deletes then
go out as one bulk request, which the target can still apply only in part;
running it again finishes the job.

Reporting is the default because a wrong `primary_key` would otherwise empty an
index, and that is not a recoverable mistake.

Run it when the pipeline is caught up. A row changed seconds ago and not yet
indexed looks exactly like an orphan, so a reconcile mid-load will name rows
that are simply on their way. Before scanning each index (and again before
re-checking `--delete` candidates), `reconcile` refreshes it so writes already
acknowledged by the stream are visible and carry current `_seq_no` and
`_primary_term` values. A missing, closed, or failing index stops `reconcile`;
an authorization refusal (`401`/`403`) prints a warning and continues in report
mode, and refuses in `--delete` mode. With `--delete`, only documents actually
deleted by the target are counted as removed; any `409` conflict after the scan
is reported separately and exits non-zero so you know to run it again. In
report mode beside an active replication slot, `reconcile` warns if the
checkpoint is behind `pg_current_wal_lsn()` (or cannot be read).

It is the tool for three situations: poll mode, which cannot see a hard delete
at all; after an incident where the index and the database might have diverged;
and answering "are these two actually in step" at all, which nothing else here
does. PostgreSQL sources only for now.

## Verifying the index

`reconcile` finds documents whose row is gone, and only when it is run.
`[verify] enabled = true` has the running pipeline go over every configured
table again and again, and compare what the rows would be written as with what
the index holds: it finds missing documents, documents with other content or
routing, and documents without a row. It repairs them unless `repair = false`.

A pass reads a table a key range of `chunk_rows` at a time, through the same
code the initial load uses, so transforms, children, aggregates, ids, routing,
filters and soft deletes apply. It then pages each index to find what has no
row. A difference seen once may be a change on its way, so it is read again
around a wait for the pipeline, and counts only when neither the row nor the
document moved in between. A repair takes the version of the document it
replaces, so a newer change of the row always wins over it, and a repair not
sent within half of the index's `index.gc_deletes` is dropped. A document that
is written is looked for once more afterwards, and removed again if its row has
gone meanwhile. With `gc_deletes` below 2s nothing in that index is repaired.

**A document is deleted only after a lookup that would have found its row.**
The key is taken from the `_id`, or under an `id` template from the key column
in the `_source`, which has to render that `_id` again; never from how the
mapping sorts it. Where that gives no key, or the key finds a row under another
`_id`, the document is counted as `unjudged` and left alone.

**A target that changes what it is given**, by an index's `default_pipeline` for
instance, never holds what was written. After five such documents in a table a
pass writes no more differing ones there, so that `max_repairs_per_pass` is left
for repairs that help. The next pass starts writing them behind that point.

A pass pauses while the pipeline is more than `max_lag` behind. It reads from
the source of the pipeline, with its privileges. Its progress is stored in the
target after every chunk, so a restart repeats at most one.

**`max_repairs_per_pass`.** A changed transform, a rotated pseudonym key or a
wrong `primary_key` makes everything differ. The pass repairs at most this many
documents, says so, and goes on counting. Look at what differs before raising
it.

**An empty table.** Where a table holds no row the index should have, and its
index holds documents, nothing is deleted: a restore gone wrong or a filter
that matches nothing looks exactly like this. The documents are reported and
the log says so as an error. If they are to go, delete the index or run
`pg2osync reconcile --delete`.

**A document deleted by hand** keeps a delete marker for `index.gc_deletes`.
Until that is gone the target refuses to write it again, so it is counted as
waiting and written by the next pass.

**Not compared**, each logged and shown in `/status`:

- `append_only` tables, which have no key;
- documents without a row, for a composite key; for a key of any type other than
  `int2`, `int4`, `int8`, `oid`, `numeric`, `float4`, `float8`, `bool`, `text`,
  `varchar`, `char(n)`, `citext`, `uuid`, `bytea`, `date`, `timestamp`,
  `timestamptz`, `inet`, an enum, or a domain over one of these; for an `id` template without
  the key column; for `fan_out`; for an index fed by several tables without a
  `join`, or that another pipeline writes into; and where the target cannot sort
  the key field (a text field under a dynamic mapping; map it as `keyword`);
- the content of documents that go through an ingest `pipeline`: only that they
  are there;
- MySQL sources, `mode = "poll"`, and reading from a standby.

A table with a composite key is read again by its whole range to settle a
suspect, rather than by key.

**Watching it.** `GET /status` on the metrics port shows, per source, what the
last pass found per table. Two alerts worth having:

```yaml
- alert: Pg2osyncVerifyNoCompletedPass
  expr: |
    time() - pg2osync_verify_last_completed_timestamp_seconds > 7 * 86400
    or (pg2osync_verify_running unless pg2osync_verify_last_completed_timestamp_seconds)
  for: 2d
- alert: Pg2osyncVerifyRepaired
  expr: sum by (source, table) (increase(pg2osync_verify_repairs_total[1d])) > 0
```

A repair means a document was wrong. One after a restore, a manual change or a
failover is expected; repairs that keep coming are a fault to report.

## Logging

```sh
RUST_LOG=pg2osync=info    # default
RUST_LOG=pg2osync=debug   # per-event decisions
RUST_LOG=pg2osync::sink=debug,pg2osync=info   # narrow to one component
```

`RUST_LOG` is fixed when the process starts, so turning a level up on a running
pipeline means `[log] filter` in the config file plus a SIGHUP. `RUST_LOG` wins
wherever both are set; unset it if you want the file to decide.

```toml
[log]
filter = "pg2osync::sink=debug,pg2osync=info"
```

Targets: `pg2osync::source`, `::engine`, `::sink`, `::checkpoint`, `::backfill`,
`::catalog`, `::config`, `::metrics`, `::run`. Credentials are never logged.

`PG2OSYNC_LOG_FORMAT=json` writes one JSON object per line instead of the
default `text`, with the timestamp, level, target and the event's own fields as
top-level keys — what Loki, Datadog and CloudWatch parse without a regex. Any
other value is refused at startup.

```sh
PG2OSYNC_LOG_FORMAT=json pg2osync run -c pg2osync.toml
{"timestamp":"2026-08-30T09:12:44.318271Z","level":"INFO","message":"streaming from 0/1A2B3C8","target":"pg2osync::run"}
```

## Traces

Off unless `PG2OSYNC_OTLP_ENDPOINT` names a collector. With it set, pg2osync
exports OpenTelemetry spans over OTLP/gRPC; with it unset nothing is built — no
exporter, no batch thread, no connection attempt.

```sh
PG2OSYNC_OTLP_ENDPOINT=http://localhost:4317 pg2osync run -c pg2osync.toml
```

| Variable | Default | What it does |
|---|---|---|
| `PG2OSYNC_OTLP_ENDPOINT` | unset | OTLP/gRPC collector. Unset means no traces at all |
| `PG2OSYNC_OTLP_SAMPLE_RATIO` | `1.0` | Fraction of traces kept, `0.0` to `1.0`. Anything else is refused at startup |
| `PG2OSYNC_OTLP_SERVICE_NAME` | `pg2osync` | `service.name` on every span |

One trace per batch — the unit the pipeline actually writes, which is one
transaction unless several small ones coalesced or one large one was split:

```
pg2osync.batch   rows=120 bytes=48213 position=42
├─ transform     rows=120     projections, transforms, renames, ids, fan-out
└─ write         docs=120 status=ok   the bulk request against the target
```

`position` on a batch is the number the position gauges show for its last
commit. `checkpoint` is a trace of its own, with the position it persisted in
the source's own text: it runs on
its own interval and belongs to no single batch. `status` on a write is `ok`,
`rejected` when the target refused documents, or `error`.

Sampling is parent-based: a caller who sampled their own request has decided
for the write it waits on too, whatever the ratio says. So the ratio is what to
turn down on a busy pipeline — `0.01` on a stream of thousands of small
transactions is plenty to see shape and latency — and a request that arrives
through `/synced` with a sampled `traceparent` is kept regardless.

**Linking your application's trace.** `GET /synced` reads the W3C `traceparent`
header and continues that trace, so the wait appears inside the request that
performed the write rather than as an unrelated span:

```sh
curl -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
     "http://127.0.0.1:9131/synced?refresh=true"
```

**Somewhere to send it.** Jaeger accepts OTLP directly, which is one container
between you and a first trace:

```sh
docker run --rm -p 16686:16686 -p 4317:4317 jaegertracing/all-in-one:1.62
# then PG2OSYNC_OTLP_ENDPOINT=http://localhost:4317, and open http://localhost:16686
```

Grafana Tempo, an OpenTelemetry Collector and every hosted backend that speaks
OTLP take the same variable; point it at their gRPC endpoint.

A collector that is unreachable costs one warning under `pg2osync::traces` and
nothing else: the spans are dropped and replication carries on. Traces never
gate a write.

## Failure modes

| Symptom | Cause | What to do |
|---|---|---|
| `wal_level is 'replica' but must be 'logical'` | Server not configured | Set it in `postgresql.conf` and restart |
| `publication … covers X but config wants Y` | You changed the table list | Drop and recreate the publication, or align the config. Drift is never auto-applied |
| `… changed shape: added/removed/retyped …` | A column changed under the running pipeline | Nothing breaks, but documents written earlier keep the old shape. Re-index when you want them to agree. Also counted as `pg2osync_schema_drift_total{table}`, on both sources |
| `table … has REPLICA IDENTITY NOTHING` | Updates/deletes cannot be replicated | Run the `ALTER TABLE … REPLICA IDENTITY FULL` from the message |
| `… is not REPLICA IDENTITY FULL, but …` | A section needs more of the old row than the table sends: a derived id or index, routing, `fan_out`, a join child, or an embedded or counted table. Asked at a start, on a reload and of the stream | Run the `ALTER TABLE` from the message. If it was changed while the pipeline ran, see [below](#a-replica-identity-changed-under-a-running-pipeline) |
| `binlog_row_image is not FULL for the session that wrote it` | A session changed its own `binlog_row_image` | `SET GLOBAL binlog_row_image = FULL`, reconnect the writers, delete the checkpoint document and restart, which loads the tables again |
| `child row carries NULL <fk>` | Child table lacks `REPLICA IDENTITY FULL` | Set it; a delete without the key cannot find its parent |
| `row of … carries NULL <fk>; cannot locate the … row it is nested in` | A second-level table lacks `REPLICA IDENTITY FULL` | Set it on that table too; see [below](#nested-children-and-replica-identity) |
| `… and the levels below can embed … nested objects in one document` | A section with a second level allows more than 10,000 nested objects per document, counting every collection together, or a level is unbounded | Cap each level, or index the subtree on its own with a join field; every changed row below the root rewrites the whole document |
| `halting pipeline: permanent rejection …` | The target refuses the document (usually a mapping conflict) | The source halts immediately (no retry, no reload). Fix the mapping or exclude the column, then restart — or set `on_permanent_rejection = "quarantine"` |
| `halting pipeline: … reached the max_rejects limit` | Enough documents were refused that it is systematic | The source halts immediately. Fix the mapping, then `pg2osync rejects --replay` and restart |
| `… were refused and could not be quarantined` | The quarantine store is unwritable (non-transient failure) | The batch is unacknowledged and the source halts immediately. Fix target access and restart |
| `cannot read the quarantine store, so its limit cannot be honoured` | Reading `.pg2osync_rejects` failed permanently at startup | The source halts immediately. Fix target access and restart |
| `binlog_format is "STATEMENT"` | MySQL not row-based | `binlog_format = ROW` in `my.cnf`, restart |
| `server switched to 'caching_sha2_password'` | Full authentication failed (older server or missing RSA key exchange) | Check TLS or user credentials; both `caching_sha2_password` and `mysql_native_password` are supported |
| `bogus data in log event` | Resuming at an invalid binlog offset | Delete the checkpoint document to force a fresh initial load |
| Checkpoint ignored, full load runs | Checkpoint belongs to another slot/`server_id`/source | Expected. Restore the original identifier or accept the reload |
| `the configuration was not reloaded and nothing changed: …` | SIGHUP found a file that does not validate | The process keeps running on the previous configuration. Fix the file and HUP again; counted as `pg2osync_config_reloads_total{result="invalid"}` |
| `[…] … changed from … to …; … restart to change it` | SIGHUP found a change a running pipeline cannot take | The rest of the reload still applied. See [Reloading](configuration.md#reloading) for which class it is and whether the answer is a restart, a re-snapshot or a re-index |

A permanent rejection stops the pipeline on purpose: skipping the document would
be silent data loss, and every batch after it would widen the divergence. Under
`on_permanent_rejection = "halt"` (the default), the source halts immediately
without retrying or starting a new initial load; the final error names the
index, document id, target error and `on_permanent_rejection`. In a multi-source
process the other sources keep running and the halted source reports
`pg2osync_source_state{state="halted"} = 1` (`/readyz` and `/healthz/<name>`
return `503`); in a single-source process (or once every source halts) the
process exits `1`.

A restart keeps the current generation and resumes from the last completed
table/wave cursor (PostgreSQL) or chunk key cursor (MySQL), so only the
unfinished wave or chunk containing the refused document is read again. On
PostgreSQL, tables whose initial load has not finished yet (generation `0` with
no table marked loaded, or an active recovery generation) are not treated as
newly re-added if a concurrent WAL row or shared index already wrote to them.
Transient sink errors (`429`/`5xx`, connection resets), transient quarantine
store errors and `401`/`403` authentication errors remain retryable with backoff.

### Carrying on past one refused document

One malformed row otherwise stops replication for every table. With

```toml
[engine]
on_permanent_rejection = "quarantine"
max_rejects = 100
```

the refused document is recorded in a hidden `.pg2osync_rejects` index — with its
position and the write itself — and the pipeline continues. `pg2osync_rejected_total`
moving is the signal to alert on: it means data is in the quarantine store and not
in the index.

```sh
pg2osync rejects -c pg2osync.toml                         # what was refused, where, and why
pg2osync rejects -c pg2osync.toml --replay                # stop the pipeline first, then replay after fixing the mapping
pg2osync rejects -c pg2osync.toml --replay --table s.t --id ID  # pick table and id for legacy shared-index reject
```

`--replay` checks the stream's lease and refuses while the pipeline is still running; stop it first and start it again afterwards.

A replay reads each refused row's current state from the source through the same
key-scoped load path as `resnapshot` (mapping, projections, transforms,
children, aggregates, index template, and routing), instead of resubmitting the
old stored payload or version. If the row now maps to a different routing or
index than the reject recorded, or if it is gone from the source, the stale
location is deleted with version protection. A reject is cleared only once the
target confirms the write (and any old-location delete). New rejects store their
source table; if an older reject without one lives in an index fed by more than
one table, replay refuses until you pass `--table <schema.table>` together with
one or more `--id <reject_id>` flags. Anything still refused is reported and
left in place.

Two things this deliberately does not do. It does not acknowledge a position
before the document behind it is either written or recorded — if the quarantine
store cannot be written, the pipeline halts and the source replays the batch. And
it does not carry on for ever: past `max_rejects` it halts anyway, because that
many refusals is a mapping problem rather than a bad row. Nothing is lost when it
does — whatever is not recorded is also not acknowledged, so the source sends it
again once you have fixed the mapping.

### Nested children and replica identity

PostgreSQL sends the old values of an updated or deleted row only as far as the
table's replica identity goes, and the default identity is the primary key. A
child row's foreign key is what names its parent, so every table embedded under
`[[children]]` needs `REPLICA IDENTITY FULL`, **at each level**:

| Table | Without `FULL` |
|---|---|
| a first-level child | a DELETE cannot find its parent, and neither can an UPDATE that moves it to another one |
| a second-level child | the same, one level down |
| a junction | only needed when its key does not contain `foreign_key` |

```sql
ALTER TABLE public.order_lines  REPLICA IDENTITY FULL;
ALTER TABLE public.line_options REPLICA IDENTITY FULL;
```

`run` refuses to start while an embedded or counted table lacks it. MySQL and
MariaDB need nothing here: `binlog_row_image = FULL`, already required, puts
every column in both images.

### A replica identity changed under a running pipeline

The stream describes a table again before the first change made under another
identity, and the pipeline halts there if a section needs what no longer
comes. The change is in the replication slot as it was logged, without the old
row, so setting `FULL` again is not enough: the pipeline halts on it once more.

```sh
psql -c "ALTER TABLE public.users REPLICA IDENTITY FULL"
pg2osync drop-slot -c pg2osync.toml
pg2osync run -c pg2osync.toml
```

On a partitioned table, `ALTER TABLE ... REPLICA IDENTITY FULL` changes neither
existing partitions nor partitions created or attached later. Run the `ALTER
TABLE` lines printed by the refusal for every leaf partition, and keep new
partitions aligned either by running `ALTER TABLE <partition> REPLICA IDENTITY
FULL;` in the job that creates them or by installing the event trigger in
[PostgreSQL source: Partitioned tables](sources/postgresql.md#partitioned-tables).
When a partition with an insufficient identity appears while streaming, the
pipeline halts before applying its change rather than leaving stale documents in
the target.

The start finds the slot missing, reads the tables again into a new
generation and removes the documents no row owns.

## What retries and what does not

A broken stream — a dropped connection, a failover, a terminated backend — is
retried in process. The pipeline is rebuilt from the last checkpoint each time,
with exponential backoff capped at 30 seconds, and the attempt counter resets
once a connection has lasted longer than that cap. After
`[source] reconnect_max` consecutive failures (10 by default, roughly five
minutes) the source halts; once every source the process runs has halted, the
process exits and hands over.

A database that is not up when the process starts is the same outage and waits
the same way: the setup before streaming — connecting, reading the catalog,
creating the slot or reading the binlog position, ensuring the target indices
exist — retries under that same policy, and the source reports itself
`reconnecting` until it succeeds or the attempts run out. It comes up on its
own once the database answers; no restart is needed. What does not wait is a
refusal, because every attempt would get the same one: a missing table, a
`REPLICA IDENTITY` the table does not have, a publication that does not match,
an index the target will not create, or credentials the server rejects. Those
halt the source immediately with the message that says what to fix.
One thing a retry cannot put right. A transaction that writes the same document
more than once, in more than one request, writes it at one version each time. If
the target carries out a request that pg2osync had given up, after the later
ones, the document is left as the earlier write had it, or missing. Nothing
reports it. `[verify]` with `repair` finds and rewrites it on its next pass; see
[Verify](configuration.md#verify).

The same delay can undo a recovery. A request given up before a lost slot or a
failover, carried out by the target only after the sweep that followed, brings
back the document of a row that is deleted. How late a target may carry out a
request has no bound pg2osync can set. `[verify]` with `repair` removes such a
document, except where it leaves documents without a row alone: composite keys,
`fan_out`, shared indices, `append_only` tables.

A **target** that does not answer at startup, or answers `429`, `502`, `503` or
`504`, is waited for without limit: it does not count towards `reconnect_max`
(unless that is `0`), and one warning says so.
`pg2osync bootstrap` never waits at all — it is a command you are watching.

A target that is **down while streaming** does not end the process either. A
request is retried on `[engine] retry_max` attempts with `retry_backoff_ms`
doubling between them, and when the lease in the target has not been refreshed
for three intervals (15 s) the pipeline stops writing: it drops what it holds,
waits for as long as the target is away, takes the lease again and continues
from the checkpoint. Meanwhile `/healthz` stays `200`, `/readyz` returns `503`
with `lease_fenced`, `pg2osync_lease_state` is `2`, and the log has one warning
when it begins and one line with the duration when it is over. None of this
counts towards `reconnect_max` (unless that is `0`), and neither does a shorter
interruption in which the target gave no answer, or `429`, `502`, `503` or
`504`. The pipeline still stops for what waiting
cannot repair: another process took the lease, the credentials are refused, the
certificate does not verify, or the target answers with a permanent error.
Nothing is lost either way, because the position was never acknowledged.

A MySQL **failover** is the case where reconnecting is not enough by itself: the
address may now point at a server whose binlog file names and offsets mean
nothing here. With GTIDs on, the checkpoint carries a position that any member of
the topology can honour, and the pipeline resumes rather than reloading —
see [surviving a failover](sources/mysql.md#surviving-a-failover) for what the
server needs and what the log says when it happens.

Configuration and privilege problems are **not** retried: `wal_level`,
publication drift, a missing table, insufficient privileges and target setup all
fail at startup and stay fatal. Retrying those is a crash loop wearing a
costume.

| Exit code | Meaning |
|---|---|
| 0 | Clean shutdown — `SIGINT`/`SIGTERM`, or `bootstrap`/`validate` finishing |
| non-zero | Fatal: bad configuration, insufficient privileges, a permanent document rejection, or reconnection gave up — for every source the process runs. One halted source of several is a state (`/healthz/<name>`, `pg2osync_source_state`), not an exit |

A clean shutdown finishes the requests already sent to the target, writes a
final checkpoint at the last acknowledged position, and exits; the next start
resumes there rather than replaying an interval's worth of work.

A supervisor is still worth having — it just no longer has to catch every
network blip.

## Recovery

**Process crashed.** Start it again. It resumes from the last checkpoint and
replays at most `checkpoint_interval_ms` worth of work. Replays overwrite
documents by primary key, so they are invisible in the result.

**Target lost its data.** Delete the checkpoint and restart to re-index from
scratch:

```sh
# the document is named after the stream: <source>-<slot_name|server_id>
curl -XDELETE "$OS/.pg2osync_meta/_doc/postgres-pg2osync"
```

**Source history expired** (WAL recycled, binlog purged). The next start detects
the unusable position and runs a full initial load. Nothing to do, but expect
the load time.

**Suspected divergence.** Compare counts, then re-index if they disagree:

```sh
psql -c "SELECT count(*) FROM public.users"
curl -s "$OS/users/_count"
```

Counts can differ transiently while a batch is in flight; check twice before
concluding anything.

**One table is wrong.** Read it again, without reloading everything else:

```sh
pg2osync resnapshot -c pg2osync.toml --table public.users
pg2osync resnapshot -c pg2osync.toml --table public.users --where "tenant_id = 42"
```

`resnapshot` refuses to run while the source has no position the stream goes on
from: on PostgreSQL in WAL mode a replication slot that is missing, invalidated
or not this stream's, on MySQL no checkpoint. A row deleted while the table is
read would keep its document for good. Start `pg2osync run`, which loads the
tables. Poll mode is not affected by the refusal, since it does not see deletes.
`reindex` needs no such check: it holds the stream lease throughout, and a start
that finds the slot gone loads and sweeps.

On non-templated versioned targets that keep delete tombstones (OpenSearch,
Elasticsearch, Quorix), `resnapshot` can run while the pipeline is streaming,
and it never moves the checkpoint: its rows carry the version of the position
they were read at, so a change committed after that wins. It reads
`index.gc_deletes` from the index settings and enforces a per-page deadline of
half that window; if a page expires, `resnapshot` stops immediately with a
non-zero exit naming the table and key range, warning that a late write may
have brought back rows deleted meanwhile. Running `resnapshot` again does not
remove such a document. Stop the pipeline and rebuild the index with
`pg2osync reindex --table … --alias …`, which works for PostgreSQL and MySQL,
and use a smaller `load_chunk_rows` for the next `resnapshot`.

`resnapshot` holds the stream lease, so the pipeline has to be stopped, for
templated tables and when `index.gc_deletes` is unknown or shorter than two
seconds.

One limit is shared by every writer that uses external versions: a bulk request
that lost its connection, was repeated with success, and stayed queued inside the
target for longer than `index.gc_deletes` (60 seconds by default) can still bring
back a row that was deleted in between. On a target that stalls that long, raise
`index.gc_deletes` on the index.

`resnapshot` beside a running pipeline fails at its end if the table was
emptied while it was read, because rows read before could have been written
back after the pipeline removed them. MySQL sources look for a `TRUNCATE` in the
binlog. PostgreSQL sources see that the files behind the table changed, which
also happens with `VACUUM FULL`, `CLUSTER`, a rewriting `ALTER TABLE` or a
change of partitions; the message says what to do in each case. After a
`TRUNCATE`, rebuild the index with `pg2osync reindex --table … --alias …`.

Use `resnapshot` after a mapping change, or after fixing something that wrote a
wrong value.

Three things it does not do:

- **It does not delete.** A row gone from the source keeps its document; deciding
  that is `reconcile`'s job on PostgreSQL and `reindex`'s on MySQL, and keeping
  them apart keeps each explainable.
- **It does not resume.** An interruption means running it again, which costs the
  read and nothing else. Recording progress would leave bookkeeping the next
  pipeline start would read as an unfinished initial load.
- **It does not overwrite a document whose version is above the one it read
  at.** That is the same rule that lets it run beside the stream. Documents the
  pipeline wrote are always at or below the current position's version, so this
  only bites if you have edited the index by hand: a plain `PUT` or `DELETE`
  through the target's own API uses internal versioning, which leaves a version
  one past the source's current one, and the re-snapshot declines it until the
  source moves on. One write to the table is enough — or reach for the zero-downtime
  re-index below, which builds a fresh index and has nothing to argue with.

## Zero-downtime re-index

The index name is configuration, so a re-index is a second instance. This
sequence has been rehearsed end to end against the dev stack with a reader
polling the alias throughout:

There are two ways in. A second instance, which is what the rehearsal below
covers, or — when the mapping is the only thing changing and a gap in freshness is
acceptable — a re-snapshot into the new index name, which needs no second slot:

```sh
# point a copy of the config at users_v2, then fill it from the source
pg2osync resnapshot -c users-v2.toml --table public.users
# stop the pipeline, move the alias, start it again on users-v2.toml
pg2osync switch-alias -c users-v2.toml --alias users
pg2osync run -c users-v2.toml
```

That leaves the new index without the changes the pipeline wrote to `users`
between the re-snapshot and the stop, so it suits a one-off rebuild rather than
a live cutover. `switch-alias` refuses while the pipeline still runs: its
checkpoint would move past what it keeps writing to `users`, and the restart on
`users_v2` would never replay it.

Or, when the pipeline can be stopped for the length of a load, the same rebuild
as one command:

```sh
pg2osync reindex -c pg2osync.toml --table public.users --alias users
```

It builds `users-<unix seconds>` from the section's `mapping_file`, checks what
it wrote against the source's row count, and moves the alias in one atomic
request. It refuses to run while the stream is live — an idle pipeline too,
which it sees by the lease `run` refreshes beside the checkpoint, watched for
eighteen seconds before the load and again before the switch — and that refusal
is the point: the fresh index is one the stream is not writing to, so a row that
changed during the load would have nothing there to lose to. The checkpoint
never moves, so setting `index` to the new name and starting the pipeline again
replays everything committed since. The old index is kept unless `--drop-old`
says otherwise — it is the rollback, one alias flip away.

For a live cutover with a freshness gap of only seconds:

```sh
# 1. Copy the config. Change `index` to users_v2 and `slot_name` to a new
#    value. Keep the same publication: both instances read it.
# 2. Start it. It runs its own initial load, then streams.
pg2osync run -c users-v2.toml

# 3. Wait for it to catch up — an exit code rather than a metric to watch.
pg2osync status -c users-v2.toml --caught-up --timeout 300

# 4. Stop it, move the alias and start it again. The switch is one atomic
#    request: a reader resolving it never sees a moment where it points
#    nowhere. switch-alias refuses while users-v2's own pipeline runs, so it is
#    stopped for those seconds and resumes from its checkpoint.
pg2osync switch-alias -c users-v2.toml --alias users
pg2osync run -c users-v2.toml

# 5. Stop the old instance, then drop its slot.
pg2osync drop-slot -c users-v1.toml
```

Four things the rehearsal turned up, all of which are now handled:

- **The two instances must not share a checkpoint.** They no longer do —
  each stream keeps its own document in the target. Before that they overwrote
  each other, and whichever restarted first found a checkpoint belonging to the
  other, rejected it, and re-ran a full initial load.
- **`drop-slot` no longer drops the publication.** Both instances read the same
  one, so dropping it with the old slot took it out from under the *new*
  pipeline. Pass `--publication` when you really are decommissioning.
- **A publication dropped under a running slot is not repaired by recreating
  it.** Logical decoding reads the catalog as it was at the position being
  replayed, and at that position the new publication does not exist. The
  recovery is to drop the slot and let the pipeline run a fresh initial load.
- **Two slots mean two lots of retained WAL** until the old one is dropped, so
  do step 5 promptly. `pg2osync status` lists every slot and what each retains.

Two instances must never share a slot — each needs its own `slot_name` (or
`server_id` for MySQL).

## Upgrades

For upgrading an existing `2.0.1` deployment to `2.1.0` — removed targets,
Kubernetes upgrade order, the one-time table reload, repairing documents left
wrong by earlier versions, RLS and MySQL privilege changes, index settings,
PostgreSQL 17+ failover slots and rolling back — see
[Updating to 2.1](guides/updating-to-2.1.md).

A newer binary resumes from checkpoints in the current layout (schema v3). One
1.x wrote is in an earlier layout and is not resumed from, so the first start
after an upgrade from 1.x re-runs the initial load. On MySQL the 1.x checkpoint
is still read for its version generation, so no document is written with a
version below what 1.x indexed; the log says which generation it carried over.
Until that first start has written its checkpoint, `resnapshot` and `reindex`
refuse to run on a MySQL stream, because the generation is not settled yet.
On PostgreSQL an unfinished 1.x load carries on from its progress and the
stream resumes from the slot.

On MySQL the upgrade has one more step, taken **before the first 2.0 start**.
The load only upserts and the stream starts at the server's position now, so a
row deleted, truncated or moved to another index while 1.x was stopped stays in
an index 1.x wrote, and `reconcile` does not read MySQL. Point every `[sync]`
section at an index name 1.x never wrote to, start 2.0, and move readers onto
the new names once the load is done. Renaming after that first start is too
late: its checkpoint names the stream, not the indices, so a restart onto new
names resumes from it. A start on the 1.x names logs a `WARN` with the repairs
that still work — `reindex` per table it accepts, otherwise a new `server_id`
plus fresh names; see
[Upgrades and rollbacks](deployment.md#upgrades-and-rollbacks). PostgreSQL needs
nothing: the slot replays the gap, deletes included.

Rolling back to 1.x is not supported. On PostgreSQL 1.x resumes from the
current checkpoint's LSN. On MySQL it re-runs the initial load in version
generation 0, which only costs time while the checkpoint's `position` has no
`;base=` part. With one, every write 1.x makes is versioned below what the
target holds and refused without an error, so the index goes stale; going back
then needs fresh index names under `[sync]`. See
[Upgrades and rollbacks](deployment.md#upgrades-and-rollbacks).

Upgrading from or rolling back to `2.0.1` must stop the old version first
(scale to `0` replicas before starting the new version): no `2.0.1` instance
may run alongside a newer instance, because `2.0.1` writes its lease
unconditionally without compare-and-swap. Both PostgreSQL and MySQL `2.0.1`
pipelines reload every configured table once on the first `2.1.0` start
(versioned writes only, nothing deleted). See
[Updating to 2.1](guides/updating-to-2.1.md) and
[Upgrades and rollbacks](deployment.md#upgrades-and-rollbacks).

## Performance

First load, latency and one large transaction of pg2osync 2.1.0, measured with
the schema and the workload of `dev/benchmark.sh` and 1,000,000 rows on an
Apple M4 (10 cores, 32 GB) with macOS 27.3. pg2osync was a release build of
commit `9222ac4` and ran natively; PostgreSQL 17 and the target ran in Docker
29.10 with 2 CPUs and 2 GB each, OpenSearch with a heap of 512 MB. Nothing else
ran on the machine. Each figure is the median of three runs, the two targets in
turn, and in every run the number of documents equalled the number of rows
before a time was taken:

| Metric | Quorix 1.2.1 | OpenSearch 3.10.1 |
|---|---|---|
| Initial load | **8.8 s** (~113,000 docs/s) | **21.7 s** (~46,000 docs/s) |
| One 50K-row transaction | 0.71 s | 1.24 s |
| Pipeline latency, commit to indexed | p50 1 ms, p99 2 ms | p50 1 ms, p99 2 ms |
| Commit to searchable, single row, with a forced refresh | p50 47 ms, p99 74 ms | p50 55 ms, p99 73 ms |
| Peak memory of pg2osync during the load | 94 MB | 108 MB |
| Peak memory of the target during the load | 308 MB | 910 MB |

In 30 minutes of `dev/soak.sh` against Quorix 1.2.1 with faults in between,
3,949,151 rows arrived as 3,949,151 documents, and the memory of pg2osync stayed
at about 84 MB over the last quarter of an hour.

The initial load leaves `number_of_replicas` and `refresh_interval` as they are.
On two OpenSearch 3.10.1 nodes (2 CPUs and 2 GB each) with one replica, loading
1,000,000 rows of about 1 KB took 33 s that way and 26 s with both switched off
for the load, as 2.0.1 did, but the index was green with its replica after 33 s
against 35 s, at about the same CPU time of the cluster (two runs of each,
`dev/measure-bulk-settings.sh`).

The figures below are older. They were measured with `dev/benchmark.sh` on an
Apple M2 laptop (8 cores, 16 GB) against dockerized PostgreSQL 17.11 and
OpenSearch 2.19. Both tables come from a single-node dev stack, so read them as
an order of magnitude, not a capacity plan:

| Metric | Value |
|---|---|
| Initial load, 2M rows | ~43,000 rows/s with one write request open, **~87,000 with four** (`[engine] write_concurrency`) |
| Initial load, 10M rows | ~43,000 rows/s at one, **~90,000 at four** — the ratio holds at scale |
| Initial load with nested children | 27,400 parents/s with one reader, **42,100 with four** (`[source] load_workers`) |
| Cores the pipeline needs | **1** — 51,900 rows/s capped at one core, 54,500 at two, and 9 MB of memory when starved to a quarter |
| What the **source database** pays while replicated | **−0.4% throughput, 0.19 of a core** at ~14,000 tps ([how that was separated from co-location](database-impact.md#load-while-streaming)) |

Under sustained concurrent writers (`dev/load-test.sh`, 8 clients on the same
machine), where the limits actually sit:

| Metric | Value |
|---|---|
| Single-row transactions | **~11,800 rows/s** with WAL lag at zero — the writers ran out of speed first |
| 100-row transactions | **~57,700 rows/s** |
| Target paused for 15 s at 2,000 rows/s | memory stayed at 38 MB, the slot retained ~510 MB of WAL |
| Recovery after `kill -9` at load | caught up in ~2 s, source and index counts equal |

A commit is what forces a batch, so a stream of single-row transactions used to
cost one request each and topped out near 1,100 rows/s. Whole transactions now
accumulate for up to 10 ms before the batch is written, which is where the rest
of that number comes from; end-to-end latency moved from p50 1 ms to 2 ms.

The initial load is bounded by the target, not by the source: one `COPY` produces
rows more than twenty times faster than the pipeline can index them, and the
figure above is what a single open write request buys. `write_concurrency` opens
more of them, which is why it roughly doubles the load and does almost nothing
past four.

Every figure here is what the load does when nothing holds it back.
`[engine] load_max_rows_per_sec` is the ceiling for when that is not what you
want on a production primary — load rows only, never the stream.

The two latency rows measure different things on purpose. "Commit to indexed" is
what pg2osync controls, taken from its own `pg2osync_latency_ms`. "Commit to
searchable" adds your client's round-trip and the target's refresh interval,
which is what a reader actually waits for — and is dominated by the search
engine, not by this tool.

Reproduce it yourself:

```sh
docker compose -f dev/docker-compose.yml up -d
cargo build --release
ROWS=200000 ./dev/benchmark.sh
./dev/load-test.sh          # sustained writers, backpressure, recovery
```

Tuning knobs live under `[engine]`: batch size, byte ceiling, transaction
buffer cap, retry policy, checkpoint interval.

Measured on a laptop, from starting `pg2osync run` to the first document being
searchable: 1.1 seconds.

## Capacity notes

- Memory is bounded by the channel depths and `batch_max_bytes`; measured at
  94 to 120 MB resident while loading 1M rows, and lower at steady state.
- One instance is single-threaded in effect — the source, engine and sink tasks
  pipeline but do not shard. Scale by splitting tables across instances.
- **Table count is not what makes you split.** Measured, a table costs about
  46 ms of fixed setup in the initial load and nothing per table afterwards:
  memory does not grow with the count, and a commit touching fifty tables
  propagates in 0.19 s. What makes you split is aggregate write *volume* — one
  instance is one stream and one write path, so the number to compare against is
  the sustained rate in the section above, not how many tables you have.
- The initial load's cost is dominated by the target's indexing throughput, not
  by pg2osync. `dev/benchmark.sh` reproduces the numbers in
  [Performance](#performance) against a local stack.
- **Give the pipeline one core.** Measured with `dev/resource-limits.sh`, which
  runs it in its own container under a `--cpus` cap against a 500,000-row load:

  | cap | throughput | peak memory |
  |---|---|---|
  | 0.25 cores | 10,500 rows/s | 9 MB |
  | 0.5 cores | 30,900 rows/s | 8 MB |
  | **1 core** | **51,900 rows/s** | 12 MB |
  | 2 cores | 54,500 rows/s | 25 MB |

  One core reaches the target's own ceiling; past that the extra cores wait
  alongside it. Below it the pipeline slows down and *nothing else happens* —
  at a quarter of a core it is five times slower on 9 MB of memory, because the
  bounded channels mean falling behind costs latency and retained WAL rather
  than growing memory. That is the number to put in a deployment: one core, two
  if it also serves `/synced`, and not on the database's cores — the 40% figure
  in [database-impact](database-impact.md#load-while-streaming) is what
  co-location costs the *database*.

- **That ceiling is what `[engine] write_concurrency` moves.** One request open
  at a time is the default and is what the figures above are measured at; the
  source is not the constraint, since a single `COPY` hands over rows more than
  twenty times faster than the pipeline consumes them. On the dev stack a 2M-row
  load went 43,000 → 87,000 rows/s from one open request to four, with little
  left past that. Raise it against your own target and watch its indexing load,
  not ours: the setting multiplies concurrent requests to a cluster that may be
  serving queries at the same time.
- **Sustained writes**: `dev/load-test.sh` drives concurrent writers and reports
  where the pipeline stops keeping up, what happens while the target is
  unavailable, and whether a `kill -9` at load loses anything. On an 8-core
  laptop against a single-node stack it keeps up with ~11,800 rows/s of
  single-row transactions and ~57,700 rows/s at a hundred rows per transaction.
  At the first figure the writers ran out of speed before the pipeline did, so
  it is a floor rather than a ceiling.
- Past that limit nothing grows without bound. The bounded channels held memory
  at 38 MB through a paused target, and the backlog accumulated as retained WAL
  on the source instead — which is the pressure `max_slot_wal_keep_size` caps.

## A source that goes silent

A machine that loses power, or a network that starts dropping packets, closes
no connection. The pipeline gives up on each on its own:

- **PostgreSQL replication:** after one and a half times `wal_sender_timeout`
  without a byte (90 s with the default, at least 15 s) the connection is closed
  and opened again, with a warning in the log. An idle server asks for a reply
  after half of the timeout, so a healthy connection is never that quiet. With
  `wal_sender_timeout = 0` the server never asks; after 60 s of silence the
  pipeline asks over SQL whether its slot still has a walsender.
- **MySQL binlog:** the server sends a heartbeat while the binlog is quiet;
  60 s without one ends the connection.
- **SQL connections:** TCP keepalive (30 s idle, 3 probes 10 s apart) and, on
  Linux, `TCP_USER_TIMEOUT` of 60 s, also in the middle of a `COPY`, which may
  still run as long as it needs. `keepalives*` and `tcp_user_timeout` in the
  connection URL take precedence.

macOS has no `TCP_USER_TIMEOUT`: a connection with unacknowledged data is given
up on when the system stops retransmitting, which takes minutes. Linux builds,
and so the container image, are not affected.

While it reconnects, `/readyz` answers `503 reconnecting` and
`pg2osync_source_connected` is 0.

## Commits that are not visible yet

MySQL and MariaDB are described under
[Commit visibility](sources/mysql.md#commit-visibility). PostgreSQL writes a commit to the WAL
before other sessions see it, and with
synchronous replication it stays unseen until the standby has answered.

A change therefore reaches the target only once it is visible on the source.
With synchronous replication that is after the standby has answered. While a
standby does not answer, the pipeline waits at that transaction and applies
nothing after it, the replication slot holds its WAL, and
`pg2osync_waiting_for_commit` is 1. The replication connection goes on reporting
to the server every 10 s meanwhile, so a wait longer than `wal_sender_timeout`
does not get it closed, as long as that setting is not below 10 s.

A copy of a table (the first load, `resnapshot`, `reindex`, a table added by
reload) is versioned with the end of the WAL at the moment it begins. Before it
reads a row it waits for every transaction that is open at that moment and has
written something, in any database of the server, so that every commit below
that position is visible. The stream goes on meanwhile. A long write, a session
left `idle in transaction` or a forgotten prepared transaction holds the copy:
after 10 s, and then every minute, the log names each by pid or prepared
identifier, user and database, with state and age where the role may see them
(`pg_read_all_stats`), and `/readyz` says `waiting_for_commit`. A copy that is
resumed waits again.

### An index loaded by version 2.1.0 or earlier

Those versions could copy the old state of a row, or a deleted row, when a
commit was not visible yet, and keep it for good. It happens only to rows that
changed while their range was being loaded, most likely with synchronous
replication. To repair, upgrade first, then read the affected tables again:

```bash
pg2osync resnapshot -c pg2osync.toml --table public.users
```

That rewrites every row that exists. A document whose row was deleted stays;
`pg2osync reconcile` finds it, and removes it with `--delete`.

## How a value reads

A column is read as its type's output function writes it, which is what the
replication stream carries, by every path: the first load, the stream, the
re-read after a change to a child row, `resnapshot` and `reindex`. Every session
pg2osync opens sets `DateStyle` to `ISO`, `IntervalStyle` to `postgres`,
`extra_float_digits` to `1`, `bytea_output` to `hex` and
`standard_conforming_strings` to `on`, so a role or a database cannot set them
for one session and not another. (`client_encoding` is fixed to `UTF8` by the
drivers; `lc_monetary` and `search_path` are not overridden, so keep them
consistent across roles if you index `money` or `regclass` columns.) The time
zone is the one the role of
`source.url` is given when the process starts, and every session then uses it.
Change a role's `timezone` only with a restart, and read the tables that hold
`timestamptz` values again afterwards.

### An index written by version 2.1.0 or earlier

Some paths wrote values another way. **Load these again** with `resnapshot`,
then remove the documents under the old ids with `reconcile --delete`:

- a table whose primary key is `inet`, `char(n)` or a domain over `boolean`:
  one row has two documents, and the older one is never updated or deleted.

`resnapshot` alone rewrites these, which are otherwise corrected only as each
row changes:

- `inet`, `char(n)` and domain-over-`boolean` columns;
- tables with `children` or `aggregates`: after a child change their own
  `numeric`, timestamp and `bytea` columns were written as `to_jsonb` writes
  them, and a parent keyed by `bytea`, a timestamp, a `numeric` or a domain over
  `boolean` did not get its children at all;
- everything, if the role or database sets `DateStyle`, `IntervalStyle` or
  `extra_float_digits` to something other than the values above.

### A MySQL index written by version 2.1.0 or earlier

The stream of those versions read some values wrongly. Read these tables again
with `resnapshot`:

- a `timestamp` or `datetime` with a fraction of a second, and any `time`
  column, on a row a change event wrote;
- `binary(n)` columns ending in zero bytes. Where one is the primary key, a row
  has two documents: also run `reindex`, since `reconcile` does not read MySQL;
- `timestamp` columns if the server's time zone is not UTC: every session now
  reads them in UTC, which is how the binlog holds them, so the first load's
  values move.

A table with a `float` or `double` column could not be streamed at all.

## Large first load

pg2osync never modifies `number_of_replicas` or `refresh_interval`, so a crash
during a load or rebuild can never leave an index degraded. On a multi-node
cluster with a very large initial load, writing replicas and refreshing every
second adds indexing work that you may choose to pause by hand before starting:

```sh
curl -X PUT "$OS_URL/my_index/_settings" \
  -H 'Content-Type: application/json' \
  -d '{"index":{"number_of_replicas":0,"refresh_interval":"-1"}}'
```

After the load finishes (`streaming`), restore the index settings:

```sh
curl -X PUT "$OS_URL/my_index/_settings" \
  -H 'Content-Type: application/json' \
  -d '{"index":{"number_of_replicas":1,"refresh_interval":null}}'
```

Risk: while `number_of_replicas` is `0` a single node loss loses that index's
data, and while `refresh_interval` is `"-1"` ordinary searches do not see new
writes. If you forget to restore them, startup logs and `pg2osync validate`
report the index with the exact `PUT` above.
