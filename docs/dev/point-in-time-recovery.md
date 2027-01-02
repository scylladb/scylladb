<!--
Copyright (C) 2026-present ScyllaDB
SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
-->

# Point-in-time recovery

Point-in-time recovery (PITR), also called continuous backup, lets a table be
restored to its state at any moment within a retention period. It is
available through CQL, and through Alternator, which implements the DynamoDB
operations `UpdateContinuousBackups`, `DescribeContinuousBackups` and
`RestoreTableToPointInTime`, and for deleted tables also `ListBackups`,
`DescribeBackup` and `RestoreTableFromBackup`.

## Settings

A table's PITR settings are [cluster config](cluster_config.md) options, so
they can be set for a table, for a keyspace or for the whole cluster, and the
narrowest scope that sets an option wins:

| Option | Type | Scopes | Default |
|---|---|---|---|
| `continuous_backup_enabled` | boolean | CLUSTER, KEYSPACE, TABLE | `false` |
| `continuous_backup_retention_seconds` | integer, 1 to ten years | CLUSTER, KEYSPACE, TABLE | 35 days |
| `continuous_backup_location` | text (JSON) | CLUSTER | unset |
| `continuous_backup_sealing_seconds` | integer, 5 to 3600 | CLUSTER | 120 |
| `continuous_backup_snapshot_interval_seconds` | integer, a minute to a week | CLUSTER | 1800 (30 minutes) |
| `continuous_backup_max_pending_mb` | integer | CLUSTER | 0: a tenth of each node's disk |

The retention of a keyspace or a table can only be shorter than the cluster's.
All the tables share the archived commitlog, which is kept for the cluster's
retention, so a shorter one saves only the older snapshots of that table. A
longer one is stored, with a warning, but the cluster's is used. It isn't
refused, so that the output of `DESCRIBE` can always be replayed.

For example:

```cql
ALTER CLUSTER WITH object_storage_endpoints = '[{"name": "s3_main", "type": "s3", ...}]';
ALTER CLUSTER WITH continuous_backup_location = '{"endpoint": "s3_main", "bucket": "backups", "prefix": "cluster1"}';
ALTER TABLE ks.t WITH continuous_backup_enabled = true AND continuous_backup_retention_seconds = 604800;
```

`continuous_backup_location` names an entry of `object_storage_endpoints`, a
bucket and an optional key prefix. It is parsed by `db::pitr::parse_location()`
and stored in a canonical form, with the members in a fixed order and without
an empty prefix.

Several clusters may have the same location. Each writes only to its own
directory there, `{prefix}/{cluster name}-{creation time}-{random}/`, for
example `cluster1/mycluster-2027-01-02T0412Z-7f3a9c12/`, so they can't mix their
backups or overwrite them. The time, in UTC, is when the cluster first set a
location. The first statement that sets a location chooses the directory, and it
never changes, so a cluster that removes its location and sets it again
continues in the same directory. It is stored in the cluster config as
`continuous_backup_directory`. This option is internal: users can't set it, and
`DESCRIBE` doesn't show it, because if its output is replayed in another
cluster, that cluster needs a directory of its own. The [status
call](#the-status-call) shows it.

Why not refuse a location that another cluster uses, and let the administrator
choose another prefix? Because a cluster that replaces a lost one is usually
created by the same scripts, with the same location. It would have no backup
until somebody notices the error and changes the scripts, in the middle of a
disaster. Two clusters that set the same location at the same time would also
not be noticed reliably. The downside of a directory that is chosen
automatically is that nobody is told about a location that is shared by
mistake, and that whoever looks for the backup of a lost cluster needs to
recognize its directory. This is why the name has the cluster's name and the
time, and not only a random ID. It is still recommended to give each cluster a
prefix of its own where possible: the directory is then easy to find, and the
object storage's access policies can separate the clusters.

A cluster that was cloned together with its disks has the same directory as the
original, so the clone must not have continuous backup enabled: both would write
to the same place.

In this version the location can be set only for the whole cluster, not for a
table or a keyspace. The reason is that the commitlogs of all tables are stored
together: a shard writes the data of all its tables to the same commitlog
segments, so their backup is also stored together, in one place. With a
location per table, each piece of the commitlog would have to be split between
the different locations, and a segment could be deleted from the node only
after all of them have received their part. One table's unreachable bucket
would then hold back the commitlog of all the tables.

All of them are gated by one cluster feature, `POINT_IN_TIME_RECOVERY`, named
in their registry entries (`option::feature`) instead of a `CLUSTER_CONFIG_<NAME>`
feature for each: they are useful only together, and the rest of the PITR code
uses the same feature. A statement that sets one of them, and Alternator's
UpdateContinuousBackups, are rejected until every node supports it.

### Which tables can have PITR

PITR restores a table by replaying the writes recorded in the commitlog, so only
a table whose writes are all in the commitlog, and that a restore can recreate
on its own, can have it.
`db::pitr::unsupported_reason()` says why a table can't:

* A table of an internal keyspace.
* A table of a keyspace that doesn't use tablets.
* A table of a keyspace with `durable_writes = false`: its writes are not in
  the commitlog.
* A table of a strongly consistent keyspace.
* A table of a keyspace whose sstables are in object storage. A cluster backup
  of such a table leaves its sstables where they are, so they can't be in
  `continuous_backup_location` with the rest of the backup.
* A counter table.
* A table with the `logstor` storage engine.
* A materialized view or a secondary index. A restore [builds them again from
  the restored base table](#secondary-indexes-and-materialized-views). Views and
  indexes accept no cluster config option.
* A CDC log table, or a `$paxos` table, which holds the state of another
  table's lightweight transactions. See below.

What the settings mean for a table is `db::pitr::read_table_settings()`:
PITR is on for a table if `continuous_backup_enabled` resolves to true and the
table can have PITR.

### Tables with CDC or lightweight transactions

A table that uses CDC (including Alternator Streams) or lightweight
transactions (LWT) can have PITR. Only the auxiliary table that Scylla keeps
next to it can't:

* **CDC:** the writes to the table are backed up as usual, but its CDC log is
  not, so a restored table doesn't have the change history of the original.
  The history would be of little use there: its stream IDs belong to the
  tablets of the original table. Backing it up would also archive most writes
  a second time, as log entries. CDC is not enabled for the restored table.
* **LWT:** a committed transaction is backed up like any other write.
  `paxos_state::learn()` applies it to the table through the commitlog, with
  the timestamp of the transaction's ballot. This matters especially for
  Alternator, which uses LWT for many of its writes. The `$paxos` table is only
  needed to finish transactions that are in progress. A restored table starts
  without that state, so a transaction that was accepted by replicas but never
  committed is not restored. LWT works on the restored table as on any other.

  The ballot is chosen when the transaction starts, so its timestamp can be
  somewhat earlier than the time it was committed. The timestamp is what
  counts when choosing the writes to restore.

### Checks when enabling

Setting `continuous_backup_enabled` to `true` is checked when the statement
executes, against the schema tables (not the cluster config cache, which is
refreshed later):

* At any scope (`CREATE TABLE`, `ALTER TABLE`, `CREATE KEYSPACE`,
  `ALTER KEYSPACE`, `ALTER CLUSTER`), it is rejected while
  `continuous_backup_location` is unset or names an endpoint that is not in
  `object_storage_endpoints` (the stored cluster value, or else the node's
  `scylla.yaml` list): `db::pitr::check_location_for_enabling()`.
* At TABLE scope, it is rejected for a table that can't have PITR:
  `db::pitr::check_allowed_on()`.
* At KEYSPACE or CLUSTER scope, it applies only to the tables that can have
  PITR. The statement returns a CQL warning that lists the tables it skips
  (`db::pitr::skipped_tables_warning()`). Internal keyspaces, and tables that
  Scylla created to serve another table (views, indexes, CDC logs and `$paxos`
  tables), are not listed.
* At any scope, the statement returns a CQL warning if the encryption key of a
  table is in a local file of each node, or if the nodes [don't encrypt the
  table in the same way](#comparing-the-encryption-of-the-nodes)
  (`db::pitr::local_keys_warning()`).

Setting `continuous_backup_enabled` to `false`, or removing it with `= null`, is
never refused.

### Checks while enabled

A table must not lose what PITR needs without anyone noticing, so these are
rejected, with an error that says to disable PITR first:

* Changing or removing `continuous_backup_location` while
  `continuous_backup_enabled = true` is stored at any scope:
  `db::pitr::check_new_location()`. Otherwise the backup of a table would be
  split between two places. Setting the same location again is allowed. A
  change of what `object_storage_endpoints` says about the endpoint isn't
  refused, because its credentials or address may have to be replaced.
  When the change is allowed, tables whose PITR just ended may still have writes
  that weren't uploaded. So the statement first asks all the nodes to [upload
  them](#uploading-now) to the old location, for up to 8 seconds. If a node is
  down or fails, the location changes anyway, with a warning.
* `ALTER KEYSPACE ... WITH durable_writes = false` when a table of the keyspace
  has PITR: `db::pitr::check_new_keyspace()`.

The last one is allowed if the same statement also disables PITR.

### Permissions

Enabling PITR, or setting its retention, for a table or a keyspace needs the
MODIFY permission on ALL OBJECT STORAGE, in addition to the ALTER or CREATE
permission that the statement itself needs. This way an administrator can
configure a backup location and still choose which users may use it. ALTER
alone isn't enough to tell these users apart: whoever creates a table gets all
the permissions on it. `db::pitr::check_permission()` checks this for CQL, and
`UpdateContinuousBackups` has the same rule.

Disabling PITR, or removing an option with `= null`, needs only ALTER. Removing
an option at TABLE scope can enable PITR for the table, but only if the keyspace
or the cluster enables it, which was done by somebody who had the permission.
In the same way, removing a table's retention gives it the keyspace's or the
cluster's, which may be longer.

`ALTER CLUSTER` is allowed only to superusers.

There are no permissions on a specific endpoint or bucket, so a user who may
enable PITR may also use Alternator's `ExportTableToPointInTime`, which needs
the same permission and lets the user choose the bucket.

### Checks when setting the location

The endpoint is also checked by the `ALTER CLUSTER` statements that could make
the location unusable, so that a mistake is reported to whoever made it, and
not later to a user who enables PITR for a table and can't correct it:

* Setting `continuous_backup_location` is rejected if it names an endpoint that
  is not in `object_storage_endpoints`: `db::pitr::check_new_location()`.
* Setting `object_storage_endpoints` to a list without the endpoint that
  `continuous_backup_location` names, or removing the option, is rejected while
  the location is set: `db::pitr::check_new_endpoints()`.

The check when enabling is still needed: the location may be unset, and
`scylla.yaml` and the file of `initial_cluster_config_file` can hold values that
these statements didn't check.

So the options must be set in the order `object_storage_endpoints`,
`continuous_backup_location`, `continuous_backup_enabled`. They are registered in
this order, so `DESCRIBE SCHEMA` prints them in this order and its output can be
replayed.

## Alternator

`UpdateContinuousBackups` sets the table's options at TABLE scope:

* `PointInTimeRecoveryEnabled` sets `continuous_backup_enabled`.
* `RecoveryPeriodInDays` (1 to 35, as in DynamoDB) sets
  `continuous_backup_retention_seconds`. Without it, enabling a table that
  doesn't have PITR removes the table's own retention, so the table gets its
  keyspace's or the cluster's (by default 35 days); enabling a table that
  already has PITR, or disabling, keeps the table's retention.

The write is a group0 schema change made on shard 0, which checks the table
again under the group0 guard and retries on a concurrent schema change.
Enabling a table that can't have PITR is a
`ValidationException`; enabling without a usable `continuous_backup_location`
is a `ContinuousBackupsUnavailableException`. The operation needs the ALTER
permission on the table and, unless it only disables PITR, the MODIFY
permission on ALL OBJECT STORAGE (see [Permissions](#permissions)).

`DescribeContinuousBackups`, and the response of `UpdateContinuousBackups`,
report `PointInTimeRecoveryStatus` and, when it is `ENABLED`,
`RecoveryPeriodInDays`: the retention resolved from all scopes, rounded down to
whole days and at least 1. It can be more than DynamoDB's limit of 35 days if a
longer retention was set in CQL. `ContinuousBackupsStatus` is the same as
`PointInTimeRecoveryStatus`, since Alternator has no other kind of backup.
`EarliestRestorableDateTime` and `LatestRestorableDateTime` are [the times that
the table can be restored to](#restoring-an-alternator-table).

After PITR is enabled, a restore is possible only when the first
[base](#which-times-a-table-can-be-restored-to) was taken. Until then, usually
a few seconds, `EarliestRestorableDateTime` and `LatestRestorableDateTime` are
missing, and `RestoreTableToPointInTime` fails with
`PointInTimeRecoveryUnavailableException`.

`CreateTable` stores `continuous_backup_enabled = false` at TABLE scope, so a
new Alternator table doesn't have PITR, whatever its keyspace or the cluster
sets, until `UpdateContinuousBackups` enables it, as in DynamoDB. A table created
before all the nodes supported PITR doesn't have this `false`, so a value that
is set for the whole cluster does apply to it.

The code is in `alternator/continuous_backups.cc`.

## Following the commitlog

Writes have to reach the backup soon after they are made, but a shard may write
to the same commitlog segment for hours. Closing the segments early would waste
the rest of their space, and the commitlog would then flush memtables more often
to free it. So the segments' life cycle doesn't change, and the backup reads a
segment while it is being written.

`commitlog::synced_segments()` returns the shard's segments, and how much of
each one is synced to the disk. What is synced never changes, with one exception
that `synced_segments()` takes care of: an oversized entry, which is spread over
several segments, is rolled back if it fails, and other entries are written over
it. So it isn't counted as synced until all of it is written.
`commitlog::read_log_file_range()` reads only what was added since the previous
time.

When the commitlog doesn't need a segment any more, because all its writes are
in sstables, it deletes or recycles the file. If the backup is late, for example
because the object storage is unreachable, the writes in this file would be
missing from it. So before the commitlog disposes of a segment, it asks a
`commitlog::segment_archiver`, if one is set, what to do with it:

* **release**: delete or recycle the file as usual. This is the normal case,
  since a memtable is usually flushed long after its writes were archived.
* **move** the file to the `archive` sub-directory of the commitlog directory,
  where it belongs to the archiver. It is not replayed when the node restarts,
  and it doesn't count in the commitlog's disk usage, so writes continue as
  usual. If the move fails, the archiver is told, and can still read the file
  where it was.
* **wait**: keep the file, and all the newer ones, in the commitlog. In the end
  the commitlog reaches its size limit, and writes wait too. Before that, when
  the commitlog reaches its flush threshold, it starts to flush memtables
  often, although this can't free the space.

The segments that are found on disk when a node starts go through the same check
after they are replayed. These include segments that still waited for the
archiver when the node was shut down. They can't wait, because the commitlog
must not replay them a second time, so they are moved instead.

## Archiving the commitlog

`db::pitr::archiver` is a sharded service that uploads the new writes of tables
with PITR. It is created before the commitlog that was found on disk is
deleted, starts to upload after the node joined the cluster, and is stopped
after the node was drained.

Every `continuous_backup_sealing_seconds`, shard 0 starts a round on all the
shards of the node:

1. Each shard syncs the commitlog, and takes the list of its segments and of how
   much of each is synced.
2. It waits until the cluster config cache is refreshed, and finds which tables
   have PITR. The order of these two steps matters: a table may have been
   created with PITR and written to just now, and with older settings its writes
   would be dropped.
3. It reads what was added to the segments since the previous round, and keeps
   the writes of the tables with PITR, compressed, in memory
   (`db/pitr/archive_builder.hh`).
4. Shard 0 joins what the shards kept, and uploads it as one archive object. A
   round in which there were no such writes uploads nothing. A shard that has at
   least 1 MB uploads its own object, so that shard 0 isn't a bottleneck.
5. If all this succeeded, the time when the round began is now the node's
   `archived_until`: every write that it received before that was archived.
   Shard 0 writes this in the node's own [object](#objects).

Between the rounds this needs no memory, because the writes are on the local
disk, in the commitlog. A round begins early when 128 MB of a shard's commitlog
wait for it. An object is ended when its compressed size is 16 MB, which limits
the memory that a shard needs, or when it has so many tables that its
[footer](#format) is 512 KB. At such a rate of writes, the price of another
request is negligible.

A table that is dropped while it has PITR remains in the list of tables to
archive until a round archives its last writes. The list of the dropped tables
comes from `system.continuous_backup_periods`, so it also has a table that was
created and dropped between two rounds, or that was dropped just before the node
restarted. A round can also begin while the node is still applying the `DROP
TABLE`, after the table was removed from memory. So the archiver is told about
the change before the node begins to apply it. The last writes can be lost only
if `continuous_backup_location` is removed or changed before they are archived,
which is possible if no other table has PITR.

The same is done for a CQL table whose PITR is disabled, because it can still be
restored to a time before that. Unlike a dropped table, such a table still gets
writes, and some of them may be from before PITR was disabled, if they are slow
to arrive. So its last writes are archived by a round that began at least 5
seconds later. Writes whose timestamp is after PITR was disabled are never
archived. If the object storage is not reachable, disabling PITR isn't
enough to give up these writes and free the disk space:
`continuous_backup_location` must be removed too.

An Alternator table whose PITR is disabled is removed from the list immediately:
as in DynamoDB, disabling gives up the table's backup, so what wasn't uploaded
yet is never uploaded.

The source tables of the running restores are also archived, even if they no
longer have PITR or no longer exist. The archiver learns about tables only in
its rounds, and a restore that began before its source was dropped or disabled
still needs the source's last writes.

If an upload fails, it is retried until it succeeds or there are no more tables
to archive: PITR was disabled for all of them, or they were dropped, and
`continuous_backup_location` was removed. Meanwhile, the segments that the
commitlog doesn't need any more are moved to the `archive` directory. The limit
of these files, `continuous_backup_max_pending_mb`, is for the whole node, and
is divided equally between its shards, as the commitlog's own size limit is.
When the files of a shard reach its part, the answer to the commitlog becomes
`wait`, so the shard's commitlog fills up and its writes stop until the storage
is reachable again. This can happen in a busy shard before the others.

### Priority

The archiver runs in the commitlog's scheduling group, and not in the `backup`
group, which has a low priority and is used for uploading snapshots. The reason
is that archiving must keep up with the writes: if it is slower than them for
long enough to use up `continuous_backup_max_pending_mb`, writes wait for it, so
its priority shouldn't be lower than theirs. For the same reason, the options
that limit the disk throughput of background work,
`backup_io_throughput_mb_per_sec` and `maintenance_io_throughput_mb_per_sec`,
don't apply to it. Also, the archiver asks the commitlog to sync its segments
and to release their files, and writes may wait for this work too.

For uploading, each shard has 8 connections to the object storage that other
work doesn't use. This is the pool `commitlog` of the configuration option
`object_storage_connections`.

The price is that when the CPU is busy, archiving takes more of it from the
users' requests than work in the `backup` group does.

### Objects

The names of the objects begin with the prefix of `continuous_backup_location`
and the [directory of the cluster](#settings):

* `commitlog/{host id}/{number}_{min timestamp}_{size}`: writes that the node
  recorded in the commitlogs of its shards, in the format described
  [below](#archived-commitlog). The number is usually the time when the node
  began to write the object, in milliseconds since the epoch, but it is always
  higher than the previous one, also if the clock was set back. It is padded
  with zeros, so that the names sort by it, and a restore can list only the
  later objects. The minimum write timestamp in the object and its size, in
  bytes, let it skip an object that has only later writes, and read a small
  object with one request.
* `commitlog/{host id}/late/...`: the same, for objects that have a write which
  is more than 10 minutes older than the object's number, for example because it
  was a hint. Usually there are very few. All the other objects have no writes
  from more than 10 minutes before their number.
* `nodes/{host id}`: a JSON object with the node's `dc`, `rack` and number of
  `shards`, and `archived_until_ms`, its `archived_until` in milliseconds since
  the epoch. The node writes it again every `continuous_backup_sealing_seconds`.
  `complete` is true if the node was decommissioned and uploaded all its writes
  before it left. Restores use this object to know [if they miss
  something](#which-nodes-a-restore-waits-for). `history_until_writetime` is
  explained [below](#saving-the-history-of-the-tables).

All the JSON objects also have a `version`, now 1, the version of their format. A
new version is needed only for a change that an old reader can't ignore. The
format of the archived commitlog has [its own version](#format).

### After a restart

The segments that were found on disk are moved to the `archive` directory after
they are replayed. To know what was already archived, the archiver reads the
footer of the last object that the node wrote: it has the position until which
the commitlog of each shard was archived. What is before these positions isn't
archived again. If this object is damaged, everything that is still on the disk
is archived, maybe again. Applying a write twice is harmless.

The first round after a restart also archives what is left of every dropped
table that can still be restored, because the node doesn't remember whether it
already did this.

A clean shutdown doesn't wait for the last writes to be uploaded. They wait in
the `archive` directory for the next start.

After `nodetool drain`, the archiver continues to upload what is left for as
long as the process runs.

A decommissioned node doesn't start again, and its disk may be deleted as soon
as the decommission completes. So the decommission uploads the node's last
writes before it completes: `archiver::archive_before_leaving()`. If this fails,
or takes more than a minute, a warning is logged and the decommission completes
anyway, so that an outage of the object storage doesn't prevent it. The archiver
then continues to try for as long as the process runs, and the metric
`scylla_pitr_pending_bytes` is 0 in all the shards when it is done. If the disk
is deleted before that, the backup misses what this node recorded and didn't
upload. This is the same as when a node is lost: the writes are still in the
backup if other replicas recorded them too. A restore that may miss such writes
[has a warning](#which-nodes-a-restore-waits-for).

### Metrics

Each shard has these metrics:

* `scylla_pitr_active`: whether there is anything to back up.
* `scylla_pitr_lag_seconds`: how long ago `archived_until` was. Normally it is
  up to `continuous_backup_sealing_seconds`, and the time that an upload takes.
* `scylla_pitr_pending_bytes`: how much of the commitlog waits to be uploaded.
  It includes the writes of tables without PITR.
* `scylla_pitr_archive_directory_bytes`: the size of the files in the `archive`
  directory, and `scylla_pitr_archive_directory_max_bytes`, its limit. When it
  approaches the limit, writes are about to stop.
* `scylla_pitr_errors`: failed attempts to upload. They are retried.
* `scylla_pitr_missing_encryption_key`: 1 while nothing is uploaded because the
  [encryption key](#encryption) of some table isn't available, otherwise 0. The
  log, and the status call below, say which table.
* `scylla_pitr_uploaded_objects` and `scylla_pitr_uploaded_bytes`.
* `scylla_pitr_snapshots` and `scylla_pitr_snapshot_errors`: how many
  [bases](#base-backups) this node took as the group0 leader, and how many
  attempts failed. Only shard 0 has these and the next one.
* `scylla_pitr_oldest_snapshot_age_seconds`: on the group0 leader, how long ago
  the last base was taken, of the table for which this is the longest. It is 0
  on the other nodes, so use the maximum over all the nodes. If it is much
  longer than `continuous_backup_snapshot_interval_seconds`, the bases fail, and
  the log of the leader says why, for example which nodes are down.
* `scylla_pitr_encryption_differences`: on the group0 leader, how many
  encryption keys or settings [are not the same on all the
  nodes](#comparing-the-encryption-of-the-nodes). It is 0 on the other nodes.
* `scylla_pitr_saved_history_age_seconds`: on the group0 leader, how long ago all
  the changes of the tables were [saved](#saving-the-history-of-the-tables).
  Normally it is up to `continuous_backup_sealing_seconds`. It is 0 on the other
  nodes. `scylla_pitr_saved_history_objects` and
  `scylla_pitr_saved_history_errors`: how many objects were written for this, and
  how many attempts failed.
* `scylla_pitr_restored_writes` and `scylla_pitr_restored_bytes`: what this shard
  replayed to restore tables. A write is counted once for each replica that
  received it. `scylla_pitr_restore_errors`: requests to replay that failed.

Scylla only exports metrics, and Scylla Monitoring has the rules that turn them
into alerts. These are good reasons for an alert:

* `scylla_pitr_missing_encryption_key > 0` for a few minutes.
* `scylla_pitr_lag_seconds > 300`: the last 5 minutes would be lost in a
  disaster. This covers any reason for which nothing is uploaded.
* `scylla_pitr_saved_history_age_seconds > 300`: the same for changes of the
  schemas.
* `scylla_pitr_archive_directory_bytes` is more than half of
  `scylla_pitr_archive_directory_max_bytes`.
* The maximum of `scylla_pitr_oldest_snapshot_age_seconds` over the nodes is
  more than twice `continuous_backup_snapshot_interval_seconds`.
* `scylla_pitr_encryption_differences > 0`.

### The status call

`GET /storage_service/continuous_backup/status` returns some of this for all the
live nodes at once, whichever node is asked. It fails if one of them doesn't
answer. For each node it has:

* `archived_until`, and `lag_seconds`, how long ago it was.
* `pending_bytes`, the sum of the metric over the shards.
* `last_error` and `last_error_time`. The metrics only count the errors. The
  error is also in the log. It is not cleared when a later attempt succeeds, so
  look at its time and at `lag_seconds` to see if there is still a problem.

It also has one `latest_restorable_time` for the cluster, which is a few seconds
before the lowest `archived_until`. This is the latest time that a table could be
restored to if all these nodes were lost now. While they are up, a table can be
restored to the present: see [How recent a restore can
be](#how-recent-a-restore-can-be).

`location` is where the cluster is backed up: the endpoint, the bucket, and the
prefix together with the [directory of the cluster](#settings). Write it down
while the cluster is alive: this is where its backup is if the cluster is lost.

### Uploading now

`POST /storage_service/continuous_backup/sync` starts a round on all the shards
without waiting for the interval, and returns when everything that was written
before the call was uploaded. It fails if an upload fails. A restore does the
same on every live node. On the group0 leader, the call also [saves the last
changes of the tables](#saving-the-history-of-the-tables).

### The cost of requests

Object storage charges for every request that writes an object, whatever its
size. The estimates here use the prices of S3 Standard in us-east-1: $0.005 for
1000 PUT requests, and $0.023 per GB for a month of storage.

* A node with few writes makes two PUTs per interval: the writes of all its
  shards, and its `nodes/` object. With the default of 2 minutes this is about
  $0.22 a month for each node, and $0.86 with 30 seconds. It doesn't depend on
  the number of tables or shards. A node without writes makes only the second.
* A shard that writes more than 1 MB per interval, after compression, makes its
  own PUT. But keeping 1 MB for 35 days costs 5 times more than this request.

The price of a longer interval is that if a node is lost, more of its last
writes were not archived yet.

## Archived commitlog

The writes that were recorded in the commitlog are archived in objects of our
own format (`db/pitr/archive_format.hh`), not as copies of the commitlog
segments. A segment holds the writes of all the tables of a shard, while an
archive object:

* has only the writes of tables with PITR;
* groups the writes by table, so a restore of one table reads only that table's
  part of the object;
* [encrypts](#encryption) the writes of each table with that table's own key, as
  its sstables are, although the tables share the object;
* has an index with the range of write timestamps of each table, so a restore
  can skip an object without reading it.

### Format

```
table 1, shard 0 | table 1, shard 5 | table 2, shard 0 | ... | footer | trailer
```

* A **section** has the writes of one table in the commitlog of one shard: for
  each write, its size (4 bytes) and an `archived_write`, which is the write's
  position in the commitlog and its `frozen_mutation`. The first write in a
  section that uses a schema version also has the `column_mapping` of this
  version. So a section can be read without knowing the table's old schemas,
  which may no longer exist anywhere else. Parsing a type is recursive, so types
  that are nested too deeply are refused before they are parsed: more than 100
  levels, where `frozen<>` is also a level, or more than CQL allows if the
  cluster config option `max_type_nesting` was raised. If a table has deeper
  types than that, its writes are skipped with a warning that says to raise the
  option and restore again.

  The section is cut into blocks of 64 KiB, regardless of where a write begins
  or ends, and each block is compressed with zstd, and then encrypted if the
  table is encrypted. A block starts with a header of three 4-byte integers: its
  stored size, its uncompressed size, and a CRC32C checksum of these two and of
  the block as it is stored.
* The **footer** is an `archive_footer`: a list of the sections, sorted by table
  id and then by shard, so a restore reads one range of the object. For each it
  has the table's id, the shard, the section's offset and size, its
  size before compression, the number of writes, and the minimum and maximum
  write timestamp. For an encrypted section, it also has a `section_encryption`.
  The footer also has, for each shard of the node, the position until which its
  commitlog was archived, in this object or in earlier ones: see [After a
  restart](#after-a-restart).
* The **trailer** is the last 20 bytes: the footer's size (4 bytes), the
  version of the format (4 bytes), a CRC32C checksum of the footer, its size
  and the version (4 bytes), and the magic number (the 8 characters
  `SCYLPITR`).

The footer and the trailer are at the end because this is easier for the writer:
it knows the offsets and the sizes of the sections only after it compressed
them. A reader could work just as well with an index at the beginning. As it is,
it first reads the trailer and the footer from the end of the object, and then
only the byte range of the section it needs.

All of these are encoded by the serializers that the IDL compiler generates from
`idl/pitr_archive.idl.hh`. The header of a block and the trailer are `final`
there, so they have a fixed size. All integers are little-endian. The checksums
are calculated by `utils::crc32`, which starts from 0 and doesn't invert the
result, so they are different from what other implementations of CRC32C usually
return.

Objects are kept for the retention period, so they must stay readable by later
versions of Scylla. Fields can be added at the end of the IDL structures that
aren't `final`, with the `[[version]]` attribute. A change that an old reader
must not ignore has to increase `archive_format_version`, and the new version
may be written only after a cluster feature says that all the nodes can read it.
This is needed, for example, for blocks larger than 64 KiB, or for another field
in the header of a block. The trailer can never change, because the version is
read from it. A reader refuses an object with a
version it doesn't know, an object that is truncated, and a block or a footer
whose checksum is wrong (`malformed_archive_error`).

### Encryption

If a table is encrypted at rest, its section is encrypted with the key that this
node uses for new sstables of the table: by the table's
`scylla_encryption_options`, or else by the node's `user_info_encryption`. So a
restore needs only the keys of its own table. A table whose sstables aren't
encrypted isn't encrypted in the archive either, even if the commitlog is
(`system_info_encryption`). The snapshots need nothing more, because the
sstables are uploaded as they are.

The archiver gets the keys from `db::data_key_provider`, which `ent/encryption`
implements (`sstable_key_provider`):

* It asks for the key of each table after it synced the commitlog. So what was
  written after the node knew that the table became encrypted is never uploaded
  in plain text.
* A dropped table is encrypted by the options that it had when it was dropped,
  which are in `system.continuous_backup_schemas`.
* If the key isn't available, nothing is uploaded in plain text instead: the
  shard's archiving fails and is tried again, as when the object storage is
  unreachable. This also stops the archiving of the other tables of the shard,
  because an archive object has the writes of all of them, and the metric
  `scylla_pitr_missing_encryption_key` is 1 until the key is available. If
  this lasts too long, the `archive` directory reaches its limit and [writes
  stop](#following-the-commitlog). Only if the table
  was dropped and its key can never be used, for example because the key was
  deleted too, its last writes are skipped, with an error in the log.

Each section is encrypted with a key of its own (`db::pitr::section_cipher`),
which is derived from the table's key and 32 random bytes, the salt, with
HKDF-SHA256. The cipher is always AES-256-GCM, whatever the table's
`cipher_algorithm` is. But it isn't stronger than the table's key, which may be
shorter. Each block is encrypted separately, with its number in the section as
the nonce, which is unique because no other section has this key. GCM adds a
16-byte tag to each block, which also authenticates the two sizes in its header.

The `section_encryption` in the footer has what is needed to decrypt the section:

* the encryption options, such as the name of the key provider and of the KMS
  host, and the ID that the provider gave to the key. With KMS, GCP and Azure,
  this is the key itself, encrypted by the master key. An unencrypted key is
  never stored;
* the salt;
* a tag that authenticates all that the footer says about the section, and also
  the node and shard that wrote it and the end of the object's range, which are
  only in the object's name. So a section that was moved to another table or
  object is not accepted. The reader checks this before it reads the section.

A wrong key, or a section that was changed, is an error, and never wrong data.
The restore treats it as [a damaged object](#errors-and-leader-changes), and
also a key that doesn't exist any more: it continues without the section, with a
warning. If the key only isn't available now, for example because of a network
problem, it tries again until this is solved, or the new table is dropped. This
includes what the administrator can solve, such as a missing key file or
`kms_hosts` entry, if the encryption options of the section are still those of
`user_info_encryption`, or of one of the schemas that the table had in the
retention period. If not, waiting for this may be useless, so the restore
continues without the section, and can be repeated after it is solved.

The encryption options and the ID come from the object storage, so they are used
carefully. Reading never creates a key or a key file. Options that decide which server or
credentials to use are accepted only if the same are in `scylla.yaml`, or in one
of the schemas that the table had in the retention period.

What an operator should know:

* **Each key is needed until the last backup that uses it is not needed any
  more**, also after the table got another key or was dropped.
* All the nodes should have the same configuration of encryption, because any of
  them may read what another one wrote. If a node can't decrypt it, because it
  has another key, the restore asks the other nodes. If none of them can, the
  restore [waits for 10 minutes](#errors-and-leader-changes), and then continues
  without it, with a warning. Also, a node without `user_info_encryption`
  uploads what it has in plain text, as its sstables are. The nodes [are
  compared](#comparing-the-encryption-of-the-nodes) to find such mistakes.
* `LocalFileSystemKeyProviderFactory`, the default provider, keeps the key in a
  file on the node, and a node without the file creates another key. So [the same
  file must be copied to all the nodes](../operating-scylla/security/encryption-at-rest.rst),
  and kept as long as the backups. There is [a
  warning](#comparing-the-encryption-of-the-nodes)
  about this.
* `ReplicatedKeyProviderFactory`, which is deprecated, keeps the keys in a table
  of the cluster. If the cluster is lost, its backups can't be read.
* The commitlog, and what waits in its `archive` directory until it is
  uploaded, is encrypted only if `system_info_encryption` is enabled.
* After a table becomes encrypted, what was uploaded before stays unencrypted
  until the retention period passes. If encryption is disabled for a table, the
  writes that weren't uploaded yet are uploaded unencrypted, as they would be
  written to an unencrypted sstable. The same happens if the table is dropped and
  created again `WITH ID` of the old one, but without encryption.
* A snapshot has the sstables as they are. After a table becomes encrypted, or
  gets another key, its old sstables stay as they were until they are compacted
  or `nodetool upgradesstables -a` rewrites them, and until then new snapshots
  have them too.

What isn't encrypted, so anyone who can read the bucket can see it:

* In the archive: table IDs, the number, sizes and time range of each table's
  writes, the encryption options, and the IDs of nodes, and in the names of the
  objects also their first write timestamp. What was written is encrypted.
* In the snapshots: the names of keyspaces and tables, tokens and sizes in the
  manifest, and what sstables never encrypt: the components `TOC.txt` and
  `Scylla.db`. If the table has large partitions, rows or cells, `Scylla.db` has
  the keys of the largest ones, so these keys are not encrypted either.
* In [the saved definitions](#saving-the-history-of-the-tables), everything: the
  names and types of the columns, the indexes, the views with their conditions,
  the comment, the tags of an Alternator table, and the encryption options, which
  have the names of keys and key servers or the path of a key file. They have no
  data of the table. `nodetool backup` also uploads the definition of the table in
  plain text, in `schema.cql`.

The tags don't make it safe to let others write to the bucket. An object that is
deleted isn't noticed, an unencrypted section is accepted also for a table that
is encrypted, and sstables have no such tags at all. Neither do the saved
definitions: whoever can change them can decide what the restored table has, for
example that it isn't encrypted. So only Scylla should be allowed to write to the
bucket. Most object storage services can also keep the old versions of each
object, which protects the backup from being deleted or replaced.

#### Comparing the encryption of the nodes

Nothing else notices if nodes have different keys in the files of
`LocalFileSystemKeyProviderFactory`, because each node reads only its own
sstables. But a backup that one node wrote is also read by others, and what was
encrypted with another key can't be restored. (`nodetool cluster restore` has
the same problem, but gives no warning when the backup is made.) So a
statement that enables continuous backup for tables with such keys, or that
gives such a key to a table that has it, returns a warning. It isn't refused,
because the user can still copy the file. For example:

> The encryption key of ks.t is in a local file of each node
> (LocalFileSystemKeyProviderFactory). The backup can be restored only with this
> key. So all the nodes should have the same key file, and a copy of it should
> be kept for as long as the backup. Now the nodes don't have the same key for
> ks.t: 10.0.0.1, 10.0.0.2 have one key, 10.0.0.3 has another key. Don't replace
> a key file that is in use, because the node needs it to read its own sstables.
> Instead, copy the same new file to all the nodes, and change secret_key_file to
> its name.

An sstable remembers the name of the key file, but not which key was in it. So
after the change of the name, a node can still read its old sstables, as long as
the old file exists.

Alternator has no warnings, so after `UpdateContinuousBackups` it is only in the
log, where the warnings of CQL statements are too.

To compare the keys (`db/pitr/local_keys.cc`), the node that runs the statement
sends to all the live nodes, with the RPC verb `pitr_key_challenge`, 32 random
bytes and the encryption options of the tables. For `user_info_encryption`, each
node uses its own options instead. A node answers with the HMAC-SHA256 of the
random bytes. Its key is derived from the table's key with HKDF-SHA256, and isn't
used for anything else. So:

* The keys are never sent, and can't be calculated from the answers, which only
  show which keys are equal. Keys shorter than 112 bits, such as those of DES,
  are not compared, because someone could try all of them.
* The node never creates a key file because of this, and doesn't say why it has
  no key.
* All the nodes get the same random bytes, so nodes with the same key give the
  same answer. This shows which nodes have the same key even if the node that
  asks has another key, or none. Each check uses new random bytes.

This finds mistakes in the configuration. It isn't a protection against a
malicious node, which could return the answer of another node: the nodes of a
cluster trust each other.

Nodes that are down are not checked, and the warning lists them.

If a table has no encryption options of its own, all the nodes are asked for the
key of `user_info_encryption`, also if this node doesn't use it, because the
configuration of another node may be different. With any key provider, they also
answer whether `user_info_encryption` is enabled, and with which key provider and
which name of a key server in `scylla.yaml`. These aren't secret. If they aren't
the same, the warning says so too, for example:

> The nodes don't have the same user_info_encryption for ks.t: 10.0.0.3 doesn't
> have it enabled, so what it backs up isn't encrypted, 10.0.0.1, 10.0.0.2 use
> KmsKeyProviderFactory (kms_host = my_kms).

The name of the key server should be the same on all the nodes, because it is
written in the backup, and a node that doesn't have a server with this name
can't read what the others encrypted. What the name means on each node may be
different, for example the KMS of the node's own region.

The configuration may also change later, or a new node may have another one. So
the group0 leader repeats this comparison for the tables that have PITR: when a
node starts, when one of these tables changes, and every hour
(`base_scheduler::compare_encryption()`). When the result changes, it is written
to the leader's log as a warning, and `scylla_pitr_encryption_differences` counts
the differences. Backups continue meanwhile, because most of the nodes are
probably right, and a backup that is only partly encrypted or readable is better
than none.

### Reading the writes until a point in time

A point in time is a write timestamp, in microseconds. Restoring to the time T
keeps what was written with the timestamp T or earlier. `unfreeze_until()`
(`db/pitr/trim.hh`) does this for one archived write:

* It skips a write whose timestamps are all newer than T, without unfreezing
  it.
* It converts the write to the schema of the table that is being restored,
  using the archived `column_mapping`. Data of columns that this schema doesn't
  have is dropped. A change of the schema that doesn't affect the columns, for
  example of the table's comment, has no effect on the writes.
* If some of the timestamps are newer than T, `trim()` drops these parts:
  cells, elements of collections, row markers and tombstones. One write can
  have several timestamps, for example in a batch with `USING TIMESTAMP`.

There is one exception to keeping everything until T. A write that replaces the
previous contents of a row or a collection has new data with some timestamp ts,
and a tombstone for the old data with the timestamp ts-1. If it was ts, the
tombstone would delete the new data too. Alternator's `PutItem` does this, and
so does CQL's `SET m = {...}`. Restoring to exactly T = ts-1 must not keep only
the tombstone: the old data would be gone and the new data not there yet. So if
a tombstone has exactly the timestamp T, and the same write has something with
the timestamp T+1 in the same row, the tombstone is dropped too. A deleted cell
is handled in the same way.

This rule can't always tell what was meant, and then the restored table is
wrong by one microsecond:

* `SET m = {}` writes only the tombstone, so it looks like a deletion that was
  made one microsecond earlier, and is restored as if it was.
* A real deletion at T is dropped if the same write also has something newer by
  exactly one microsecond in the same row. This needs a batch with such
  explicit timestamps, or a read repair that sent two separate writes together
  to a replica that missed both. In the case of read repair, the other replicas
  have the deletion as a separate write, which is restored.

## Base backups

A restore that only reads the archived commitlog has to read all of it, from the
time the table got PITR. If it starts from a copy of the table's data, it needs
only what was written later. We call this copy a _base_. A base is a [cluster
backup](object_storage.md) of the table: a cluster snapshot, whose sstables are
then uploaded. The object storage gets a `manifest.json` that lists them.

### When bases are taken

Shard 0 of the group0 leader takes the bases (`db/pitr/base_scheduler.hh`). A
table needs a new base:

* Immediately, if there was no base since its current backup period began and
  the archived commitlog isn't enough to know what the table has: after PITR was
  enabled for an existing table, after a `TRUNCATE`, after sstables were loaded
  into the table (for example by `nodetool refresh`), when a table that was
  restored becomes ready, and when a table is created `WITH id = ...`. A new
  table with its own ID doesn't need this, because an empty base would have
  nothing. The leader notices all these at once, and not only in its next check,
  because all of them change `system.continuous_backup_periods`.
* When `continuous_backup_snapshot_interval_seconds` passed since its last base.
  All the tables whose last base is older than half of this time are then
  included in the same base, so tables that got PITR at different times soon
  have their bases together. A base is one snapshot, which is a topology
  operation, for many tables (up to 256 at once).

For each base, the leader does the following:

1. It checks that all the nodes are up, because [the cut](#the-cut) needs all of
   them.
2. It takes a cluster snapshot, whose name has the time and 8 random digits, for
   example `continuous_backup-20261231T130013.482Z-5f0c93e1`. The random digits
   are because a name must never be used again: a base with the same name would
   replace the old one in the object storage.
3. All the nodes upload their part of the snapshot to
   `continuous_backup_location`, as in a cluster backup. Each file of the
   snapshot is deleted from the node as soon as it is uploaded, because a file
   that compaction already replaced takes disk space only for the snapshot. If a
   table is dropped meanwhile, the others continue.
4. It writes the time of the base to `system.continuous_backup_periods`, in one
   group0 command for all the tables.
5. It deletes the snapshot from the nodes. The backup stays.

If something fails, for example because a node or the object storage is down,
the leader deletes the snapshot and tries again after 5 seconds, then 10, and so
on up to 5 minutes. If the failure was after the snapshot was taken, the delay
can grow up to `continuous_backup_snapshot_interval_seconds`: a snapshot flushes
the memtables, so it shouldn't be taken more often than usual only because it
fails. The next attempt is also of fewer tables, half of those that failed, and
prefers other tables. So if only one table can't be backed up, for example
because one of its files can't be read, soon only this table has no new bases.

If the leader changes, the new leader continues from where the old one stopped,
and doesn't take another snapshot. Everything that it needs is already in the
cluster, so the old leader doesn't need to save anything for this:

* If the snapshot is still in the queue of topology operations, or is being
  taken, its request is in group0. The new leader waits until it ends.
* When the snapshot exists, the new leader finds it by its name. The catalog of
  snapshots in `system_distributed` has its tables, and says which sstables each
  node already uploaded. Only the others are uploaded. A node that is still
  uploading sstables for the old leader finishes this first.
* `system_distributed.snapshot_cuts` has the backup period in which each table
  was when the snapshot was taken. If the table was truncated since then, or was
  dropped, this period has ended, so the snapshot isn't recorded for this table.
  If the table exists, it gets another base.

If a node is down, perhaps the old leader itself, the new one waits for it,
because only this node has its part of the snapshot. If the new leader can't
finish the snapshot, for example because this node was removed from the cluster,
it deletes it, and takes a new one. Files that were already uploaded are not
uploaded again in this case either.

Every 10 minutes, the leader looks for snapshots that it didn't manage to delete
before, and deletes them. It recognizes them by their names, so a user's
snapshot shouldn't have such a name.

The snapshot is a topology operation, so it waits until the previous one ends,
for example a node that is joining the cluster, and tablets don't migrate during
the snapshot. But the upload, which takes most of the time, isn't a part of it
and doesn't delay other operations. If a node dies in the middle of the
snapshot, the snapshot waits for it, and so do other topology operations, except
the removal or the replacement of this node: when it begins, nothing waits for
the node any more.

Unlike [the archiving](#priority), the upload of a base has a low priority: it
runs in the `backup` scheduling group, and is limited by
`backup_io_throughput_mb_per_sec` if it is set. Writes never wait for it. But if
it is too slow, the files of the snapshot take disk space for longer, and if it
is slower than the interval, there are fewer bases than there should be.

### The cost of bases

As [above](#the-cost-of-requests), the prices are of S3 Standard. A base makes
these PUT requests (more for a large file, which is uploaded in parts):

* 9 for each new sstable, one for each of its files. The snapshot flushes the
  memtables, so every tablet replica that was written to since the last base has
  at least one new sstable.
* One for each sstable in the snapshot, new or not: a small object that says
  that this base has it.
* One for the manifest of each table.

There are also 9 HEAD requests for each sstable in the snapshot, to check which
of its files were already uploaded. 1000 of them cost $0.0004.

With the default interval of 30 minutes there are 48 bases a day. For example, a
shard with 100 tablet replicas and 10 sstables in each makes 48,000 PUT requests
a day for the small objects, about $7.30 a month, and 432,000 HEAD requests,
about $5.30 a month, even if nothing is written. If all these tablets are
written to all the time, the new sstables add at least 43,200 PUT requests a
day, about $6.60 a month. All these are much more than the requests of the
archived commitlog, up to $0.43 a month for a shard. They are inversely
proportional to `continuous_backup_snapshot_interval_seconds`, so if a table is
large or has many tablets, a longer interval is cheaper, but a restore will have
more of the commitlog to replay.

This matters mostly for tables with few writes. With many writes, storing the
archived commitlog costs much more than all these requests: each 1 MB/s that is
archived is 3 TB in 35 days, about $70 a month.

### The cut

The replay after a base must not miss a write that isn't in the base. It should
also not repeat older writes: compaction may have already purged a deleted row
together with its tombstone, and then writing the row again would bring it back.
So the snapshot has to know exactly where in the commitlog of each shard the
replay should begin. This is the _cut_ (`db/pitr/base_cut.hh`). Each shard of
each node does the following, for each table with PITR:

1. It takes the position of the last write in its commitlog, and at the same
   time, without preemption, starts a new phase of the table's pending writes.
   The position is the cut.
2. It waits for the writes of the previous phases. A write enters a phase before
   it is added to the commitlog, and leaves it after it is in the memtable. So
   now all the writes up to the cut are in the memtable, except those that failed
   on this replica in the middle.
3. It flushes the memtables, and then takes the snapshot, which therefore has
   all the writes up to the cut.

The replay is of the writes **after** the cut. Some of them may also be in the
snapshot. This is harmless, because applying a write twice changes nothing.

No write is delayed by the cut, but the snapshot waits for the slowest write in
progress.

**Every node of the cluster** takes part, also nodes without a replica of the
table. The replay reads a write only if it is after the cut of the shard that
wrote it to its commitlog, so it doesn't matter which nodes have the tablet's
replicas later:

* If a tablet moves to another node after the snapshot, that node's commitlog
  has the new writes, after its own cut, so they are replayed. The old node may
  have nothing more to replay.
* If a tablet left a node before the snapshot, its writes in that node's
  commitlog are before the cut, so they aren't replayed.
* A tablet can't move in the middle, because a snapshot can't run at the same
  time as a tablet migration, split or merge.

The cut isn't a timestamp, because the timestamp of a write is set before the
write reaches the replicas. A write that is a bit older than the snapshot may
arrive just after it, or even hours later, as a hint. The snapshot doesn't have
it, and a replay of only the writes with later timestamps would miss it. A
replay that begins at an earlier timestamp, to be safe, would repeat older
writes, and as explained above it could bring back deleted data.

There is one very unlikely case in which a replay after the cut can still bring
back deleted data. A write that is older than an existing tombstone arrives at a
node just after its cut, and before the node chooses the sstables of the
snapshot, a compaction purges them both. Then the base has neither of them, and
the replay writes the old data again. For this, the tombstone must already be
old enough to be purged when the write arrives, so it can only happen if
`gc_grace_seconds` is shorter than the time that a write can be late (hints are
kept for 3 hours by default), or if the table's tombstone GC mode is
`immediate`. We don't prevent it, because then each base would have to stop the
purging of tombstones.

The positions can be compared only if a shard never uses the same or a lower
segment id again. The ids begin with the time that the node started, so they
could go back if the clock was set back. To prevent this, the commitlog keeps on
disk an id that is higher than all those used so far, and after a restart the
ids begin above it. The id is in the name of an empty file in the `archive`
directory, `.reserved_ids-<shard>-<id>`. To not replace this file for each new
segment, the id is 100 ahead, and the file is replaced only when the ids reach
it. All this starts when the shard archives for the first time, because the
archive objects have these positions too.

**There can be no new base while a node is down.** This is so for any cluster
snapshot, but here it also matters that we need the cut of every node. The
continuous backup itself doesn't stop: the other nodes still archive their
commitlogs, and a restore can start from an older base. But it has to replay
everything that was written since that base. This isn't a problem if the node is
down for a short time, for example during a rolling restart. But if it is down
for days, the commitlog to replay keeps growing, and a restore becomes much
slower. So a node that isn't going to return should be removed or replaced, or
marked as permanently down with `nodetool excludenode`. An excluded node can
never return to the cluster, so the snapshot treats it like a node that already
left. While there are no new bases, the [metric](#metrics)
`scylla_pitr_oldest_snapshot_age_seconds` grows, and the group0 leader writes a
warning to its log, once per interval, with the ids of the nodes that are down.

If a snapshot is taken without a flush (`skip_flush`), it has no cut, and a
restore can't start from it. The log of the topology coordinator says so.

### What the manifest has

The manifest of a table with PITR has one more member, `continuous_backup`:

```json
"continuous_backup": {
    "cut_time": 1798707600123000,
    "max_write_timestamp": 1798707599876543,
    "period_start": 1798600000000000,
    "last_truncate_time": 1798700000000000,
    "nodes": [
        {
            "host_id": "2ef3a1f4-...",
            "segment_ids": [1798700000001, 1798700000003, ...],
            "positions": [4096, 118784, ...],
            "first_object": 1798707480000
        },
        ...
    ],
    "left_nodes": ["7c1b09aa-...", ...]
}
```

* `cut_time`: a time after all the nodes chose their sstables. The base can be
  used only for a later point in time. It isn't enough that the base has no
  newer writes, because compaction may have dropped data that was deleted
  between the point in time and the base.
* `max_write_timestamp`: the latest write in the base. A restore to an earlier
  point in time prefers [another base](#finding-the-base). It is missing if the
  table was empty.
* `period_start`: the `start_writetime` of the [backup
  period](#which-times-a-table-can-be-restored-to) in which the base was taken.
* `last_truncate_time`: when the table was last truncated, if it was, as far as
  the nodes know: a node that got its replica later doesn't know. The full
  history is in `system.continuous_backup_periods`.
* `nodes`: the nodes that were in the cluster, and the cut of each of their
  shards, by the shard's number: a segment id (without the shard number that is
  in the name of the segment's file) and a position in this segment.
  If the node restarts with a different number of shards, its archived commitlog
  may have shards that aren't in this list. For such a shard, the replay should
  read only segments whose id is higher than all the segment ids in the node's
  list. This is right both for a shard that existed only before the base and for
  one that exists only after it, because the segment ids of all the shards grow
  when a node restarts.
  `first_object` is a number in the names of the node's archive
  [objects](#objects): all the writes after the cut are in objects with this
  number or a higher one, so a restore lists only those.
* `left_nodes`: the nodes that had left the cluster, or were marked as
  permanently down. Nothing that they wrote should be replayed. A node that is
  in neither list joined after the base, so everything that it wrote should be.

All the times are in microseconds since the epoch, like write timestamps. Each
node measures them by its own clock, and the manifest has the latest.

Until the backup, all this is in the table `system_distributed.snapshot_cuts`.
It has to be saved, because the backup is a separate operation, which may run
much later and on another node. The backup can't ask the nodes for their
positions, because by then they are after writes that the snapshot doesn't have.
The other things that the backup needs to know about the snapshot are also in
tables. A restore doesn't need any of these tables, only what is in the object
storage.

### How many copies are stored

Each write is archived RF times, because each replica archives its own
commitlog. Bases can do better, thanks to incremental repair: after it, the
repaired sstables of all the replicas of a tablet have the same data. So a
cluster backup stores the repaired sstables of only one replica of each tablet,
and the sstables that weren't repaired yet of all the replicas. A table that is
never repaired incrementally is stored RF times.

An sstable is uploaded only once, even if it is part of many bases. But when
incremental repair marks an sstable as repaired it also gives it a new id, so
data that was uploaded before it was repaired is uploaded once more after it,
and the earlier copies are also kept, as long as the bases that have them. So
the best time for a base is right after a repair. For now, bases are taken
without regard to repairs.

## Saving the history of the tables

To restore a table, its data isn't enough. We also need to know which schema it
had at each time, and when it was backed up. All this is in group0, in
`system.continuous_backup_periods` and `system.continuous_backup_schemas`, and
restores read it from there. But if the whole cluster is lost, group0 is lost
too. So the group0 leader also saves it in `continuous_backup_location`, as these
small JSON objects (`db/pitr/saved_history.hh`):

* `keyspaces/{keyspace}_{hash}`: the `CREATE KEYSPACE` statement of the keyspace,
  as it is now. Older definitions aren't kept. A change of the replication takes
  time, and this changes only when it ends. The name has a hash of the statement,
  so that the names are enough to know if it changed. If there are two for a
  moment, the one with the later `saved_at_ms` counts.
* `schemas/{keyspace}/{table}/{table id}/{since}`: the definition that the table
  had from the write timestamp `since` until that of the next object. It is
  written once, and never changes. It has the CQL statements that create the
  user-defined `types`, the `table` with its ID and dropped columns, its
  `indexes` and its materialized `views`. The `tags` are separate, because a
  restore copies only some of them. The `table` of an Alternator table is also
  in CQL, and not in the format of CreateTable, which can't describe the
  separate columns that tables from old versions have for the keys of their
  indexes, or properties that were changed with CQL. But CQL can't create the
  indexes of such a table, so they are in `alternator_indexes`, in the format of
  the DynamoDB API. It also refuses names with the characters `.` and `-`, so
  Alternator itself should create the table, with the columns and properties
  that `table` has.
* `tables/{keyspace}/{table}/{table id}_{version}`: the `periods` in which the
  table was backed up, as in `system.continuous_backup_periods`. `version` is the
  timestamp of the last change. A change writes a new object, and then deletes
  the older ones, so usually there is only one. If there are more, the one with
  the latest version counts.
* `nodes/{host id}`, [which every node writes](#objects): in those of nodes that
  are, or were, the group0 leader, `history_until_writetime` is a group0
  timestamp, in microseconds since the epoch. Every change that was made until the
  latest of them is in the other objects.

For example:

```json
{"version": 1, "keyspace_name": "ks", "table_name": "t", "table_id": "f5b9a8c0-...",
 "since_writetime": 1798365600000000, "types": [],
 "table": "CREATE TABLE ks.t (...) WITH ID = f5b9a8c0-... AND ...;",
 "indexes": ["CREATE INDEX t_v_idx ON ks.t(v);"], "views": [], "tags": {}}
```

We save CQL, and not the binary form that `system.continuous_backup_schemas` has,
because another cluster, maybe of a newer version, will need to read it, and so
may people and other tools. The other backups of Scylla also save CQL. For an
Alternator table with a global secondary index, the object also has:

```json
"alternator_indexes": {
  "AttributeDefinitions": [{"AttributeName": "x", "AttributeType": "S"}, ...],
  "GlobalSecondaryIndexes": [{"IndexName": "by_x",
      "KeySchema": [{"AttributeName": "x", "KeyType": "HASH"}],
      "Projection": {"ProjectionType": "ALL"}}],
  "LocalSecondaryIndexes": [], "VectorIndexes": []}
```

The leader (`db/pitr/history_uploader.hh`) does this every
`continuous_backup_sealing_seconds`. This option is mainly about the data, but
the history should not be much older than the data: what was written to a new
table is useless without its schema. There is no need to do it immediately after
each change, because until the cluster is lost everything is in group0. In each
round, the leader:

1. Does a read barrier, so that it knows all the changes until now. Its copy of
   group0 tells it which keyspaces changed since the previous round, so it reads
   only their rows in `system.continuous_backup_periods`. The
   `last_change_writetime` of each table there tells if the table changed.
2. For each table that changed, writes the definitions that are newer than the
   last version, and only then the new version of its periods. So if a version is
   there, everything until it is there, and older definitions don't need to be
   read or looked for.

Nothing about this is recorded in group0. A new leader takes the latest
`history_until_writetime` of all the nodes, and begins with the tables that
changed after it. Of the keyspaces it compares all the definitions once. The old
leader may still be writing. This does no harm, because both write the same
definitions, and the latest version of the periods wins.

So if nothing changed, a round makes no requests. A change of a table's schema
costs two PUT requests, also if the table has a long history or the cluster has
many tables. The periods of a table are written as a whole, but there are usually
few of them, and those from before the retention period aren't included.

The history is saved only in the current `continuous_backup_location`, with the
periods that are backed up there. What was backed up in an older location was
saved there before the location [was changed](#checks-while-enabled).

`POST /storage_service/continuous_backup/sync` on the leader also starts a round
now. The metrics `scylla_pitr_saved_history_*` show if there is a problem.

Nothing uses this copy yet: restoring the tables of a lost cluster isn't
implemented. Nothing deletes it either, like the rest of the backup.

## Restoring a table

```cql
RESTORE TABLE ks.new FROM TABLE ks.old WITH restore_timestamp = '2026-12-27T10:00:00Z';
RESTORE TABLE ks.new FROM TABLE ks.old USING TIMESTAMP 1798365600000000;
RESTORE TABLE ks.new FROM TABLE ks.old;
```

restores the table `ks.old`, as it was at the given time, into the new table
`ks.new`. The new table has the writes whose write timestamp is at or before
this time. The time can be given in one of two ways:

* `WITH restore_timestamp` has a **date and a time**, with up to 3 digits after
  the second, for example `'2026-12-27T10:00:00.123Z'`. It should always have a
  time zone, such as `Z` (UTC) or `+0200`. Without it, CQL uses the local time
  zone of the node that received the statement, so the restored time may be
  wrong by hours. This is the syntax of Amazon Keyspaces.
* `USING TIMESTAMP` has a write timestamp: a **number of microseconds**, as in
  `INSERT ... USING TIMESTAMP` and as `writetime()` returns. This is an
  extension of Scylla. As in `DELETE ... USING TIMESTAMP`, it says which of the
  existing writes the statement is about. The restored writes keep their
  original timestamps.

**A number of microseconds can't be used in `restore_timestamp`.** No number
can: CQL takes a number that is given as a `timestamp` as milliseconds, not
microseconds, and this would be too easy to confuse.

Without a time, the table is restored to the present: it has everything that was
written before the statement, as far as the clocks of the nodes and the clients
agree. [Below](#how-recent-a-restore-can-be) is what happens to the last writes
if nodes are down or lost.

The statement only starts the restore, and returns nothing, like `CREATE TABLE`.
It is an error if `ks.new` exists, also if it is being restored. So when a
client doesn't know whether the statement succeeded, it can safely send it
again: a table is never restored twice.

The source must have PITR at the requested time. It isn't needed later: it may
have been [dropped](#dropped-tables) since then, or its PITR disabled, also in
the middle of the restore.

The new table can be in another keyspace. If the table uses [user-defined
types](#user-defined-types), they are created there too. The keyspace must
support PITR: for example, it must use tablets. It can have another replication,
also with more replicas than the source had. It must have at least one: a table
can be created in a keyspace with no replicas, but nothing can be written to it.

### Which times a table can be restored to

A table can be restored to any time from when its backup had all its data until
the present:

* A table that had PITR since it was created can be restored to any time since
  then.
* If PITR was enabled later, the table can be restored to any time since its
  first [base](#base-backups). This base is taken immediately, so this is
  usually a few seconds later, or more if the table is large.
* If PITR was disabled, the table can still be restored to any of these times
  until then. If it was then enabled again, it can also be restored to any time
  since the first base after that, but not to a time in between. Alternator
  tables are different: as in DynamoDB, disabling PITR gives up the old backup,
  so only the last time that it was enabled counts.
* A table that was truncated can be restored to a time before the `TRUNCATE` or
  after it. The archived commitlog still has the writes that `TRUNCATE` deleted,
  and nothing in it says that they were deleted, so a restore to a later time
  begins with the next base, which is taken immediately. For a time between the
  `TRUNCATE` and this base, usually less than a second, the restore takes only
  the writes whose timestamp is after the `TRUNCATE` was requested, and there is
  a warning. The result can be different from what the table had only in two
  ways: data with older timestamps that was written to it in this time is
  missing, and writes that were made during the `TRUNCATE` are there even if it
  deleted them.
* The same is true for a table that was created with `WITH id = ...`. Normally
  each new table gets a new unique ID, but this option, which `DESCRIBE ... WITH
  INTERNALS` prints, lets the user choose it, also one that a dropped table had.
  The archived commitlog knows a table only by its ID, so it has the writes of
  the two tables as if they were one.
* If sstables were loaded into a table, by `nodetool refresh`, `nodetool
  restore` or the tablet-aware restore, it can be restored to a time before that
  or after the next base, but not to a time between them. This data isn't
  written to the commitlog, so it is only in the next base. Again, it is taken
  immediately.
* A table that was dropped can be restored to these times until it was dropped.

A restore to any other time is refused, with an error that says which times are
possible. Without a requested time, the latest possible one is used.

A time in the future is refused. But up to 10 seconds ahead of the clock of the
node that gets the request it means the present, because the clock of the client
isn't exact either.

But a restore is refused only when we know that the restored table would not be
like the source was. If there is only a doubt, it isn't refused, because it may
be the only way that the user has to get the data back. Instead, there is a
warning. `RESTORE TABLE` returns it, and it is also in the column `warnings` of
`system.table_restores` and in the log of the leader. There is a warning when:

* The best base that can be used has [writes that are later than the requested
  time](#finding-the-base).
* The requested time is after the table was truncated, or created `WITH id`, and
  there is no base from between the two.
* The schema that the table had at the requested time is [not known any
  more](#which-schema-is-restored).
* PITR was disabled, or sstables were loaded into the table, and there is no
  base yet from after that, and the statement asked for the latest possible
  time. The result has nothing that was written since then.
* Sstables were being loaded into the table at the requested time. Some of
  their data may be missing. If the node that loaded them crashed, it isn't
  known when this ended, so there is such a warning for every later time until
  the next `TRUNCATE` or load, or until PITR is disabled and enabled.
* [A part of the archived commitlog can't be read](#errors-and-leader-changes).
* A node [left the cluster before it uploaded all its
  writes](#which-nodes-a-restore-waits-for).
* The backup of the table seems to begin after the requested time, because [a
  clock was ahead](#a-clock-that-was-ahead).

The backup itself can't show that something is missing from it. So the group0
table `system.continuous_backup_periods` records when each table had PITR. A row
is a period in which every write to the table is backed up:

* `keyspace_name`, `table_name` and `start_writetime`, the primary key: the name
  of the table, and the write timestamp of the group0 command that began the
  period.
* `end_writetime`: the timestamp of the command that ended it, or null.
* `table_id`: which table had this name. If a table is dropped, and another one
  is created with the same name, the backup keeps the data of the two separate,
  by their IDs, so restoring the second doesn't bring back the rows of the
  first.
* `location`: the `continuous_backup_location` that has the backup of this
  period. It can change only when no table has PITR. Then the backup of a
  dropped table remains in the old location, and restoring it is refused, with
  an error that names this location, until the option is set to it again.
  Otherwise, the restore would find nothing, and seem to succeed. For the same
  reason, the location can't change while a table is being restored. The list
  of the tables that can be restored also has those that are in an old
  location.
* `drop_writetime`: in the last period of a table that was dropped, the
  timestamp of the command that dropped it. This is also `end_writetime`, unless
  PITR was disabled before that.
* `starts_empty`: whether the table had no data when the period began.
* `older_writes_until`: if it isn't null, then although the table had no data,
  the archived commitlog may have writes to a table with this ID from before the
  period, because of a `TRUNCATE` or of `WITH id`. The writes until this
  timestamp aren't a part of the period: the time when the `TRUNCATE` was
  requested, or when the table was created.
* `first_base_writetime` and `last_base_writetime`: the times of the first and
  of the last [base](#base-backups) in this period, or null.
* `loading`: whether the period began when sstables began to be loaded into the
  table. It ends when they were loaded.
* `real_start_writetime`: when the period really began, if `start_writetime` is
  wrong because [a clock was ahead](#a-clock-that-was-ahead). Otherwise null.
* `last_change_writetime`: the timestamp of the last command that changed this
  row, except for its `last_base_writetime`, or that changed the schema of the
  table while the period was open.

Every group0 command that changes whether a table has PITR, in any scope, also
changes this table (`db/pitr/backup_period.hh`): `CREATE TABLE`, `ALTER TABLE`,
`ALTER KEYSPACE`, `ALTER CLUSTER`, `UpdateContinuousBackups` and `DROP TABLE`.
When a period ends, its row gets a TTL of the retention period, because after
that the table can't be restored to a time in this period. `TRUNCATE` ends a
period and begins another one when it completes. Loading sstables into the table
does this twice (`sstables_loader::load_and_record()`):
before the load, so that a restore can't silently miss the new data even if the
node crashes in the middle, and after it, because only a base that is taken
after the load has all the new data.

A restore uses only what is from one period. The table can be restored to a time
in the period if the table was empty when the period began, or if the time is
after the first base of the period. If some command changed the setting without
recording it, there would be no such row, and the restore would be refused. So a
mistake there can't become a table that silently lacks data.

Restores read this table, and not [its copy in the object
storage](#saving-the-history-of-the-tables).

### Dropped tables

A table that was dropped while it had PITR can be restored in the same way until
its retention period passes: to any time in the last
`continuous_backup_retention_seconds` before it was dropped. Without a requested
time, the table is restored to its state just before it was dropped. The new
table can have the same name:

```cql
RESTORE TABLE ks.t FROM TABLE ks.t;
```

If its keyspace was dropped too, the keyspace must be created again, or the
table restored into another one. If PITR was disabled before the table was
dropped, the table can be restored to the times before it was disabled, until
the retention period passes since then.

Several tables may have had the same name, one after the other. The requested
time decides which one is restored: the one that existed then. A time between
them, when no table had this name, is refused. Without a time, it is the table
that exists now, or the last one if none exists.

The virtual table `system.restorable_tables` lists the tables that can be
restored, both existing and dropped, and the times that each one can be restored
to. It has a row for each range of times. A table has more than one range if
there are times between them that it can't be restored to. In this example, PITR
was disabled for five days for the table `t`, and the table `old` was dropped:

```cql
SELECT * FROM system.restorable_tables WHERE keyspace_name = 'ks';

 keyspace_name | table_name | table_id | backup_start            | dropped                 | earliest                | latest
---------------+------------+----------+-------------------------+-------------------------+-------------------------+-------------------------
            ks |        old | 0a1b...  | 2026-12-20 08:15:30.124 | 2026-12-27 10:00:00.123 | 2026-12-20 08:15:30.124 | 2026-12-27 10:00:00.122
            ks |          t | 5e6f...  | 2026-12-01 10:05:12.001 |                    null | 2026-12-01 10:05:12.001 | 2026-12-10 09:30:00.455
            ks |          t | 5e6f...  | 2026-12-15 12:00:00.789 |                    null | 2026-12-15 12:00:04.321 | 2026-12-27 11:30:00.456
```

`backup_start` is when the backup that has these times began. In the last row
this is when PITR was enabled again, and `earliest` is the time of the first
base after that.

A table that has PITR but can't be restored yet has null times. Every user can
read this table, so it shows the names of the tables, also of dropped ones, to
users that can't read them. The names of the existing tables are visible to
everyone anyway, in `system_schema.tables`.

### Which schema is restored

The new table gets the schema that the source had at the requested time: its
columns, with the data that they had then, and its options. So a column that was
dropped later is restored, and one that was added later isn't there. (An
[Alternator table](#restoring-an-alternator-table) is different.)

For this, the group0 table `system.continuous_backup_schemas` has the old
schemas (`db/pitr/schema_history.hh`). Each group0 command that changes the
schema of a table with PITR, or drops the table, also writes a row with the
schema from before the command, together with the definitions of the table's
views and the replication of its keyspace. The primary key of the row is the
name of the table and the timestamp of the command. So the schema at some time
is in the first row after this time, and if there is no such row, it is the
current schema of the table. The row is also kept for the retention period. If
PITR is disabled, this continues for as long as the table can be restored to a
time before that.

A restore isn't limited to the retention period, if the backup still has older
data. But then the schema of that time may be forgotten. In this case the new
table gets the next schema that is known, and there is a warning.

### User-defined types

A table that uses user-defined types needs them also in the keyspace of the new
table. The row in `system.continuous_backup_schemas` has the names of these
types and their fields, also of types that are used only inside other types. For
each of them, in the keyspace of the new table:

* If there is no type with this name, the restore creates it, in the same group0
  command that creates the table. This happens when restoring into another
  keyspace, or if the type was dropped since the requested time.
* If there is, and it begins with the same types of fields in the same order, the
  new table uses it. This is the case if nothing changed, or if `ALTER TYPE`
  added fields or renamed them. If a field has another name there is a warning,
  because this could also be another type that only looks the same. But a type
  in the partition key can't have more fields (`ALTER TYPE` also refuses to add
  them): a key without the new fields and the same key with nulls in them are
  different keys, so the restored rows couldn't be found by their key.
* Otherwise, the restore is refused. The values couldn't be read, and would
  silently be missing from the new table. The user can restore the table into
  another keyspace, or [choose another name](#choosing-names) for the type.

`ALTER TYPE` also changes the tables that use the type, so it also saves their
old schemas, with the old type.

In the backup, the full name of each user-defined type has the keyspace of the
source. So the code that reads it ignores this keyspace
(`with_user_types_in_keyspace()`). This is done for every sstable, not only for
PITR.

### Secondary indexes and materialized views

The new table also gets the secondary indexes and the materialized views that
the source had at the requested time. (Again, an [Alternator
table](#restoring-an-alternator-table) is different.) Creating, altering or
dropping any of them doesn't always change the schema of the table itself, but
it also saves a row in `system.continuous_backup_schemas`.

The data of the views, including those of the indexes, isn't in the backup. They
are created only after the data of the table was restored and repaired, and are
then built like any new view. If they existed earlier, each restored write would
also update them, which is slower: it needs to read the previous value of the
row, and the writes aren't restored in order, so a view row could be written and
deleted many times. Until then, the indexes and the names of the views are in
the value of the tag `system:restoring`, and the definitions of the views are in
the column `views` of `system.table_restores`. They can be too large for the
tag: a group0 command that creates views has for each of them a copy of the
schema of the table, including its tags. If the leader changes while they are
being built, the new leader sees that the views exist, so it doesn't restore the
data again.

The restore ends when the views are built on all the nodes. So if there are any,
a node that is down delays the end until it is up or removed, and a node that is
joining the cluster delays it until it has joined. Until the end, users can't
read, alter or drop the views, and `DROP TABLE` of the new table drops them too.
An index that has no view, which is an index for vector search or full-text
search, is created only at the end.

The names of all the tables, views and indexes in a keyspace are different, so
the restored ones may need new names:

* An index whose name is the default one, such as `old_v_idx` for an index on the
  column `v` of the table `old`, gets the default name for the new table,
  `new_v_idx`. An index with any other name keeps it. If the name is taken, a
  number is added to it. If this isn't a default name, there is also a warning.
  These are the rules of Cassandra's `CREATE TABLE ... LIKE ... WITH INDEXES`.
* A materialized view always keeps its name, because the users read it by this
  name. If the name is taken, also by another restore that didn't create its
  views yet, the restore is refused, and the user can restore the table into
  another keyspace, or [choose another name](#choosing-names) for the view. This
  always happens if the view still exists and the table is restored into its own
  keyspace.

The restore is also refused if the keyspace of the new table can't have views,
for example because its replication factor isn't the number of racks
(`validate_view_keyspace()`, the same check as in `CREATE MATERIALIZED VIEW`).
Here too, the user can restore the table into another keyspace, or without its
views and indexes.

If a materialized view calls a user-defined function in its `WHERE`, and this
function doesn't exist any more, the restore is refused too: functions aren't in
the backup, and without this function the view could never be built.

If the name of a view was free when the restore started, and it is taken when the
view should be created, the restore continues without this view, with a warning.
The data was already restored, so this is better than to drop it.

### Choosing names

With the options `views`, `indexes` and `types` of `RESTORE TABLE`, the user can
give other names to the views, indexes and types of the new table. Each option
is a map from the old name to the new one, or to `null` to not restore it (a
type is always needed, so it can't be `null`). The key `'*'` is for all those
that are not in the map, a `*` in a new name stands for the old name, and `null`
instead of a map is the same as `{'*': null}`:

```
RESTORE TABLE ks.new FROM TABLE ks.old
    WITH views = {'by_name': 'new_by_name', '*': null}
    AND indexes = null
    AND types = {'address': 'old_address'};
```

An old name that the table didn't have at the requested time is an error, and
not ignored, because it is probably a mistake. A new name that is taken is an
error too, also for an index, which without a choice would get a number. (If it
gets taken only during the restore, this is handled as without a choice: a view
isn't created, an index gets a number, and there is a warning.)

The names matter only when the restore starts: all that is saved for its
continuation already has the new names. A table's old schema has the names of
the types that it uses, so to read it, each of these names is an alias of the
type with the new name (`user_types_metadata::add_alias()`). The backup also has
the old names of the types, but they don't matter when it is read, only the
types of the fields.

The REST API doesn't have these options. In Alternator,
`GlobalSecondaryIndexOverride` and `LocalSecondaryIndexOverride` [do the same
for indexes](#restoring-an-alternator-table), as in DynamoDB.

### How recent a restore can be

While the nodes are up, a table can be restored to the present. The writes of
the last seconds are usually not in the backup yet, only in the commitlogs of
the nodes, so a restore begins by asking all the nodes to upload them, and waits
until they do.

A node that is down can't do this. This doesn't matter when restoring to a time
that is early enough: for example, if the node went down 5 minutes ago, it
normally uploaded long ago what it received an hour ago. But if it went down
before it uploaded all its writes until the requested time, the restore waits
for it, and the status stays `RESTORING`. Otherwise the new table could silently
lack writes, for example those with `CL=ONE` that no other node received. The
restore can't know whether there are such writes.

The restore continues when the node is up again. If the node will never be up,
it should be removed from the cluster. Then the restore [doesn't wait for
it](#which-nodes-a-restore-waits-for), and what it didn't upload is missing from
the new table, unless another replica received it too. So losing one node
usually loses nothing: for example, a write with `CL=QUORUM` and RF=3 is in the
commitlogs of at least two nodes. But if all the replicas are lost, and in
particular if the whole cluster is, nobody can upload the last writes, and the
backup has only what was already uploaded. (Restoring the backup of a lost
cluster is [not implemented yet](#not-implemented-yet).)

So how often the nodes upload doesn't limit the times that can be given to
`RESTORE TABLE`. It decides how many of the last writes are lost in such a
disaster, which is called the recovery point objective (RPO) of a backup. With
the default `continuous_backup_sealing_seconds` these are normally the writes of
the last two minutes or so. The goal is that they are never more than the last 5
minutes. If the object storage is unreachable, the backup falls further behind,
until it is reachable again; `scylla_pitr_lag_seconds` shows by how much.

DynamoDB is different: it never restores the last minutes. According to its
documentation, the latest time that it accepts is "typically" 5 minutes in the
past. When we tried it (in December 2026, with a small idle table),
`LatestRestorableDateTime` was always exactly 5 minutes before the request, to
the millisecond. The exception is the first 5 minutes after PITR is enabled,
when it is the time when it was enabled, the same as
`EarliestRestorableDateTime`.

### How exact a restore is

* Each write is restored whole, or not at all. A batch is several writes, one
  for each partition, and like in the original table they are not isolated from
  each other. But by default they have the same timestamp, so all or none of
  them are restored, unless the batch was still in progress when the restore
  started.
* A write that ended successfully before `RESTORE TABLE` was sent, and isn't
  newer than the requested time, is always restored. A write that is still in
  progress then may be restored or not.
* The time is compared to write timestamps, which come from the clocks of
  different nodes or clients. So for writes to different partitions, "before"
  and "after" are only as exact as these clocks are synchronized. For example,
  if a client wrote X, and then Y through a node whose clock is behind, a
  restore may have Y without X.

### Write timestamps must be real times

A restore decides which writes were made until the given time only by their
write timestamps. So PITR needs these to be the times when the writes were
really made, and the clocks of the nodes and of the clients to be synchronized.
This is so by default, when the driver or Scylla chooses the timestamp. But an
application that writes with `USING TIMESTAMP` can choose any other number, and
then the restored table may not be what the table was at that time:

* A write with an earlier timestamp is restored as if it was made at that time.
  For example, a `DELETE` that was sent by mistake today, with a timestamp of
  yesterday, can't be undone by restoring to a time before it was sent today. It
  can be undone only by restoring to a time before its timestamp.
* A write with a timestamp in the future is missing from a table that is
  restored to an earlier time than that, although reads of the original table
  already returned it.
* If the timestamps aren't times at all, for example if they are version numbers
  1, 2, 3 and so on, the table can't be restored to an earlier state. All its
  writes seem to be older than any real time, so all are restored.

It doesn't help to give such a version number in the `USING TIMESTAMP` of
`RESTORE TABLE`. Finding the writes isn't the problem: the index of each archive
object has the range of write timestamps of each table, so a restore can find
the writes until any number, no matter when they were made. The problem is that
a backup can't keep every write forever. In the end it must rely on snapshots of
the table, and delete old archive objects (both are not implemented yet), and a
snapshot has only the newest value of each cell. With real times, a snapshot
that was taken before the given time, and the writes that were archived since
then, are all that is needed. With version numbers there may be no such
snapshot: one that was taken when some row was at version 1000 no longer has
version 5 of this row, even if another row is still at version 3.

We decided to assume that this doesn't happen, and not to try to handle it,
because Scylla has no other record of when a write was made. A write that was
back-dated looks exactly like a write that was made at that time but reached the
replica late, for example by a hint. The time when a replica received the write
could be archived too, but it can't tell the two apart. If a restore ignored
writes that were received after the given time, it could lose good data: for
example, when the only replica that received a write in time was lost before it
uploaded it, and only the late copy from a hint remains.

Repair also brings old data to a replica late, but it isn't a problem:

* Repair doesn't change the write timestamps, so the data still has the times
  when it was really written.
* Repair writes sstables, and not to the commitlog, so what it brings isn't in
  the archive of the replica that was repaired. It doesn't need to be: a restore
  uses the archives of all the replicas, and the write is in the archive of a
  replica that received it when it was written.
* Hints and read repair do write to the commitlog, so the archives can have the
  same write more than once, also in objects that were uploaded much later. All
  the copies have the same timestamp, so a restore treats them in the same way,
  and restoring a write twice has no effect.

### A clock that was ahead

Suppose that the clock of a node was an hour ahead for some time, and then was
corrected. Users' writes now have the right timestamps again. But the timestamps
of group0 commands never go back, so for the next hour each new one is only a
microsecond after the previous one, and is in the future. So the `CREATE TABLE`
of a new table with PITR has a later timestamp than the writes to this table, and
the backup period of the table seems to begin in the future. The same happens if
PITR was enabled, or the table was truncated, before the clock was corrected.

The writes in the backup are still right, so the table can be restored also to a
time before the `start_writetime` of the period, with a warning. For this, the
row of the period has another time, `real_start_writetime`:

* If the timestamp of the command that begins the period is more than a minute
  ahead of the clock of the node that runs it, this is the time by this clock.
  A smaller difference is ignored, because the clock that is wrong may be this
  one: if it is behind, a restore to a time just before a `TRUNCATE` would get
  the new period, which is empty.
* If the clock was corrected later, the group0 leader notices that the start of
  the period is in the future, and this is the time when it noticed. It checks
  this every 10 seconds (`base_scheduler::correct_starts()`).

If the table was truncated, or dropped and created again, the previous period
ends when the next one really began, so a restore to a time after that has only
the new data.

Writes that got their timestamps from the wrong clock remain in the future, like
any [write with a wrong timestamp](#write-timestamps-must-be-real-times), and a
restore to an earlier time doesn't have them.

### The state of a restore

The table `system.table_restores` has one row for each restored table:

```cql
SELECT status, error, warnings FROM system.table_restores WHERE keyspace_name = 'ks' AND table_name = 'new';
```

A restore that began should give the user as much of the data as it can. So what
happens when there is a problem depends on whether waiting can solve it:

* If it can, for example if a node is down or the object storage or a key server
  can't be reached, the restore tries again until it succeeds, without a time
  limit. Meanwhile `error` says what it is waiting for. This is temporary: it is
  cleared when the restore continues.
* If it can't, for example if an archive object is damaged, or was written by a
  newer version of Scylla in a format that this version doesn't know, the
  restore skips what it can't read, continues, and adds a line to `warnings`. If
  it is the base that is damaged, the restore uses [an earlier
  one](#if-the-base-cant-be-loaded), which is also a warning. This is permanent:
  warnings are never removed, also not when `error` is cleared, and they are
  still there when the restore is `DONE`.
* If only an administrator may solve it, for example if a key or a file of the
  only base is missing, the restore first waits for 10 minutes, and `error` says
  why. Then it continues without this data, and adds a warning.

So no problem ends a restore that began without giving the user a table.

The values of `status` are:

* `RESTORING`: the table exists, but can't be used yet. If `error` isn't null,
  the restore is stuck now, for example because a node is down, and this is the
  reason:

  ```
  Waiting since 2027-01-01T14:20:03Z, still trying: node 6f1c... did not upload
  its last writes, probably because it is down. The restore will continue when
  this node is up, removed from the cluster, or excluded
  ```

  This is cleared when the restore continues, after about 10 seconds: it is done
  in the same group0 command that saves the progress. It is written only after
  two failures in a row, because usually the next attempt succeeds, and isn't
  written again as long as the reason is the same.

  Some steps don't fail when a node is down, but wait for it: the load of the
  base, the repair, and the build of the indexes and views. So during these
  steps the leader counts what is left to do (tablets, or parts of the views),
  and if this number doesn't change for a minute while any node is down, `error`
  says so:

  ```
  Waiting since 2027-01-01T14:20:03Z, still trying: to repair the restored
  table. It may be waiting for the nodes that are down: 6f1c.... Then it will
  continue when they are up, removed from the cluster, or excluded
  ```

  It says "may", because the leader doesn't know what these steps wait for. If
  all the nodes are up, this takes 10 minutes, because then the step is probably
  only slow, for example with very large tablets.
* `DONE`: the table is ready.
* `ABORTED`: a user aborted the restore, so there is no such table.

Problems that are known when the restore begins, such as a time that there is no
backup of, are an error of the statement itself, and then there is no row.

The column `warnings` says [what may be wrong with the restored
data](#which-times-a-table-can-be-restored-to), one problem in each line. It is
null if we know of nothing. It has up to 20 lines, and the log of the leader has
all of them. The column `snapshot_name` has the name of the base
that the restore begins with, or null if it doesn't need any. It changes if [the
base can't be loaded](#if-the-base-cant-be-loaded).

The column `restore_writetime` has the time that was chosen, also if the
statement didn't have it. It is a write timestamp, in microseconds, so it is
exact, and can be used in `USING TIMESTAMP`. To see it as a date, remove its
last 6 digits and use `date`, for example `date -d @1798365600`.

The row is deleted 7 days after the restore ended, or replaced by the next
restore into a table with this name. Every user can read
`system.table_restores`, including the errors and warnings of the restores of
other users, as every user can see the names of all the tables in
`system_schema.tables`. This table is specific to Scylla. Amazon Keyspaces
shows the status of a restored table in `system_schema_mcs.tables`, which Scylla
doesn't have. Restores of snapshots into existing tables, such as
`nodetool restore`, are not listed in `system.table_restores`.

To abort a restore, drop its table with `DROP TABLE ks.new`. This needs only the
usual permission to drop the table. Dropping its keyspace also aborts the
restore. The status changes to `ABORTED` shortly after that.

A restore is also a task of the module `table_restore` in the
[task manager](task_manager.md), on every node. The id of the task is the
`table_id` in `system.table_restores`. The restore can be waited for there.
Aborting the task also drops the table, and sets the status to `ABORTED`. The
task manager has no such state, so it shows an aborted restore as failed.

When a restore is aborted, its table is dropped, because a table with only a
part of its data could be mistaken for a complete one. No snapshot of it is
taken, even if `auto_snapshot` is enabled. Errors don't end a restore: it is
tried again until it succeeds or is aborted.

### A table that is being restored

The new table is created when the restore starts, but until it ends CQL
statements can't read, write or change it: they fail with an error that says
that the table is being restored. [Alternator
requests](#restoring-an-alternator-table) can't use it either. This prevents
reading partial data, and mixing new writes with the restored ones. The table
can be described and dropped, also together with its keyspace, and permissions
on it can be granted.

This doesn't protect from administrative operations that aren't CQL. For
example, `nodetool refresh` can still add data to the table.

Such a table has the internal tag `system:restoring` in its schema.
`validation::validate_column_family()` checks it when a statement is prepared,
so executing a prepared statement has no additional cost. There can be no
statement that was prepared earlier, because preparing it failed, and statements
that were prepared for an older table with the same name were invalidated when
that table was dropped. The exception is `TRUNCATE`, which isn't invalidated, so
it also checks the tag when it is executed. At the end of the restore, a schema
change removes the tag.

The value of the tag is a JSON object with the options that the table gets when
the restore ends: the `tombstone_gc` of the source, its [indexes and
views](#secondary-indexes-and-materialized-views), and also its tablet options if
the restore began by [loading a base](#loading-the-base). They are kept there and
not read from the source at that time, because the source may be altered or
dropped before that.

The new table has [the source's schema](#which-schema-is-restored), except for
these:

* It has no CDC, even if the source has. This is also what DynamoDB (for its
  streams) and Amazon Keyspaces do. CDC can be enabled after the restore. (But an
  Alternator table with a vector index gets the CDC log that the index needs.)
* PITR isn't enabled for it, as in DynamoDB, and unlike in Amazon Keyspaces. If
  PITR is enabled for its keyspace or for the cluster, it applies to this table
  too, except in Alternator.
* Other [cluster configuration options](cluster_config.md) that were set for the
  source table itself, such as `auto_repair_enabled`, are not copied either.
  They are not a part of the backup, so they need to be set again on the new
  table. Options of its keyspace and of the cluster apply to it as usual.
* Tags, other than the one that marks a TTL column, are not copied.
* While it is being restored, `tombstone_gc` is `disabled`. The writes will not
  be restored in the order of their timestamps, so a tombstone that is purged
  too early could let older data that it deletes come back to life. At the end
  of the restore it gets the source's `tombstone_gc`.

### Expiration during a restore

The two kinds of TTL behave differently while a table is being restored:

* Per-row TTL, where a column has the expiration time of the row, is paused.
  The background scan that deletes expired rows skips the table until the
  restore ends. The writes are not restored in order, so a row may seem to have
  expired only because a newer write, which sets a later expiration time, wasn't
  restored yet. The scan would delete the row with the current time as the
  deletion's timestamp, and this would also delete the newer write when it is
  restored, because it keeps its original, older, timestamp.
* The TTL of a cell (`USING TTL` and `default_time_to_live`) isn't paused, and
  doesn't need to be. The expiration time is a part of the cell, and an expired
  cell is like a tombstone with the cell's own timestamp. So a newer write wins,
  also if it is restored later. As for other tombstones, `tombstone_gc` being
  `disabled` prevents purging the expired cell before older data that it
  overwrites is restored.

### Data with an expiration time

A restore doesn't change expiration times. So data that existed at the given
time, but whose expiration time has passed since then, is lost:

* A value that was written with `USING TTL`, or in a table that has a
  `default_time_to_live`, can't be read after its expiration time. Currently
  there is no way to restore it.
* In a table with a TTL column, the expired rows are deleted after the restore
  ends, as in any such table. DynamoDB doesn't restore the TTL setting, so there
  they remain until the user enables TTL on the new table.

For example, if everything in a table expires after a day, restoring it to its
state of two days ago gives an empty table.

### How a restore runs

The state of the restores is in group0, so a restore continues when any node
crashes:

* `RESTORE TABLE` commits one group0 command, which creates the table and its
  row in `system.table_restores`. After this, the node that received the
  statement has no special role.
* The group0 leader runs the restore (`db::pitr::restorer`). If the leader
  changes, the old one stops, and the new one finds the row and starts the
  restore again.
* If the table is dropped and then the same name is restored again, the second
  restore replaces the row of the first. The leader may not have stopped running
  the first restore yet. So before it changes the row, it checks that the row
  still has the `table_id` of the restore that it runs. Otherwise the first
  restore, whose table was dropped, would set the status of the second one to
  `ABORTED`.
* How the data itself is restored is described
  [below](#how-the-data-is-restored).
* After all the data was restored, the [indexes and
  views](#secondary-indexes-and-materialized-views) are created and built. Then
  one group0 command makes the table an ordinary one. When all the live nodes
  have applied it, another command sets the status to `DONE`. So a user who sees
  `DONE` can use the table immediately, on any of these nodes. A node that was
  down gets both changes when it starts, because it catches up with group0
  before it serves requests. There are two exceptions, in which a node may
  refuse statements that use the table until it catches up, as after any schema
  change: a node that started when group0 had no quorum, and a running node that
  didn't answer the leader for a minute. If the leader changes between the two
  commands, the new one only sends the second.
* If a user dropped the table, the leader notices this and sets the status to
  `ABORTED`. Aborting the task, from any node, does both in one group0
  command.
* These commands do nothing if the restore already ended, for example because it
  was aborted at the same time. Aborting does nothing after the table was made
  an ordinary one, because users may have written to it.

### How the data is restored

A restore has two parts. If there is a [base](#base-backups) from before the
requested time, the restore begins by loading its sstables into the new table.
Then it reads what the archived commitlog has after the base, and writes it
again to the new table with the original write timestamps. If the source was
empty when its backup began, and the requested time is before the first base,
the archived commitlog has everything, and no base is needed.

The restore doesn't use the source table, only its name and its `table_id`.

#### Finding the base

`db::pitr::plan_restore()` chooses the base when the restore starts. It is the
latest base:

* Whose `cut_time` is not after the requested time. A later base may be missing
  data that was deleted between this time and the base.
* Whose `max_write_timestamp` is also not after the requested time. Loading a
  base can't leave out some of its writes.
* That was taken in the same backup period as the requested time.

If a client writes with a timestamp in the future, or the clock of some node was
ahead, all the later bases have this write, and restores to an earlier time than
its timestamp should not use them. So they use an older base, and have to replay
more of the commitlog. If every base in the period has such writes, and the
table wasn't empty when the period began, the latest base is used and [there is
a warning](#which-times-a-table-can-be-restored-to). The new table then has
these later writes, and may be missing data that they replaced or deleted. If
the table was empty when the period began, no base is used, because the archived
commitlog has everything.

This doesn't use any table of the cluster: it lists the names of the bases in
the object storage, which begin with the time when they were taken, and reads
the manifests of the last ones before the requested time. The object storage
can't list names backwards, so the list begins two hours before this time. If no
base there is good, it begins 48 hours before it, and then at the beginning of
the backup period. A base whose manifest is damaged is ignored. The object
storage may be slow, so this is done before the statement takes a group0
guard: nothing else can change group0 while there is one. Then
`db::pitr::start_restore()`, which has a guard, checks that nothing changed
meanwhile.

#### Loading the base

The sstables of the base are not written again row by row. Each replica of the
new table downloads whole sstables and adds them to the table as they are
(`db/pitr/base_loader.hh`). This is the [tablet-aware
restore](object_storage.md) of cluster backups, and it is a topology operation,
so the restore continues also if the topology coordinator changes. It works only
if each sstable belongs to one tablet, and no tablet moves, splits or merges in
the middle. So:

* The new table is created with the number of tablets that the base has, and
  with tablet options that don't let this number change. When the restore ends,
  the table gets the tablet options of the source, and then the number of
  tablets can change as usual. The [mark](#a-table-that-is-being-restored) keeps
  these options until then.
* While the sstables are being downloaded, the topology coordinator doesn't move
  the tablets of this table. Other topology operations of the whole cluster,
  such as TRUNCATE and cluster snapshots, wait until the download ends.

Each replica gets the sstables that a replica in its rack had. If the source was
replicated to a rack where the new table has no replica, because the replication
or the racks changed, another replica gets the sstables of that rack too. The
racks are compared by their names and those of their datacenters. So everything
in the base is in at least one replica. All the replicas must be up for this.
The restore waits for a node that is down until it is up, or until its replicas
are moved because it was removed or marked as permanently down.

The table isn't repaired yet. The [repair at the end](#the-repair-at-the-end)
is of the base and of what was replayed after it, together. Another repair here
would save nothing, because the replicas would need to compare the same data.

A node remembers in `system_distributed.snapshot_sstables` what it downloaded.
So if the leader or the coordinator changes, or a node restarts, only the rest
is downloaded. If the previous leader [saved](#errors-and-leader-changes) that
the base was loaded, a new leader doesn't load it again. Otherwise it asks to
load the base, and usually finds that everything was already downloaded. But if
a tablet of the new table moved to another node meanwhile, the whole base is
downloaded again.

Before the repair ends, one node may have the only copy of some of the data. So
if any node left the cluster before that, or was marked as permanently down, the
base is loaded again. This should be rare. It is also usually not a loss of
data, but we can't know: if all the replicas of the source had the same data, so
do those of the new table.

#### If the base can't be loaded

If a part of the base is missing or damaged, the restore continues with an
earlier base. This takes longer, because more of the commitlog is replayed, but
the result is the same, so there is no reason to give up. The restore has a
warning that says what is wrong, because other restores will have the same
problem:

```
the snapshot continuous_backup-20261231T130013.482Z-5f0c93e1 can't be used,
because 1 of its 212 sstables are missing or damaged, for example 3f1b...
Restoring from the snapshot continuous_backup-20261231T123011.907Z-91ab22d0
instead, which takes longer but restores the same data
```

The leader decides this as follows (`restorer::load_base()`):

* If the manifest is missing or damaged, the base can't be used. This is rare,
  because a base with such a manifest isn't chosen when the restore begins.
* If loading the sstables failed, the leader checks if all the files of those
  that were not loaded exist. If some don't, the base can't be used.
* Otherwise, the reason may be temporary, for example a node, the object storage
  or a key server that is down, so the leader tries again. Only if this fails
  for 10 minutes, although all the nodes are up and the object storage can be
  reached, the leader tries to load each of the remaining sstables alone. Those
  that no replica can load are considered damaged. This also happens if they are
  encrypted with a key that was lost. If the server of their keys can't be
  reached now, the leader continues to wait for it, because it can't know if the
  keys still exist. But it can't tell damaged sstables from some other problems
  that are only very long, such as disks that are full. Then the restore
  continues with an earlier base although it didn't have to, and may be much
  slower. It is still correct. Only if there is no earlier base can some of the
  data be missing, as explained below, and then there is a warning.
  The restore doesn't return to the later base when the problem is solved. A
  user who knows that there was such a problem, and that it is over, can drop
  the new table and restore again: a new restore begins with the latest base,
  and doesn't remember which ones an earlier restore couldn't load.

One kind of damage isn't noticed: if an sstable's data file (`-Data.db`) is
complete but its contents are wrong. An sstable has a checksum of its data file
(`-Digest.crc32`), but the existing code that downloads sstables doesn't compare
it, so the restore succeeds. Later, reading the damaged part of the new table
fails if the table is compressed, as it is by default. If it isn't compressed,
such a read may return wrong data. This is so also when a user restores a
cluster backup. The object storage checks what it stores with its own checksums,
so this should be very rare. But they can't find damage that happened before the
upload, for example on the disk of the node.

An sstable that wasn't compacted for a long time is a part of many bases. So the
leader looks for the latest base that has none of the bad sstables, with a
binary search: if a base doesn't have an sstable, usually the earlier ones don't
have it either. A base with fewer tablets than the new table already has can't
be used.

If there is no such base, but the table was empty when the backup period began,
the archived commitlog has everything, and the restore continues without a base.

If this isn't so either, some of the data is lost, unless an administrator can
bring the files back. So the restore tries again for 10 minutes since the first
failure, and `error` says what is wrong. Then it continues with what it has, and
adds a warning:

* If some of the base's sstables are bad, it uses the base without them. An
  sstable is left out only if two checks, at least a minute apart, failed to
  load it, and the warning includes the error of the last one. What is after the
  base is replayed as usual, so what is missing is only what was written before
  the base and is only in these sstables. Usually each of the replicas had its
  own sstables, so the same data may also be in another one.
* If the manifest is bad, there is no base, and the restore has only what the
  archived commitlog has: what was written since the backup was enabled, and
  usually also the last writes before that.

If the leader changes before the load ends, the 10 minutes begin again.

The sstables that were already loaded from the first base stay in the new table.
They have only writes that the restored table should have. Those that the
earlier base has too are not downloaded again. The change is one group0 command,
which also deletes the saved [progress](#errors-and-leader-changes), because it
is relative to the base.

#### Replaying the commitlog

`db::pitr::replayer` reads the archived commitlog. For each node that wrote to
it, it begins from the `first_object` that the base's
[manifest](#what-the-manifest-has) has for this node, and skips the writes
before the position of the shard that wrote them.

1. The leader asks every live node to upload what it wrote until now, as
   [above](#uploading-now). If a node that was down comes back before the end,
   the leader asks it too, and what it uploaded is also replayed.
2. It lists the archive, to find which nodes ever wrote to it. These may be
   nodes that no longer exist.
3. It divides the work between all the shards of all the live nodes. The objects
   of each node are divided by their number to up to 32 parts, so that all the
   shards have something to do. A piece of work, one RPC request, is to replay
   one part, from a given object. The work is done in rounds of 5 minutes: when
   the round ends, the request returns the object that it reached, and any shard
   can continue from there. If it ends earlier, the shard gets another one. A
   shard prefers the archives that its own node wrote, and then those of nodes
   in its rack.
4. For each object that may have older writes than the given time, a shard takes
   only the source table's part,
   [trims](#reading-the-writes-until-a-point-in-time) the writes, and sends them
   in batches of about 1 MB, [each write to only one
   replica](#one-replica-for-each-write). It runs in the streaming scheduling
   group, but if the replica is another node, that node handles the writes in
   the main group. A shard reads up to 8 small objects at a time and has one
   batch of each in progress, which limits the memory it needs. A write larger
   than 256 KB is split between rows, to avoid reactor stalls. Its atomicity
   isn't needed, because nobody can read the table yet.
5. All the live nodes flush the new table, and the leader [saves the
   progress](#errors-and-leader-changes). In a long restore this is also done
   after every round, while the next one runs.
6. The leader [repairs the new table](#the-repair-at-the-end), so that all the
   replicas have all the data.

The work is sent and answered by RPC, and not through group0, which would be
slow with many shards: every command would be written by a majority of the
voters and applied by all the nodes. The only thing that the replay writes to
group0 is the progress, one command every 5 minutes for all the shards together,
regardless of the number of shards or the amount of data. The repair writes to
group0 for each tablet, like any repair of a table with tablets.

#### One replica for each write

The archives already have each write once for every replica that received it.
Writing each of these copies to all the replicas again would write everything
nine times if there are three replicas. So everything in the archive of one node
is written to only one replica, preferably the one in the rack where this node
is, or was. This replica gets what a replica of the source table in this rack
had. If all the writes had reached all the replicas of the source, the new
replicas are already the same, and the repair only needs to verify this. The
writes usually don't leave the rack.

This is only an optimization, and the restore doesn't assume that the racks are
still the same. If the tablet has no live replica in this rack, for example
because the new table's keyspace has other racks, or if there are several, the
replica is chosen by the ID of the node that wrote the archive. The restored
data is the same whichever replica is chosen, because of the repair. But then
several copies of a write may go to the same replica, so the repair has more
data to copy.

Until the repair, there may be only one copy of a write that reached only one
replica of the source. So the leader must notice if a node lost writes. It
remembers the gossip generation of each live node, which changes when the node
restarts. Every 5 minutes, and at the end of the replay, it asks all of them to
flush the new table, and each answers with its current generation. If a node
restarted, everything since the previous flush is replayed again. The leader
checks this every second, and then doesn't wait for the end of the round: it
asks all the nodes to stop the requests that are running. If a node was
up during the replay and is now down, everything since the beginning is replayed
again, because this node may have the only copy of older writes too. Writing the
same write again has no effect.

It isn't enough to replay only what was sent to that node. Tablets may have
moved during the restore, and taken with them writes that were sent to other
nodes. So in the worst case a node that goes down, and doesn't come back soon,
doubles the time of the restore.

Nodes don't always agree on which nodes are alive. So the leader sends with each
request the nodes that may be written to: those whose generation it already
knows. Otherwise a node that only the leader sees as down could get writes, and
the leader would later ignore it, thinking that it has none.

A change of the replication of the keyspace (`ALTER KEYSPACE`) may remove a
replica without copying its data to the others. So it is refused while a table
of the keyspace is being restored, and `RESTORE TABLE` is refused during such a
change.

#### No commitlog for the restored data

The restored writes are not written to the commitlog of the new table. They can
always be read again from the archive, so writing them twice to the local disk
would be a waste. And if the new table has PITR too, because of its keyspace or
the cluster, they would also be uploaded again.

What makes this safe is that the nodes flush the new table before the restore
ends, and that if a node restarted before that, everything is replayed again, as
explained above. The writes of the repair are never in the commitlog, in any
table.

A replica decides this for each write (`table::needs_commitlog()`): a write is
not logged if the table is marked as being restored, and the write was sent with
this same version of the schema. When the restore ends, the mark is removed, and
this changes the schema. So a user's write is always logged, even if it reaches
a replica that doesn't know yet that the restore ended.

#### The repair at the end

The leader asks for a repair of all the tablets of the new table, like
`nodetool cluster repair` does. The request is one group0 command. The topology
coordinator then repairs the tablets, with a limited number at a time on each
shard, and tries again if one fails. If the leader changes, the new one waits for
the same repair.

If a node is down, waiting for it isn't always necessary. Then only the live
replicas are repaired, and the restore ends. As after any write while a node is
down, the replica that is down gets the data when the user repairs the table
later. The conditions are:

* No base was loaded. All the replicas downloaded a part of the base, so the one
  that is down may have the only copy of some of it.
* The live replicas of each tablet are a quorum in every datacenter. So reads
  with `CL=QUORUM` or `LOCAL_QUORUM` see all the data.
* The replica that is down doesn't have the only copy of any write: its node was
  down since the replay began. If the node was up in the meantime, even for a
  short time, a tablet may have moved to it. Then everything is replayed again,
  without this node, as explained above.
* A deleted value can't come back to life. The replica that is down may have an
  old value but not its tombstone, so no other replica may purge this tombstone
  before the repair. With `tombstone_gc` in mode `repair`, the default, nothing
  is purged before a repair of all the replicas. In mode `timeout`, a restored
  tombstone may be purged immediately, because it has its original, old, time.
  So if the source has the mode `timeout` or `immediate`, the restore waits for
  all the replicas. It also waits if somebody already repaired the new table
  before all its data was written, because this allows purging the tombstones.

The repair waits if a node went down while any tablet, also of another table,
was moving. In this case Scylla can't do anything with tablets until the node is
up, or is removed.

Automatic repair doesn't repair a table while it is being restored.

#### Which objects to read

Each node uploads at least one object every two minutes, so there may be very
many of them: a cluster with 100 nodes has 2.5 million objects from 35 days, or
more if it is busy. A restore shouldn't open or even list all of them:

* To find the nodes that wrote to the archive, the leader lists only the names
  of the "directories": one LIST request for each node.
* The names of the objects begin with their number. So a list of what a node
  wrote can start from the base. With the default interval between bases, 30
  minutes, the base and the requested time are about 15 objects apart in a
  cluster with few writes. Each of the parts of a node's archive is listed
  separately, which repeats these LIST requests.
* The list ends with the first object whose number is more than 10 minutes after
  the requested time, so a restore to an old time doesn't list everything that
  was written since then. Older writes that were archived later are in the [late
  objects](#objects), which are listed separately.
* The names also have the minimum write timestamp. So an object that has only
  later writes isn't read.
* An object of up to 1 MB is read with one GET request. Up to 8 such objects are
  read in parallel, because most of the time is waiting for the object storage.
  Of a larger object, only the footer and the table's sections are read. If the
  table's sections are larger than 1 MB, a shard reads only one such object at a
  time.

#### Errors and leader changes

If something fails, the leader tries again, after a delay that grows up to 30
seconds, and continues from where it was. If an archive object is damaged (for
example, a checksum is wrong) or missing, it is read once more, and then skipped
with a [warning](#which-times-a-table-can-be-restored-to), which is also in the
leader's log. If only its download was cut, it isn't skipped but downloaded
again. The other replicas usually have the same writes in their own archives.

An encrypted section whose key a node can't use, because the key is missing,
isn't the right one, or the key server refuses to give it, is tried on all the
other nodes. If none of them can read it, the restore continues with the
rest of the archive, and tries this part again in each round. `error`
shows the problem from the end of the first round, also if the restore makes
progress with the others. 10 minutes later, it skips what no node can decrypt in
this part, with a warning. But not while any node is down,
because this node may have the key. If the key server can't be reached, the
restore waits for it without a time limit, as for the object storage.

Only the leader has the progress of the whole restore, in its memory: the reply
to each request says how far it got. The leader, and no other node, also saves
it in the column `progress` of `system.table_restores`
(`db/pitr/saved_progress.hh`), with one group0 command for the whole cluster, so
that if the leader changes, the new one continues from there:

* It is saved every 5 minutes, and when everything was replayed. Before that,
  the leader asks all the nodes to flush the new table. Otherwise, what is saved
  as done could be lost if a node restarts, because the new table isn't written
  to the commitlog.
* The replay doesn't stop for this. When a round ends, which is when all its
  requests returned, the leader remembers the positions, and begins the next
  round immediately. Meanwhile the nodes flush, and then the leader saves these
  positions. The flush may also include a part of what the next round wrote, but
  this isn't saved as done. At the end of a round, the shards only wait for the
  slowest request, which finishes the objects that it is reading. This usually
  takes less than a few seconds.
* After the restore waited for something, the round is only 10 seconds, so that
  `error` is cleared soon.
* It is saved also before the replay begins, because then the nodes have just
  uploaded their last writes, and when the repair is requested. So this is three
  group0 commands in a restore that takes less than 5 minutes.
* It has the object that was reached in each part of the archive of each node, a
  few bytes for each. A new leader replays again only from there.
* It also has what is needed to notice that data was lost since then: the
  generation of each node that was alive, and which nodes were down. So a new
  leader notices this exactly like the previous one would.
* There is one thing that it can't know. If a node was down when the progress was
  saved and is still down, it may have been up between them for a short time, and
  a tablet may have moved to it. The new leader can rule this out only if it was
  itself running since the restore began, and then it remembers when it last saw
  the node alive. Otherwise it begins from the base again. This doesn't help if
  only the previous leader could reach that node, and the new one couldn't.
* If the new leader begins again while a node is down, and the previous leader
  already repaired some of the tablets, the restore waits until this node is up,
  removed, or excluded: a tablet can be repaired again only after all the nodes
  know that the previous repair ended.
* If the leader changes in the first 5 minutes, the new one also begins from the
  base. The base usually [isn't loaded again](#loading-the-base).

Nothing must be written to the new table by the restore after users can write to
it. For example, `tombstone_gc` is not `disabled` any more, so an old tombstone
may already have been purged. So before the leader makes the table ready, it
asks every live node to stop all the requests of this restore, including those
of a previous leader, and waits until they stopped. A node also doesn't write to
a table that isn't marked as being restored.

This isn't enough if a node that the leader can't reach can still reach the
replicas: it doesn't know that the table is ready, and continues its request,
possibly for minutes. So the replicas check this too, in
`database::do_apply()`. Each write comes with the version of the schema that its
sender has. If this schema has the mark, and the table no longer has it, the
replica refuses the write. Only the restore sends writes with such a schema. A
replica that also doesn't know that the table is ready accepts the write. This
is harmless: this replica still has the mark, so it doesn't purge tombstones,
and the other replicas already have the same write.

While the table is being restored, a late write of an earlier request or of a
previous leader is harmless too, because it is a copy of what the restore writes
anyway. But it is a waste. So a new leader begins by asking all the nodes to
stop the requests of the previous one.

`continuous_backup_location` can't be changed or removed during a restore.

#### Which nodes a restore waits for

A restore doesn't end while one of these nodes is down:

* A node that is a replica of the new table, if [the table can't be ready without
  it](#the-repair-at-the-end). If the node was marked as permanently down, the
  restore waits until its replicas are rebuilt on other nodes.
* A node that may have writes from before the requested time that it didn't
  upload. The leader reads the node's `archived_until` from its
  [`nodes/` object](#objects), and waits if this isn't at least 5 seconds
  after the requested time. The 5 seconds are for writes that reached the node
  later than their timestamp, because they were slow or because the clocks
  aren't exactly the same. A node that was removed from the cluster, or was
  marked as permanently down by `nodetool excludenode`, isn't waited for.
  Instead, there is a warning with its `archived_until`. Usually nothing is
  missing, because other replicas have the same writes, but the restore can't
  know this. There is no warning if the node was decommissioned and uploaded
  everything first (`complete` in its object), if the base was taken after it
  left, or if it stopped uploading more than an hour before the backup of the
  table began.

The leader first replays all that it can, and only then waits. The reason why it
waits, with the ID of the node, is in the column `error` of
[`system.table_restores`](#the-state-of-a-restore).

### Restoring an Alternator table

`RestoreTableToPointInTime` starts the same kind of restore as `RESTORE TABLE`,
with the same code (`db::pitr::start_restore()`), so all of the above applies to
it too. `RESTORE TABLE` refuses Alternator tables, because it doesn't know how
to create the keyspace that each Alternator table has, or its indexes.

**The restorable times.** `EarliestRestorableDateTime` is the time of the first
base, or of the creation of the table if it was created with PITR, or the
beginning of the retention period.
`LatestRestorableDateTime` is the present, and not 5 minutes ago as in DynamoDB,
because a restore begins by [uploading the last
writes](#how-recent-a-restore-can-be). Neither is returned if the table [can't
be restored](#which-times-a-table-can-be-restored-to). `RestoreDateTime` can
have a fraction of a second, down to a microsecond. Without a fraction it means
the beginning of the second. Some clients never send the fraction, so a time
that is before PITR was enabled, but in the same second, is also accepted.

**Disabling PITR.** As in DynamoDB, this gives up the backup. The table can't be
restored while PITR is disabled, and after it is enabled again the table can be
restored only to times since then. A CQL table [is
different](#which-times-a-table-can-be-restored-to). The DynamoDB API couldn't
even describe such a backup: `DescribeContinuousBackups` returns only one
earliest and one latest time, and none if PITR is disabled.

**Deleted tables.** In DynamoDB, when a table that has PITR is deleted, a *system
backup* of its last state is kept for the retention period. `ListBackups` with
`BackupType` `SYSTEM` or `ALL` finds it, `DescribeBackup` describes the table
that was deleted, and `RestoreTableFromBackup` restores it. For example:

```
$ aws dynamodb list-backups --backup-type SYSTEM
{"BackupSummaries": [{
    "TableName": "pets",
    "TableId": "0a1b...",
    "TableArn": "arn:scylla:alternator:alternator_pets:scylla:table/pets",
    "BackupArn": "arn:scylla:alternator:alternator_pets:scylla:table/pets/backup/01798364042406-00000123",
    "BackupName": "pets$DeletedTableBackup",
    "BackupStatus": "AVAILABLE",
    "BackupType": "SYSTEM",
    "BackupCreationDateTime": "2026-12-27T11:34:02.406000+02:00",
    "BackupExpiryDateTime": "2027-01-31T11:34:02+02:00"}]}
$ aws dynamodb restore-table-from-backup --target-table-name pets --backup-arn arn:scylla:...
```

In Scylla this backup isn't a real object that is stored somewhere. It is only
another name for [a dropped table](#dropped-tables) in
`system.continuous_backup_periods`, and for the last time that this table can be
restored to. The number in the ARN is the time when the table was deleted, in
milliseconds and then, after the dash, the microseconds, and this is enough to
find the table. So the restore is the same as with `RestoreTableToPointInTime`,
and there is nothing to create or to delete. Each of several deleted tables with
the same name has its own backup.

The last time is normally just before the table was deleted. But if sstables
were loaded into the table, and it was deleted before the next base, a restore
can't have their data, so it is the time before they were loaded, and the
restore has a warning.

`RestoreTableToPointInTime` can also restore a deleted table, to any time before
it was deleted. In DynamoDB it returns a `TableNotFoundException`. As in
DynamoDB, `DescribeContinuousBackups` doesn't know a deleted table. The tables
that can be restored, and to which times, are in `system.restorable_tables`,
which an Alternator client can read with a `Scan` of
`.scylla.alternator.system.restorable_tables`.

**Indexes.** The new table gets the global and local secondary indexes that the
source has when the restore starts, whatever it had at the requested time, as in
DynamoDB. If the source was deleted, these are the indexes that it had just
before that. `GlobalSecondaryIndexOverride` and `LocalSecondaryIndexOverride`
can choose only some of them, and rename them. The indexes are materialized
views, which are created and built [as for a CQL
table](#secondary-indexes-and-materialized-views), after the data was restored.
Until then, their definitions are in the value of the tag `system:restoring`, as
a JSON object with the parameters that `CreateTable` would get, and
`DescribeTable` shows them.

**The billing mode.** This is also the source's current one, or its last one if
the source was deleted, and not the one from the requested time, as in DynamoDB.
`BillingModeOverride` can change it.

Vector indexes are restored too, but `VectorIndexOverride` can choose only some
of them. As in DynamoDB, it can't rename them. They are a part of the schema of
the base table, so they are kept in the same tag, with their options in the
schema, and added to the schema when the table becomes ready. This also creates
the CDC log that the vector store reads. Then the vector store sees a new index
and builds it from the data of the table. The restore doesn't wait for this,
because the vector store is a separate service, which may not be running.

**Settings.** Tags whose names begin with `system:` are Scylla's own settings of
the table, such as `system:write_isolation`, so they are copied. As in DynamoDB,
the user's tags, the TTL setting, the stream and PITR are not. The table never
starts with PITR, whatever is set for the cluster.

The billing mode and the provisioned throughput of a table and of its GSIs are
also stored in such tags, so they are copied too. `BillingModeOverride`,
`ProvisionedThroughputOverride` and the `ProvisionedThroughput` of an index in
`GlobalSecondaryIndexOverride` replace them, and the result has to be valid in
`CreateTable`. If `BillingModeOverride` is `PROVISIONED`, the request must also
have the throughput of the table and of each GSI. As in DynamoDB, this is so even
if the source is already `PROVISIONED`.

**Replication.** The keyspace of the new table gets the replication that the
source's keyspace has when the restore starts, or had when the source was
deleted, and not the default for new
tables, because it may have been changed with `ALTER KEYSPACE`, for example when
a data center was added. DynamoDB has no such setting.

**While the table is being restored**, `DescribeTable` returns the `TableStatus`
`CREATING`, and `ListTables` lists it. Other operations behave as if there was
no such table, with a `ResourceNotFoundException` or a `TableNotFoundException`,
as in DynamoDB. The exception is `DeleteTable`, which aborts the restore.
DynamoDB doesn't have a way to abort it. What a restore waits for, and its
warnings, are only in [`system.table_restores`](#the-state-of-a-restore) and in
the log: the DynamoDB API has no place for them. `DescribeTable` returns a
`RestoreSummary` only until the restore ends, as in DynamoDB.

An Alternator request doesn't prepare a statement, so it checks the mark each
time that it looks for its table. This is only the check of one boolean, which
`replica::table` updates when its schema changes.

### Restoring with the REST API

Tools that manage a cluster can start a restore with the REST API instead of
CQL, on any node:

```
POST /storage_service/tablets/restore?keyspace=ks&table=new&source_keyspace=ks&source_table=old&point_in_time=2026-12-27T10:00:00Z
```

This is the API that restores a snapshot, but with the parameter
`point_in_time`. It starts exactly the same restore as `RESTORE TABLE`, with the same
checks. An error in the request returns the HTTP status 400.

* `point_in_time` is a number of seconds since 1970, or an ISO 8601 date and
  time, or `latest`. The first two can have a fraction of a second, which is
  rounded down to microseconds. A date must have a time zone: without one it
  would mean a local time, but of the node or of the caller? A mistake would
  restore the wrong data. The `+` of a time zone must be encoded in the URL as
  `%2B`.
* The restore creates the table `keyspace.table`, so it must not exist. This is
  different from the restore of a snapshot, which needs an existing table.
* `source_keyspace` and `source_table` can be omitted if they are the same as
  `keyspace` and `table`.
* An Alternator table can be restored too, into another Alternator table. Its
  indexes are restored as in `RestoreTableToPointInTime`. Its name should be
  given as in CQL: the table `x` is `alternator_x.x`. This works also on a node
  that doesn't serve Alternator requests.
* `snapshot` is optional, and is rarely needed: it is the name of the base that
  the restore should begin with. By default, Scylla chooses [the best
  base](#finding-the-base), and if it is damaged, [an earlier
  one](#if-the-base-cant-be-loaded). The names of the bases of a table are those
  of the directories `snapshots/{keyspace}/{table}/` in the backup location. The
  base must be from before `point_in_time`, and from the same backup period. If
  it has writes with a later timestamp than `point_in_time`, there is a warning.
  CQL and Alternator don't have this option.
* The body can have the location of the backup, as for a snapshot, but it must be
  `continuous_backup_location`.
* The parameter `repair` can only be `full`: the restored data is always
  repaired.

The response is the id of the restore's [task](#the-state-of-a-restore). Unlike
the task of a snapshot's restore, every node knows it, and it doesn't depend on
the node that got the request: `/task_manager/wait_task/{id}` and
`/task_manager/abort_task/{id}` can be sent to any node.

The REST API has no users, so there are no permissions to check: whoever can
connect to it can restore every table. The new table gets no permissions either.
Until a superuser grants them, only superusers can use it.

`GET /storage_service/tablets/restorable_range` lists the tables that have
continuous backup and the times that they can be restored to. The optional
parameters `keyspace` and `table` limit the list:

```json
[{"keyspace": "ks", "table": "t", "table_id": "5e6f...",
  "earliest": "2026-12-01T10:05:12.001234Z", "latest": "2026-12-27T11:30:00.456789Z",
  "ranges": [{"earliest": "2026-12-01T10:05:12.001234Z", "latest": "2026-12-10T09:30:00.455678Z"},
             {"earliest": "2026-12-15T12:00:04.321098Z", "latest": "2026-12-27T11:30:00.456789Z"}]}]
```

`earliest` and `latest` alone don't tell if there are gaps between them: times
that the table can't be restored to, for example because its PITR was disabled
for a while. In this example, a restore to `2026-12-12` is refused. So a client
should use `ranges`, which has all the times that the table can be restored to.
`earliest` is the beginning of the first range, and `latest` is the end of the
last one.

It is the same list as in [`system.restorable_tables`](#dropped-tables). A table
that was dropped also has the time `dropped`.

`point_in_time` accepts these times. A table that [can't be restored to any
time](#which-times-a-table-can-be-restored-to) is listed without them. A table
that is being restored is not listed.

The earliest time is never before the retention period of the table. But a
restore doesn't refuse an older time if the backup still has it.

### Permissions to restore

`RESTORE TABLE` needs the CREATE permission on the keyspace of the new table,
and SELECT on ALL OBJECT STORAGE. `RestoreTableToPointInTime` and
`RestoreTableFromBackup` need CREATE on ALL KEYSPACES, because they create a
keyspace, and the same SELECT. The user gets all the permissions on the new
table, including the indexes of an Alternator table. `ListBackups` and
`DescribeBackup` need no permission, like `ListTables` and `DescribeTable`.

**These permissions are enough to read every table that is backed up.** The
permission on object storage can't be limited to a table, an endpoint or a
bucket. A user that has it, even if it was given for another purpose, and that
can create tables in any keyspace, can restore any table that has PITR and read
the copy, including tables that this user has no permission to read. This is so
for encrypted tables too, because Scylla decrypts them for everyone. The
permissions on the source table are deliberately not checked: such a check would
have no meaning for a table that no longer exists.

## System tables

These are the tables that PITR adds. The columns of those in the keyspace
`system` are described in [system_keyspace.md](system_keyspace.md).

| Table | Kind | What it has |
|---|---|---|
| `system.table_restores` | group0 | [The state of each restore](#the-state-of-a-restore), until 7 days after it ended |
| `system.continuous_backup_periods` | group0 | [When each table was backed up](#which-times-a-table-can-be-restored-to), truncated or dropped, in the retention period |
| `system.continuous_backup_schemas` | group0 | [The old schemas](#which-schema-is-restored) of these tables, in the retention period |
| `system_distributed.snapshot_cuts` | distributed | [Where the replay begins](#what-the-manifest-has) after each snapshot, until the snapshot is deleted |
| `system.restorable_tables` | virtual | [What can be restored](#dropped-tables). It stores nothing |

The first three are in group0 because they must change in the same command as
the schema: for example, a table must never be dropped without a record of this.
`snapshot_cuts` doesn't need this, and has a row for each node and table, so it
is with the other tables of cluster snapshots.

No row stays forever. When a period ends, its row and the row of an old schema
get a TTL of the retention period, so they disappear when no restore can need
them. Only the current period of each table that is being backed up has no TTL.
The rows of `snapshot_cuts` are deleted together with their snapshot, which for
the bases is right after they are uploaded, or when they fail.

The periods and the schemas are both history, but they are separate because all
the periods are read often, by the archiver and by the service that takes bases,
and a schema can be large and is read only by a restore.

## Not implemented yet

* A table can't be restored to a time between a load of sstables and the next
  base.
* A backup can be restored only by the cluster that made it. If the whole
  cluster is lost, the data and the
  [schemas](#saving-the-history-of-the-tables) are still in the object storage,
  but there is no command to restore them.
* The writes of a node whose commitlog is disabled aren't in the backup, and
  there is no warning about it.
* When the files that wait to be uploaded reach
  `continuous_backup_max_pending_mb`, writes stop. There is no option to let
  them continue and accept a gap in the backup.
* Backups are never deleted, also when they are older than
  `continuous_backup_retention_seconds` or when PITR is disabled.
