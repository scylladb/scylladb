<!--
Copyright (C) 2026-present ScyllaDB
SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
-->

# Point-in-time recovery

Point-in-time recovery (PITR), also called continuous backup, lets a table be
restored to its state at any moment within a retention period. It is
available through CQL and through Alternator, which implements the DynamoDB
API to it: `UpdateContinuousBackups`, `DescribeContinuousBackups` and
`RestoreTableToPointInTime` (<https://github.com/scylladb/scylla/issues/5063>).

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
cluster, that cluster needs a directory of its own.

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

PITR restores a table by replaying the writes recorded in the commitlog on top
of an earlier copy of its sstables, so only a table whose writes are all in the
commitlog, and that a restore can recreate on its own, can have it.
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
* A materialized view or a secondary index. A restore rebuilds them from the
  restored base table. Views and indexes accept no cluster config option.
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
  a second time, as log entries.
* **LWT:** a committed transaction is backed up like any other write.
  `paxos_state::learn()` applies it to the table through the commitlog, with
  the timestamp of the transaction's ballot. This matters especially for
  Alternator, which uses LWT for many of its writes. The `$paxos` table is only
  needed to finish transactions that are in progress. A restored table starts
  without that state, so a transaction that was accepted by replicas but never
  committed is not restored.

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
archive until a round archives its last writes. A table whose PITR is disabled
doesn't: as in DynamoDB, disabling gives up the table's backup, so what wasn't
uploaded yet is never uploaded, and after PITR is enabled again the backup is
not continuous with what was there before.

If an upload fails, it is retried until it succeeds or there are no more tables
to archive: PITR was disabled for all of them, or they were dropped and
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

All the JSON objects also have a `version`, now 1, the version of their format. A
new version is needed only for a change that an old reader can't ignore. The
format of the archived commitlog has [its own version](#format).

### After a restart

The segments that were found on disk are moved to the `archive` directory after
they are replayed, and archived from their beginning, maybe again. Applying a
write twice is harmless.

Which tables were dropped is also known only in memory. So if a node restarts
before it uploaded the last writes of a dropped table, they are lost.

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
backup if other replicas recorded them too.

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
* `scylla_pitr_uploaded_objects` and `scylla_pitr_uploaded_bytes`.

### Uploading now

`POST /storage_service/continuous_backup/sync` starts a round on all the shards
without waiting for the interval, and returns when everything that was written
before the call was uploaded. It fails if an upload fails. The tests use it.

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

The price of a longer interval is that the last writes are archived later, so
the latest time that a table can be restored to is further in the past.

## Archived commitlog

The writes that were recorded in the commitlog are archived in objects of our
own format (`db/pitr/archive_format.hh`), not as copies of the commitlog
segments. A segment holds the writes of all the tables of a shard, while an
archive object:

* has only the writes of tables with PITR;
* groups the writes by table, so a restore of one table reads only that table's
  part of the object;
* will be able to encrypt the writes of each table with that table's own key, as
  its sstables are, although the tables share the object. Encryption is not
  implemented yet;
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
  which may no longer exist anywhere else.

  The section is cut into blocks of 64 KiB, regardless of where a write begins
  or ends, and each block is compressed with zstd. A block starts with a header
  of three 4-byte integers: its compressed size, its uncompressed size, and a
  CRC32C checksum.
* The **footer** is an `archive_footer`: a list of the sections, sorted by table
  id and then by shard, so a restore reads one range of the object. For each it
  has the table's id, the shard, the section's offset and size, its
  size before compression, the number of writes, and the minimum and maximum
  write timestamp.
  The footer also has, for each shard of the node, the position until which its
  commitlog was archived, in this object or in earlier ones.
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

## Not implemented yet

* The only thing that is backed up is the commitlog, from the time PITR was
  enabled. There are no copies of the sstables, so the data that a table had
  before that is not in the backup.
* There is no restore: no `RestoreTableToPointInTime`, and no CQL
  `RESTORE TABLE`. `DescribeContinuousBackups` doesn't return
  `EarliestRestorableDateTime` and `LatestRestorableDateTime`.
* When the files that wait to be uploaded reach
  `continuous_backup_max_pending_mb`, writes stop. There is no option to let
  them continue and accept a gap in the backup.
* Backups are never deleted, also when they are older than
  `continuous_backup_retention_seconds` or when PITR is disabled.
* The archive format doesn't support encryption, so the writes of a table with
  encryption at rest are uploaded unencrypted.
