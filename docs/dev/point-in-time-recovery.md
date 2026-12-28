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

In this version the location can be set only for the whole cluster, not for a
table or a keyspace. The reason is that the commitlogs of all tables are stored
together: a shard writes the data of all its tables to the same commitlog
segments, so their backup is also stored together, in one place. With a
location per table, each piece of the commitlog would have to be split between
the different locations, and a segment could be deleted from the node only
after all of them have received their part. One table's unreachable bucket
would then hold back the commitlog of all the tables.

All three are gated by one cluster feature, `POINT_IN_TIME_RECOVERY`, named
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

Setting `false`, or removing an option with `= null`, is never refused.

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

## Not implemented yet

* Nothing is backed up yet: enabling PITR only records the settings.
  `DescribeContinuousBackups` doesn't return `EarliestRestorableDateTime` and
  `LatestRestorableDateTime`.
* A change that breaks PITR for a table that has it is not refused: removing
  `continuous_backup_location`, or setting `durable_writes = false` for its
  keyspace. While the location is unset and PITR is still enabled, the output of
  `DESCRIBE SCHEMA` can't be replayed.
* There is no restore: no `RestoreTableToPointInTime`, and no CQL
  `RESTORE TABLE`.
