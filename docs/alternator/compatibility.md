# ScyllaDB Alternator for DynamoDB users

ScyllaDB supports the DynamoDB API (this feature is codenamed "Alternator").
Our goal is to support any application written for Amazon DynamoDB.
Nevertheless, there are a few differences between DynamoDB and Scylla, and
and a few DynamoDB features that have not yet been implemented in Scylla.
The purpose of this document is to inform users of these differences.

## Provisioning

The most obvious difference between DynamoDB and ScyllaDB is that while
DynamoDB is a shared cloud service, ScyllaDB is a dedicated service running
on your private cluster. Whereas DynamoDB allows you to "provision" the
number of requests per second you'll need - or at an extra cost not even
provision that - ScyllaDB requires you to provision your cluster. You need
to reason about the number and size of your nodes - not the throughput.

Moreover, DynamoDB's per-table provisioning (`BillingMode=PROVISIONED`) is
not yet supported by Scylla. The BillingMode and ProvisionedThroughput options
on a table need to be valid but are ignored, and ScyllaDB behaves like DynamoDB's
`BillingMode=PAY_PER_REQUEST`: All requests are accepted without a per-table
throughput cap. The values provisioned for a table and for each of its GSIs
are remembered and returned by `DescribeTable`, but are not enforced. Unlike
DynamoDB, which requires at least 1, Alternator also accepts zero capacities
for a GSI. `DescribeTable` reports zeros for a GSI of a `PAY_PER_REQUEST`
table, and for a GSI created before Alternator stored GSI capacities, so a
description copied back into `CreateTable` is accepted. On a
`PAY_PER_REQUEST` table, zeros count as no throughput at all.

`UpdateTable` can switch a table to `BillingMode=PAY_PER_REQUEST`, and
`DescribeTable` then reports zero capacities for the table and for its GSIs.
The switch to `BillingMode=PROVISIONED` is not supported yet
(<https://github.com/scylladb/scylladb/issues/19718>).

## Load balancing

DynamoDB applications specify a single "endpoint" address, e.g.,
`dynamodb.us-east-1.amazonaws.com`. Amazon's cloud service distributes
request for this single URL to many different backend nodes. Such a
load-balancing setup is *not* included inside Alternator. You should either
set one up, or configure the client library to do the load balancing itself.
Instructions for doing this can be found in:
<https://github.com/scylladb/alternator-load-balancing/>

## Write isolation policies

ScyllaDB was designed to optimize the performance of pure write operations -
writes which do not need to read the previous value of the item.
In CQL, writes which do need the previous value of the item must explicitly
use the slower LWT ("LightWeight Transaction") feature to be correctly
isolated from each other. It is not allowed to mix LWT and non-LWT writes
to the same item.

In contrast, in the DynamoDB API every write operation may need the previous
value of the item. So without making further assumptions, Alternator would
need to use the slower LWT for all writes - to correctly isolate concurrent
writes. However, if Alternator is told that a certain workload does not have
any read-modify-write operations, it can do all writes with the faster
non-LWT write. Furthermore, if Alternator is told that a certain workload
does have do both write-only and read-modify-write, but to *different* items,
it could use LWT only for the read-modify-write operations.

Therefore, Alternator must be explicitly configured to tell it which of the
above assumptions it may make on the write workload. This configuration is
mandatory, and described in the "Write isolation policies" section of
[Alternator-specific APIs](new-apis.md). One of the options, `always_use_lwt`,
is always safe, but the other options result in significantly better write
performance and should be considered when the workload involves pure writes
(e.g., ingestion of new data) or if pure writes and read-modify-writes go
to distinct items.

## Avoiding write reordering

When a DynamoDB application writes twice to the same item, it expects "last-
write-wins" behavior: The later write should overwrite the earlier write.
When writes use LWT (the `always_use_lwt` policy described above), this is
indeed guaranteed. However, for other write isolation policies, Scylla
does not guarantee that writes are not reordered. In some sense, the "last"
write does still win, but the meaning of which write is "last" is different
from what most users expect:

In this case (write isolation policy is not `always_use_lwt`), each write
request gets a _timestamp_ which is the current time on the server which
received this request. If two write requests arrive at _different_ Alternator
nodes, and if the local clocks on these two nodes are _not_ accurately
synchronized, then the two timestamps generated independently on the two
nodes may have the opposite order as intended - the _earlier_ write may get
a _higher_ timestamp - and this will be the "last write" that wins.

To avoid or mitigate this write reordering issue, users may consider
one or more of the following:

1. Use NTP to keep the clocks on the different ScyllaDB nodes synchronized.
   If the delay between the two writes is longer than NTP's accuracy,
   they will not be reordered.
2. If an application wants to ensure that two specific writes are not
   reordered, it should send both requests to the same ScyllaDB node.
   Care should be taken when using a load balancer - which might redirect
   two requests to two different nodes.
3. Consider using the `always_use_lwt` write isolation policy.
   It is slower, but has better guarantees.

Another guarantee that `always_use_lwt` can make and other write
isolation modes do not is that writes to the same item are _serialized_:
Even if the two write are sent at exactly the same time to two different
nodes, the result will appear as if one write happened first, and then
the other. But in other modes (with non-LWT writes), two writes can get
exactly the same microsecond-resolution timestamp, the result may be
a mixture of both writes - some attributes from one and some from the
other - instead of being just one or the other.

## Authentication and Authorization

By default, Alternator does not enforce authentication or authorization,
and any request from any connected client will be allowed. To enforce
client authentication, and authorization of which client is allowed
to do what, configure the following in ScyllaDB's configuration:

```
    alternator_enforce_authorization: true
```

Note: switching `alternator_enforce_authorization` from `false` to `true`
before the client application has the proper secret keys and permission
tables set up will cause the application's requests to immediately fail.
Therefore, we recommend to begin by keeping `alternator_enforce_authorization`
set to `false` and setting `alternator_warn_authorization` to `true`.
This setting will continue to allow all requests without failing on
authentication or authorization errors - but will _count_ would-be
authentication and authorization failures in the two metrics:

* `scylla_alternator_authentication_failures`
* `scylla_alternator_authorization_failures`

`alternator_warn_authorization=true` also generates a WARN-level log message
on each authentication or authorization failure. These log messages each
includes the string `alternator_enforce_authorization=true`, and information
that can help pinpoint the source of the error - such as the username
involved in the attempt, and the address of the client sending the request.

When you see that both metrics are not increasing (or, alternatively, that no
more log messages appear), you can be sure that the application is properly
set up and can finally set `alternator_enforce_authorization` to `true`.
You can leave `alternator_warn_authorization` set or unset, depending on
whether or not you want to see log messages when requests fail on
authentication/authorization (in any case, the metric counts these failures,
and the client will also get the error).

Alternator implements the same [signature protocol](https://docs.aws.amazon.com/general/latest/gr/signature-version-4.html)
as DynamoDB and the rest of AWS. Clients use, as usual, an access key ID and
a secret access key to prove their identity and the authenticity of their
request. Alternator can then validate the authenticity and authorization of
each request using a known list of authorized key pairs.

To create a user for authentication, use the CQL "CREATE ROLE" command.
When a client signs a request, it uses the name of this role as the access
key ID, and the _salted hash_ of the role's password is the secret key.
This secret key for role XYZ can be retrieved by the CQL request
`SELECT salted_hash from system.roles WHERE role = XYZ;`.

Alternator also supports mutual TLS (mTLS) as an alternative authentication
method. When the HTTPS port is configured with `require_client_auth=true` or
`require_client_auth=optional` (via `--alternator-encryption-options`), clients
that present a valid certificate are authenticated using the subject fields
(DN or SAN) of that certificate as the username — no SigV4 signature is
required or checked. With `require_client_auth=true` client certificates are
mandatory; with `require_client_auth=optional` they are optional, allowing both
mTLS and SigV4 clients to share the same port. See the
[Mutual TLS (mTLS) for Alternator](alternator.md#mutual-tls-mtls-for-alternator)
section for full configuration details.

Alternator also implements authorization, or _access control_ - defining
which authenticated user is allowed to do which operation, such as reading
or writing to a specific table. The way this is supported in Alternator is
currently _not_ compatible with DynamoDB's APIs (IAM or PutResourcePolicy).
Instead, one needs to grant permissions to specific roles using CQL, with
the `GRANT` command. For example, an Alternator table "xyz" is visible to
CQL as `alternator_xyz.xyz`, and the following command will allow requests
from user "myrole" to read this table (with GetItem and other read operations):
`GRANT SELECT ON alternator_xyz.xyz TO myrole`. Refer to the CQL documentation
on how to use GRANT and REVOKE to control permissions:
<https://docs.scylladb.com/stable/operating-scylla/security/authorization.html>

The following permissions are needed to run the following API operations:

 * `SELECT`:      GetItem, Query, Scan, BatchGetItem, GetRecords, ExportTableToPointInTime
 * `MODIFY`:      PutItem, DeleteItem, UpdateItem, BatchWriteItem
 * `CREATE`:      CreateTable, RestoreTableToPointInTime,
                  RestoreTableFromBackup
 * `DROP`:        DeleteTable
 * `ALTER`:       UpdateTable, TagResource, UntagResource, UpdateTimeToLive,
                  UpdateContinuousBackups
 * _none needed_: ListTables, DescribeTable, DescribeEndpoints,
                  ListTagsOfResource, DescribeTimeToLive,
                  DescribeContinuousBackups, ListBackups, DescribeBackup,
                  ListStreams, DescribeStream, GetShardIterator

Note that the required permissions depend on the type of operation, not on
what it does. For example, even though the PutItem operation can read the
value of an item (when used with `ReturnValues=ALL_OLD`), it still requires
the MODIFY permission, not the SELECT permission.

ExportTableToPointInTime needs both SELECT on the table and MODIFY on ALL
OBJECT STORAGE. DescribeExport and ListExports, with or without a TableArn,
need only SELECT on ALL OBJECT STORAGE, and no permission on the table.

UpdateContinuousBackups also needs MODIFY on ALL OBJECT STORAGE, unless it only
disables the backup. RestoreTableToPointInTime and RestoreTableFromBackup need,
in addition to CREATE on ALL KEYSPACES, SELECT on ALL OBJECT STORAGE, but no
permission on the source table. So a role with these two permissions can read a
copy of **any** table that has continuous backup, even one that it isn't allowed
to read. The permission can't be limited to some of the tables or of the object
storage, so grant it only to roles that may read all the backed-up tables.

Permissions are separate for a base table and each of its GSI/LSI and CDC
log, so it's possible to give a role permissions to read one index and
not the base, or vice versa, and so on. To build the GRANT command, you
need to know the CQL name of each of these objects. For example, the CQL
name of GSI "abc" of Alternator table "xyz" is `alternator_xyz.xyz:abc`.
If you don't know the name of the table, you can try a forbidden operation
and the AccessDeniedException error will contain the name of the table
that was lacking permissions.

## Point-in-time recovery

Alternator supports DynamoDB's point-in-time recovery (PITR), also called
continuous backups: UpdateContinuousBackups, DescribeContinuousBackups and
RestoreTableToPointInTime. There are some differences from DynamoDB:

* The administrator must first choose where the backups are kept, by setting the
  CQL cluster options `object_storage_endpoints` and
  `continuous_backup_location`. Until then, UpdateContinuousBackups fails with a
  ContinuousBackupsUnavailableException.
* After PITR is enabled, a restore is possible only when the first snapshot of
  the table was uploaded, usually a few seconds later. Until then,
  DescribeContinuousBackups doesn't return EarliestRestorableDateTime and
  LatestRestorableDateTime, and RestoreTableToPointInTime fails with
  PointInTimeRecoveryUnavailableException.
* Only tables that use tablets, which is the default, can have PITR.
* If Scylla is configured to encrypt the tables (`user_info_encryption`), the
  backup is encrypted with the same key. If this key is in a local file
  (`LocalFileSystemKeyProviderFactory`), all the nodes must have the same file.
  Otherwise, `UpdateContinuousBackups` still succeeds, but writes a warning to
  the log. See [encryption at
  rest](../operating-scylla/security/encryption-at-rest.rst).
  Only the data is encrypted. Anyone who can read the bucket can see the names of
  the tables, their definitions (key attributes, indexes and tags), and when and
  how much was written to each table. A few of the keys of the largest items or
  partitions may also be visible. So limit who can read the bucket.
* A table can be restored to any time until the present. In DynamoDB the latest
  time is about 5 minutes ago: when we tried it, LatestRestorableDateTime was
  exactly 5 minutes before the request. In Alternator, LatestRestorableDateTime
  is the current time. This is possible because the nodes upload their last
  writes when a restore starts. A RestoreDateTime of up to 10 seconds in the
  future also means the current time, because the clock of the client may not
  be exact. If the last writes are only on nodes that are
  down, the restore waits for these nodes to return, or to be removed from the
  cluster.
* After a disaster in which all the replicas of some data are lost, the writes
  that weren't uploaded yet are lost. Normally these are the writes of the last
  two minutes or so.
* RestoreDateTime is compared to the timestamps of the writes, which come from
  the clocks of the nodes. So for writes to different items, the order is only
  as exact as these clocks are synchronized.
* DeleteTable of a table that is being restored aborts the restore. DynamoDB
  returns ResourceInUseException instead. Also, there is no limit on the number
  of restores that run at the same time.
* As in DynamoDB, the tags, the TTL setting, the stream and the PITR setting are
  not restored. But tags whose names begin with `system:`, which are settings of
  Alternator, such as `system:write_isolation`, are.
* The restore ends when the global and local secondary indexes are built, but
  the vector indexes are only built after that. Until then, their IndexStatus is
  `CREATING`. In DynamoDB, all of them are ready when the restore ends.
* The administrator can limit how long backups are kept, with the CQL cluster
  option `continuous_backup_retention_seconds`. Then a RecoveryPeriodInDays that
  is longer than that fails with a ValidationException, also if it is less than
  the 35 days that DynamoDB allows.
* As in DynamoDB, disabling PITR gives up the backup: the table can't be
  restored to a time before that, also if PITR is then enabled again.
* As in DynamoDB, only the data is restored to the requested time. The indexes
  and the billing mode are those that the source has now, also if they were
  different at that time, or, if it was deleted, those that it had just before
  that. The request can change them with the "Override" parameters.
* The new table has the same replication as the source table, also if it was
  changed with the CQL command `ALTER KEYSPACE`.
* As in CreateTable, the billing mode and the provisioned throughput, which are
  the source's or those in BillingModeOverride, ProvisionedThroughputOverride
  and GlobalSecondaryIndexOverride, are stored and returned by DescribeTable,
  but not enforced. OnDemandThroughputOverride is ignored, and
  SSESpecificationOverride can't enable encryption.
* If a part of the backup can't be used, because it is damaged, its encryption
  key was lost, or it was written by a newer version of ScyllaDB, the rest is
  restored. The CQL table `system.table_restores` has warnings about this. If the
  missing file or key may still be brought back, the restore first waits for it
  for 10 minutes. The same table says why a restore is stuck, for example because
  a node is down. A temporary problem that lasts more than 10 minutes, for
  example disks that are full, can look like damage. If such a problem is already
  solved, the new table can be deleted and restored again.
* As in DynamoDB, when a table that has PITR is deleted, it gets a backup of type
  SYSTEM, which ListBackups, DescribeBackup and RestoreTableFromBackup can use
  to restore it to its state just before it was deleted. It is kept for the
  recovery period that the table had. There are some small differences:
    * ListBackups and DescribeBackup don't return BackupSizeBytes, ItemCount and
      TableSizeBytes.
    * The same backup can be restored into several tables at the same time.
      DynamoDB returns BackupInUseException.
    * A table that is deleted so soon after PITR was enabled that its first
      snapshot wasn't uploaded yet has no such backup.
    * If sstables were loaded into the table (for example with `nodetool refresh`)
      shortly before it was deleted, it may be restored to its state before they
      were loaded. Then the CQL table `system.table_restores` has a warning.
* In Alternator, a deleted table can also be restored to any earlier time, with
  RestoreTableToPointInTime. In DynamoDB, this operation returns a
  TableNotFoundException if the source table was deleted. To find which deleted
  tables can be restored, and to which times, use Scan on the CQL table
  `.scylla.alternator.system.restorable_tables`.
* Old backups aren't deleted yet, also when they are older than the recovery
  period.

## Workload Isolation

In DynamoDB read/write capacity of each table can be defined either to a fixed
value (provisioned mode) or to be adaptive (on-demand). On top of that requests
are also subject to per table and per account quotas.

Due to the nature of Alternator deployment the whole cluster is available to serve
user requests and underlying hardware can be utilized to its full capacity. When
there is a need to allow more resources to given workload on the expense of some competing
one we offer feature called **Workload Prioritization**.

To use this feature define service level with a fixed amount of shares
(higher value means proportionally more capacity) and attach it to a role
which then will be used to authorize requests. This can be currently done
only via CQL API, here is an example on how to do that:
```cql
CREATE ROLE alice WITH PASSWORD = 'abcd' AND LOGIN = true;
CREATE ROLE bob WITH PASSWORD = 'abcd' AND LOGIN = true;

CREATE SERVICE_LEVEL IF NOT EXISTS olap WITH SHARES = 100;
CREATE SERVICE_LEVEL IF NOT EXISTS oltp WITH SHARES = 1000;

ATTACH SERVICE_LEVEL olap TO alice;
ATTACH SERVICE_LEVEL oltp TO bob;
```
Note that `alternator_enforce_authorization` has to be enabled in ScyllaDB configuration.

See [Authorization](##Authorization) section to learn more about roles and authorization.
See [Workload Prioritization](../features/workload-prioritization)
to read about Workload Prioritization in detail.

## Metrics

ScyllaDB has an advanced and extensive monitoring framework for inspecting
and graphing hundreds of different metrics of ScyllaDB's usage and performance.
ScyllaDB's monitoring stack, based on Grafana and Prometheus, is described in
<https://docs.scylladb.com/operating-scylla/monitoring/>.
This monitoring stack is different from DynamoDB's offering - but ScyllaDB's
is significantly more powerful and gives the user better insights on
the internals of the database and its performance.

If you are looking for familiar DynamoDB metrics, the table below lists each
DynamoDB CloudWatch metric (see the full AWS documentation at
<https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/metrics-dimensions.html>)
and the closest ScyllaDB metric, if one exists. ScyllaDB metrics follow the
Prometheus naming convention and are accessible via ScyllaDB's monitoring stack.

Per-table variants of most metrics are available under the `scylla_alternator_table_*`
prefix, with an added `{cf="table_name"}` label (and also a `ks="keyspace_name"}` label, where the keyspace name for a table named `T` is `alternator_T`).

| DynamoDB metric | ScyllaDB equivalent | Notes |
|---|---|---|
| `ConditionalCheckFailedRequests` | `scylla_alternator_conditional_check_failed` | |
| `ConsumedReadCapacityUnits` | `scylla_alternator_rcu_total` | One RCU represents reading up to 4 KB. |
| `ConsumedWriteCapacityUnits` | `scylla_alternator_wcu_total{op="X"}` | Available for `PutItem`, `DeleteItem`, `UpdateItem` and `Index`. Sum all `op` label values for a total. The `Index` op accounts for WCUs consumed by writes to GSIs. |
| `OnlineIndexPercentageProgress` | Not yet available | GSI backfill metrics are not yet exposed. |
| `ReturnedBytes` | `scylla_alternator_operation_size_kb{op="GetRecords"}` (histogram) | Approximate `GetRecords` response size in KB, derived from record attribute name/value sizes rather than exact serialized response/body bytes; do not treat as exact CloudWatch `ReturnedBytes` parity. |
| `ReturnedItemCount` | `scylla_alternator_returned_items` | Counts items returned by `Query` and `Scan` after filter evaluation. Also available as `scylla_alternator_returned_items_histogram` (histogram of per-operation item counts). |
| `ReturnedRecordsCount` | `scylla_alternator_returned_records` | Counts stream records returned by `GetRecords` operations. |
| `SuccessfulRequestLatency` | `scylla_alternator_op_latency{op="X"}` (histogram) | Available for `PutItem`, `GetItem`, `DeleteItem`, `UpdateItem`, `BatchWriteItem`, `BatchGetItem`, `GetRecords`, `Query`, and `Scan`. Also available as `scylla_alternator_op_latency_summary{op="X"}` (global only; pre-computed quantiles, not aggregatable across shards). |
| `SystemErrors` | `scylla_alternator_system_errors` | Global only. Counts HTTP 500 (internal server error) responses. |
| `UserErrors` | `scylla_alternator_user_errors` | Global only. Counts HTTP 400 (client error) responses, excluding `ConditionalCheckFailedException` (which DynamoDB also excludes). Authentication and authorization failures also have dedicated counters; see the Authentication and Authorization section above. |
| `TableCount` | Not yet available | The number of active DynamoDB tables in the account. |
| `TimeToLiveDeletedItemCount` | `scylla_expiration_items_deleted` | See also `scylla_expiration_scan_passes` and `scylla_expiration_scan_table` for additional metrics on TTL scan activity. |
| `TransactionConflict` | Not yet available | Alternator does not yet support `TransactWriteItems`. |

Several groups of DynamoDB metrics have no equivalent in Alternator because
the underlying feature does not exist:

* **Provisioned throughput limits** are not enforced in Alternator (see
  the Provisioning section above), so the following metrics are not
  applicable: `AccountMaxReads`, `AccountMaxTableLevelReads`,
  `AccountMaxTableLevelWrites`, `AccountMaxWrites`,
  `AccountProvisionedReadCapacityUtilization`,
  `AccountProvisionedWriteCapacityUtilization`,
  `MaxProvisionedTableReadCapacityUtilization`,
  `MaxProvisionedTableWriteCapacityUtilization`,
  `OnDemandMaxReadRequestUnits`, `OnDemandMaxWriteRequestUnits`,
  `ProvisionedReadCapacityUnits`, `ProvisionedWriteCapacityUnits`,
  `AccountProvisionedReadCapacityUnits`, `AccountProvisionedWriteCapacityUnits`.

* **Throttle events** do not occur in Alternator because per-table throughput
  limits are not enforced. The metric `scylla_alternator_requests_shed` counts
  requests rejected due to memory pressure or general overload, which is the
  closest analogue. The following DynamoDB metrics are therefore not
  applicable: `ReadThrottleEvents`, `WriteThrottleEvents`,
  `ThrottledRequests`, `ReadAccountLimitThrottleEvents`,
  `ReadKeyRangeThroughputThrottleEvents`,
  `ReadMaxOnDemandThroughputThrottleEvents`,
  `ReadProvisionedThroughputThrottleEvents`,
  `WriteAccountLimitThrottleEvents`,
  `WriteKeyRangeThroughputThrottleEvents`,
  `WriteMaxOnDemandThroughputThrottleEvents`,
  `WriteProvisionedThroughputThrottleEvents`.

* **Kinesis Data Streams** integration is not supported by Alternator, so the
  following metrics are not applicable: `AgeOfOldestUnreplicatedRecord`,
  `ConsumedChangeDataCaptureUnits`, `FailedToReplicateRecordCount`,
  `ThrottledPutRecordCount`.

* **AWS Fault Injection Service (FIS)** experiments are not supported by
  Alternator, so the metric `FaultInjectionServiceInducedErrors` (simulated
  HTTP 500 errors induced by an AWS FIS experiment) is not applicable.

* **DynamoDB Global Tables** For global (cross-region) tables, Alternator
  relies on ScyllaDB's native multi-DC replication. The following metrics
  are not applicable: `PendingReplicationCount`, `ReplicationLatency`.

## Time To Live (TTL)

Like in DynamoDB, Alternator items which are set to expire at a certain
time will not disappear exactly at that time, but only after some delay.
DynamoDB guarantees that the expiration delay will be less than 48 hours
(though for small tables the delay is often much shorter).

In Alternator, the expiration delay is configurable - it can be set
with the `--alternator-ttl-period-in-seconds` configuration option.
The default is 24 hours.

Like in DynamoDB, an item which has expired but was not deleted yet can
still be read and written. Alternator deletes expired items in the
background, without isolation from concurrent writes to them, so a write
made while an item is being deleted may partly survive: usually, what
the write wrote survives the deletion, but the item's older attributes
may be deleted. For example, a `PutItem` which replaces the expired item
keeps its whole new item, but an `UpdateItem` may keep only the
attributes it wrote. But a write made more than about a second after
Alternator read the expired item, if Alternator deletes the item even
later, may be deleted with it.
An `UpdateItem` which needs to read the item to update it (e.g.,
deleting elements from a set) also keeps the item's expiration time, so
if it was still expired, what remains of the item is deleted by the next
expiration scan.

## Scan ordering

In DynamoDB, scanning the _entire_ table returns the partitions sorted by
some undocumented hash function of the partition key - which is why this key
is also sometimes called the _hash key_. Alternator uses a different hash
function, Cassandra's variant of the 128-bit Mumur3 hash function.
So `Scan`ing the same data on DynamoDB and Alternator will return the same
data in different partition order. Applications mustn't rely on that
undocumented order.

Note that inside each partition, the individual items will be sorted the same
in DynamoDB and ScyllaDB - determined by the _sort key_ defined for that table.

---

## Configurable or different limits

Some features have fixed limits in DynamoDB, but the limit does not exist,
is different, or can be configured in Alternator:

* DynamoDB limits each BatchWriteItem request to 25 items. In Alternator,
  this limit defaults to 100 but can be changed with 
  the `alternator_max_items_in_batch_write` configuration parameter.

* DynamoDB limits the name of tables, GSIs and LSIs, to 255 characters each.
  In Alternator, the limit is different:
    * A table's name is limited to 192 characters.
    * For a GSI, the sum of the length of the table name and the GSI name,
      plus one, is limited to 222 characters.
    * For an LSI, the sum of the length of the table name and the LSI name,
      plus two, is limited to 222 characters.
  So for example, if you create a table whose name is 192 characters, you
  can't create a GSI whose name is longer than 29 characters.

* DynamoDB's DescribeTable will return information about the table. According to
  AWS documentation, fields TableSizeBytes, IndexSizeBytes and ItemCount can
  lag behind by up to 6 hours.
  The `alternator_describe_table_info_cache_validity_in_seconds` parameter allows
  users to change this timeout - the default value in seconds is set to 21600 (6 hours).

## Alternator Streams

The DynamoDB Streams API for change data capture is supported by Alternator, however
Alternator Streams differ in some respects from DynamoDB Streams:

* The number of separate "shards" in Alternator's streams is significantly
  larger than is typical on DynamoDB.
  <https://github.com/scylladb/scylla/issues/13080>
* While in DynamoDB data usually appears in the stream less than a second
  after it was written, in Alternator Streams there is currently a 10
  second delay by default.
  <https://github.com/scylladb/scylla/issues/6929>
* In GetRecords responses, Alternator sets `eventSource` to
  `scylladb:alternator`, rather than `aws:dynamodb`, and doesn't set the
  `SizeBytes` subfield inside the `dynamodb` field.
  <https://github.com/scylladb/scylla/issues/6931>
* By default (with `alternator_streams_increased_compatibility` off)
  Alternator Streams are optimized for performance: write operations
  do not read the previous state of the item, which has two
  consequences:
  1. Operations that did not really modify the data (e.g., deleting
     a non-existent item, removing a non-existent attribute, or
     re-inserting an identical item) may still produce spurious
     stream events.
  2. Alternator cannot distinguish between an INSERT (new item) and
     a MODIFY (overwrite of an existing item), so event types may
     be inaccurate — for example, a PutItem that overwrites an
     existing item will be reported as INSERT instead of MODIFY.

  Enabling `alternator_streams_increased_compatibility` forces every
  write to read the pre-image of the item, which fixes both issues
  but at a performance cost — it effectively forces all writes
  through the slower LWT (lightweight transaction) path. Enable this
  option only if your application relies on the distinction between
  INSERT and MODIFY events, or needs no-op writes to be silent.
  <https://github.com/scylladb/scylladb/issues/28368>
* When a stream is disabled, no new records are written but the existing
  stream data is preserved and remains readable through its original
  StreamArn. The data expires via TTL after 24 hours. Re-enabling the
  stream purges the old data immediately and produces a new StreamArn.
  In contrast, DynamoDB keeps the old stream and its data readable for
  24 hours through the old StreamArn even after re-enabling.
  <https://scylladb.atlassian.net/browse/SCYLLADB-1873>

## Unimplemented API features

In general, every DynamoDB API feature available in Amazon DynamoDB should
behave the same in Alternator. However, there are a few features which we have
not implemented yet. Unimplemented features return an error when used, so
they should be easy to detect. Here is a list of these unimplemented features:

* GSI (Global Secondary Index) and LSI (Local Secondary Index) may be
  configured to project only a subset of the base-table attributes to the
  index. This option is not yet respected by Alternator - all attributes
  are projected. This wastes some disk space when it is not needed.
  <https://github.com/scylladb/scylla/issues/5036>

* The deprecated `KeyConditions` parameter of `Query` works only on
  single-attribute keys. Using it to query a composite GSI fails with a
  `ValidationException`. Use `KeyConditionExpression` instead - AWS
  recommends it for all new applications anyway.
  <https://github.com/scylladb/scylladb/issues/31393>

* DynamoDB's multi-item transaction feature (TransactWriteItems,
  TransactGetItems) is not supported. Note that the older single-item
  conditional updates feature are fully supported.
  This feature was added to DynamoDB in November 2018.
  <https://github.com/scylladb/scylla/issues/5064>

* Alternator does not yet support the DynamoDB API calls that control which
  table is available in which data center (DC): CreateGlobalTable,
  UpdateGlobalTable, DescribeGlobalTable, ListGlobalTables,
  UpdateGlobalTableSettings, DescribeGlobalTableSettings, and UpdateTable.
  Currently, *all* Alternator tables are created as global tables and can
  be accessed from all the DCs existing at the time of the table's creation.
  If a DC is added after a table is created, the table won't be visible from
  the new DC and changing that requires a CQL "ALTER KEYSPACE" statement to
  modify the table's replication strategy.
  <https://github.com/scylladb/scylla/issues/5062>

* Recently DynamoDB added support, in addition to the DynamoDB Streams API,
  also for the similar Kinesis Streams. Alternator doesn't support this yet,
  and the related operations DescribeKinesisStreamingDestination,
  DisableKinesisStreamingDestination, and EnableKinesisStreamingDestination.
  This feature was added to DynamoDB in November 2020.
  <https://github.com/scylladb/scylla/issues/8786>

* On-demand backups are not supported: CreateBackup and DeleteBackup don't exist,
  and ListBackups, DescribeBackup and RestoreTableFromBackup only know the
  backups of [deleted tables](#point-in-time-recovery).
  For now, users can use ScyllaDB's existing backup solutions such as snapshots
  or ScyllaDB Manager.
  <https://github.com/scylladb/scylla/issues/5063>

* DynamoDB's encryption-at-rest settings are not supported. The Encryption-
  at-rest feature is available in ScyllaDB, but needs to be
  enabled and configured separately, not through the DynamoDB API.

* No support for throughput accounting or capping. As mentioned above, the
  BillingMode option is ignored by Alternator, and if a provisioned throughput
  is specified, it is ignored. Requests which are asked to return the amount
  of provisioned throughput used by the request do not return it in Alternator.
  <https://github.com/scylladb/scylla/issues/5068>

* DAX (DynamoDB Accelerator), an in-memory cache for DynamoDB, is not
  available in for Alternator. Anyway, it should not be necessary - ScyllaDB's
  internal cache is already rather advanced and there is no need to place
  another cache in front of the it. We wrote more about this here:
  <https://www.scylladb.com/2017/07/31/database-caches-not-good/>

* The DescribeTable response is missing some information about size estimates
  (IndexSizeBytes and ItemCount - TableSizeBytes is available).
  <https://github.com/scylladb/scylla/issues/7550>

* The PartiQL syntax (SQL-like SELECT/UPDATE/INSERT/DELETE expressions)
  and the operations ExecuteStatement, BatchExecuteStatement and
  ExecuteTransaction are not yet supported.
  A user that is interested in an SQL-like syntax can consider using ScyllaDB's
  CQL protocol instead.
  This feature was added to DynamoDB in November 2020.
  <https://github.com/scylladb/scylla/issues/8787>

* As mentioned above, Alternator has its own powerful monitoring framework,
  which is different from AWS's. In particular, the operations
  DescribeContributorInsights, ListContributorInsights and
  UpdateContributorInsights that configure Amazon's "CloudWatch Contributor
  Insights" are not yet supported. ScyllaDB has different ways to retrieve the
  same information, such as which items were accessed most often.
  <https://github.com/scylladb/scylla/issues/8788>

* Alternator does not support the DynamoDB feature "export to S3",
  and its operations DescribeExport, ExportTableToPointInTime, ListExports.
  This feature was added to DynamoDB in November 2020.
  <https://github.com/scylladb/scylla/issues/8789>

* Alternator does not support the DynamoDB feature "import from S3",
  and its operations ImportTable, DescribeImport, ListImports.
  This feature was added to DynamoDB in August 2022.
  <https://github.com/scylladb/scylla/issues/11739>

* Alternator does not support the TableClass table option choosing between
  several storage options with different cost/performance characteristics.
  All Alternator tables are stored the same way. This table option was added
  to DynamoDB in December 2021.
  <https://github.com/scylladb/scylla/issues/10431>

* Alternator does not support the table option DeletionProtectionEnabled
  that can be used to forbid table deletion. This table option was added to
  DynamoDB in March 2023.
  <https://github.com/scylladb/scylla/issues/14482>

* Alternator does not support the table option WarmThroughput that can be
  used to check or guarantee that the database has "warmed" to handle a
  particular throughput. Alternator has no throughput caps and nothing to
  pre-warm, so a WarmThroughput set on a table or on any of its GSIs is
  remembered and returned by `DescribeTable` but otherwise ignored; a table or
  an active GSI which never set one reports zero units. An UpdateTable request
  can change the WarmThroughput of only one GSI, while DynamoDB accepts several
  GSI updates in one request. This table option was added to DynamoDB in
  November 2024.
  <https://github.com/scylladb/scylladb/issues/21853>

* Alternator does not support the table option MultiRegionConsistency
  that can be used to achieve consistent reads on global (multi-region) tables.
  This table option was added as a preview to DynamoDB in December 2024.
  <https://github.com/scylladb/scylladb/issues/21852>
