# ScyllaDB CQL Extensions

ScyllaDB extends the CQL language to provide a few extra features. This document
lists those extensions.

## BYPASS CACHE clause

The `BYPASS CACHE` clause on `SELECT` statements informs the database that the data
being read is unlikely to be read again in the near future, and also
was unlikely to have been read in the near past; therefore no attempt
should be made to read it from the cache or to populate the cache with
the data. This is mostly useful for range scans; these typically
process large amounts of data with no temporal locality and do not
benefit from the cache.

The clause is placed immediately after the optional `ALLOW FILTERING`
clause:

    SELECT ... FROM ...
    WHERE ...
    ALLOW FILTERING          -- optional
    BYPASS CACHE

## BYPASS LARGE_DATA_GUARDRAILS clause

The `BYPASS LARGE_DATA_GUARDRAILS` clause on standalone `DELETE` statements
skips large data guardrail checks for that delete. This is useful when a table
has large data guardrails enabled and an oversized partition, row, or collection
must be deleted, but ordinary writes to the same data are rejected by the hard
limit.

The clause is placed after the optional `IF` condition:

```cql
DELETE FROM ks.tbl
WHERE pk = 1 AND ck = 10
BYPASS LARGE_DATA_GUARDRAILS;

DELETE FROM ks.tbl
WHERE pk = 1 AND ck = 10
IF EXISTS
BYPASS LARGE_DATA_GUARDRAILS;
```

The clause is supported only for standalone `DELETE` statements. It is not
supported for `INSERT`, `UPDATE`, or `BATCH` statements.

(cql-paxos-grace-seconds)=
## "Paxos grace seconds" per-table option

The `paxos_grace_seconds` option is used to set the amount of seconds which
are used to TTL data in paxos tables when using LWT queries against the base
table.

This value is intentionally decoupled from `gc_grace_seconds` since,
in general, the base table could use completely different strategy to garbage
collect entries, e.g. can set `gc_grace_seconds` to 0 if it doesn't use
deletions and hence doesn't need to repair.

However, paxos tables still rely on repair to achieve consistency, and
the user is required to execute repair within `paxos_grace_seconds`.

The default value is 10 days (864000 seconds).

The option can be specified at `CREATE TABLE` or `ALTER TABLE` queries in the same
way as other options by using `WITH` clause:

    CREATE TABLE tbl ...
    WITH paxos_grace_seconds=1234

The option cannot be set in keyspaces with
{ref}`strong consistency <consistency-option>`, which do not support LWT.

## USING TIMEOUT

TIMEOUT extension allows specifying per-query timeouts. This parameter accepts a single
duration and applies it as a timeout specific to a single particular query.
The parameter is supported for prepared statements as well.
The parameter acts as part of the USING clause, and thus can be combined with other
parameters - like timestamps and time-to-live.
For example, one can use ``USING TIMEOUT ... and TTL ...`` to specify both a non-default timeout and a ttl.

Examples:
```cql
	SELECT * FROM t USING TIMEOUT 200ms;
```
```cql
	INSERT INTO t(a,b,c) VALUES (1,2,3) USING TIMESTAMP 42 AND TIMEOUT 50ms;
```
```cql
	TRUNCATE TABLE t USING TIMEOUT 5m;
```

Working with prepared statements works as usual - the timeout parameter can be
explicitly defined or provided as a marker:

```cql
	SELECT * FROM t USING TIMEOUT ?;
```
```cql
	INSERT INTO t(a,b,c) VALUES (?,?,?) USING TIMESTAMP 42 AND TIMEOUT 50ms;
```

The timeout parameter can be applied to the following data modification queries:
INSERT, UPDATE, DELETE, PRUNE MATERIALIZED VIEW, BATCH,
and to the TRUNCATE data definition query.

In addition, the timeout parameter can be applied to SELECT queries as well.

(cql-keyspace-storage-options)=
## Keyspace storage options

To store a keyspace's SSTables on Amazon S3, Google Cloud Storage, or another
S3-compatible object store, you first configure the storage endpoints.
See {ref}`Configuring Object Storage <object-storage-configuration>` for instructions.

```{note}
Object-storage keyspaces are a **Preview** feature and are not generally
available. They are supported for tablets only, and a number of features
are not available for them. Review
{ref}`Object storage keyspaces: status and limitations <object-storage-limitations>`
before using this feature.
```

After your storage endpoints are configured, you can select object storage when
creating a keyspace:

```cql
CREATE KEYSPACE ... WITH STORAGE = { 'type': 'S3', 'endpoint': '$endpoint_name', 'bucket': '$bucket' }
```

Use `'type': 'S3'` for S3-compatible object stores and `'type': 'GS'` for Google
Cloud Storage.

```{important}
`endpoint` must be **character-for-character identical** to the `name` of an
endpoint configured in `scylla.yaml` or in the `object_storage_endpoints`
cluster configuration option. The lookup is an exact string match, so
`https://s3.us-east-1.amazonaws.com` and `https://s3.us-east-1.amazonaws.com:443`
are different endpoints even though they describe the same server. If the value
does not match a configured endpoint, `CREATE KEYSPACE` fails with a
configuration error.
```

The storage type of a keyspace cannot be changed after it is created;
`ALTER KEYSPACE` cannot move a keyspace between local and object storage.

A cluster keeps all of its user keyspaces on one kind of storage. `CREATE
KEYSPACE` is rejected when the storage it asks for differs from the storage the
cluster's existing user keyspaces use, so object-storage and local keyspaces
cannot be mixed on one cluster. Set `restrict_mixed_storage_clusters` to `warn`
or `false` to relax that.

**Example**

Given this endpoint in `scylla.yaml`:

```yaml
object_storage_endpoints:
  - name: https://s3.us-east-1.amazonaws.com
    type: s3
    aws_region: us-east-1
```

the keyspace is created with the same `name` string as `endpoint`:

```cql
CREATE KEYSPACE ks
    WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 3 }
    AND STORAGE = { 'type' : 'S3',
                    'endpoint' : 'https://s3.us-east-1.amazonaws.com',
                    'bucket' : 'my-bucket' } ;
```

Storage options can be inspected in the `system_schema.scylla_keyspaces` system
schema table:

```cql
    cassandra@cqlsh> SELECT keyspace_name, storage_type, storage_options
                     FROM system_schema.scylla_keyspaces;

     keyspace_name | storage_type | storage_options
    ---------------+--------------+-------------------------------------------
                ks |           S3 | {'bucket': 'my-bucket', 'endpoint': 'https://s3.us-east-1.amazonaws.com'}
```

`storage_type` is set only for object-storage keyspaces, to `S3` or `GS`. There
is no `LOCAL` value: a keyspace on local disk has a null `storage_type`, and not
every keyspace has a row in this table, so it is not a list of all keyspaces.

(cql-keyspace-disk-cache)=
### Object storage page cache

An object-storage keyspace can cache, on the node's local disk, the parts of
its SSTables which it reads from the object store, so that reading them again
doesn't need another request to the object store. This is enabled with the
`disk_cache` storage option:

```cql
CREATE KEYSPACE ks
    WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 3 }
    AND STORAGE = { 'type' : 'S3',
                    'endpoint' : 'https://s3.us-east-1.amazonaws.com',
                    'bucket' : 'my-bucket',
                    'disk_cache' : 'pages' }
    AND TABLETS = { 'enabled' : true };
```

| Value | Description |
|---|---|
| `none` (the default) | Every read of an SSTable reads from the object store. |
| `pages` | Byte ranges ("pages") read from the object store are cached on the node's disk. |

All the `disk_cache` keyspaces of a node share one cache, in the node's data
directory. It may take the fraction of the node's disk which the
`object_storage_page_cache_disk_fraction` [cluster config](cluster-config.rst)
option sets - by default 0.8 - or the size which
`object_storage_page_cache_size_in_mb` sets, and either can be changed without
a restart, e.g.,
`ALTER CLUSTER WITH object_storage_page_cache_disk_fraction = 0.5`. When the
cache is full, the pages which were least recently read are evicted,
approximately.

```{note}
The `disk_cache` option is accepted only for object-storage keyspaces which use
tablets.
```

`ALTER KEYSPACE` can add the `disk_cache` option to a keyspace, or remove it
with `'disk_cache': 'none'`:

```cql
ALTER KEYSPACE ks
    WITH STORAGE = { 'type' : 'S3',
                     'endpoint' : 'https://s3.us-east-1.amazonaws.com',
                     'bucket' : 'my-bucket',
                     'disk_cache' : 'none' };
```

The change applies at once to all of the keyspace's SSTables: the reads which
start after it read through the cache, or don't. When the option is removed,
the keyspace's pages are deleted from the cache, in the background, freeing
the disk space which they took.

Storage options which don't mention `disk_cache` keep the keyspace's choice.
`ALTER KEYSPACE` needs the storage options of a keyspace on object storage also
to change any of its other options, such as its replication, and leaving the
option out then doesn't remove the cache.

The object store holds every byte of every SSTable either way: the cache only
holds copies, so losing it - for example, after a crash, or when its disk
fails - loses no data. It caches both the SSTables' data and their indexes,
exactly as they are stored in the object store - so the data of tables which
ScyllaDB encrypts stays encrypted in the cache too. But the object store's own
server-side encryption doesn't protect the cache: if you rely on it, enable
`system_info_encryption` (see
{ref}`Encryption and security <admin-object-storage-disk-cache-security>`).

Only the user's reads add pages to the cache. A `SELECT` with
[`BYPASS CACHE`](../cql/dml/select.rst), and background reads - such as
compaction, repair, tablet migration and view building - read the pages which
are already in the cache, but don't add pages to it: they typically read whole
SSTables once, so caching their pages would only replace the pages which other
reads need. Note that this makes `BYPASS CACHE` behave differently for the
object storage page cache than for the in-memory row cache, which a `SELECT`
with `BYPASS CACHE` neither reads nor populates. Reading pages which are
already in the object storage page cache is never worse than reading them from
the object store.

A full scan, or any read of much more data than the cache holds, should use
`BYPASS CACHE`. Without it, the scan caches its pages, which are usually not
read again, and while it caches them faster than the cache evicts pages, it
can also push out pages which other reads use. To limit this, when the cache
finds itself more than 10% over its size, it stops caching new pages until
eviction brings it back below that - so a scan of more data than the cache
holds doesn't leave all of that data cached anyway.

When compaction rewrites SSTables, the data which was cached in them stays
cached: compaction copies to the cache the pages of the SSTables it writes
which hold data that was cached in the SSTables it compacts, and the pages of
their indexes which reading that data needs - so writes, which cause
compactions, don't make the cache lose the data which reads need.

SSTables of the old `ka` and `la` formats, which ScyllaDB no longer writes -
only loading old SSTables can bring them to such a keyspace - are read without
the cache: it doesn't support these formats.

See {ref}`Object storage page cache <admin-object-storage-disk-cache>` for more
about configuring the cache, and for the metrics which monitor it.

## PRUNE MATERIALIZED VIEW statements

A special statement is dedicated for pruning ghost rows from materialized views.
Ghost row is an inconsistency issue which manifests itself by having rows
in a materialized view which do not correspond to any base table rows.
Such inconsistencies should be prevented altogether and ScyllaDB is striving to avoid
them, but *if* they happen, this statement can be used to restore a materialized view
to a fully consistent state without rebuilding it from scratch.

Example usages:
```cql
  PRUNE MATERIALIZED VIEW my_view;
  PRUNE MATERIALIZED VIEW my_view WHERE token(v) > 7 AND token(v) < 1535250;
  PRUNE MATERIALIZED VIEW my_view WHERE v = 19;
```

The statement works by fetching requested rows from a materialized view
and then trying to fetch their corresponding rows from the base table.
If it turns out that the base row does not exist, the row is considered
a ghost row and is thus deleted. The statement implicitly works with
consistency level ALL when fetching from the base table to avoid false
positives. As the example shows, a materialized view can be pruned
in one go, but one can also specify specific primary keys or token ranges,
which is recommended in order to make the operation less heavyweight
and allow for running multiple parallel pruning statements for non-overlapping
token ranges.

By default, the PRUNE MATERIALIZED VIEW statement is relatively slow, only
performing one base read or write at a time. This can be changed with the
USING CONCURRENCY clause. If the clause is used, the concurrency of reads
and writes from the base table will be allowed to increase up to the specified
value. For example, to run the PRUNE with 100 parallel reads/writes, you can use:
```cql
  PRUNE MATERIALIZED VIEW my_view WHERE v = 19 USING CONCURRENCY 100;
```
(synchronous-materialized-views)=

## Synchronous materialized views

Usually, when a table with materialized views is updated, the update to the
views happens _asynchronously_, i.e., in the background. This means that
the user cannot know when the view updates have all finished - or even be
sure that they succeeded.

ScyllaDB allows marking a view as synchronous. When a view
is marked synchronous, base-table updates will wait for that view to be
updated before returning. A base table may have multiple views marked
synchronous, and will wait for all of them. The consistency level of a
write applies to synchronous views as well as to the base table: For
example, writing with QUORUM consistency level returns only after a
quorum of the base-table replicas were updated *and* also a quorum of
each synchronous view table was also updated.

Synchronous views tend to reduce the observed availability of the base table,
because a base-table write would only succeed if enough synchronous view
updates also succeed. On the other hand, failed view updates would be
detected immediately, and appropriate action can be taken, such as retrying
the write or pruning the materialized view (as mentioned in the previous
section). This can improve the consistency of the base table with its views.

To create a new materialized view with synchronous updates, use:

```cql
CREATE MATERIALIZED VIEW main.mv
  AS SELECT * FROM main.t
  WHERE v IS NOT NULL
  PRIMARY KEY (v, id)
  WITH synchronous_updates = true;
```

To make an existing materialized view synchronous, use:

```cql
ALTER MATERIALIZED VIEW main.mv WITH synchronous_updates = true;
```

To return a materialized view to the default behavior (which, as explained
above, _usually_ means asynchronous updates), use:

```cql
ALTER MATERIALIZED VIEW main.mv WITH synchronous_updates = false;
```

Even in an asynchronous view, _some_ view updates may be done synchronously.
This happens when the materialized-view replica is on the same node as the
base-table replica. This happens, for example, in tables using vnodes where
the base table and the view have the same partition key; But is not the case
if the table uses tablets: With tablets, the base and view tablets may migrate
to different nodes. In general, users should not, and cannot, rely on these
serendipitous synchronous view updates; If synchronous view updates are
important, mark the view explicitly with `synchronous_updates = true`.

### Synchronous global secondary indexes

Synchronous updates can also be turned on for global secondary indexes.
At the time of writing this paragraph there is no direct syntax to do that,
but it's possible to mark the underlying materialized view of an index
as synchronous. ScyllaDB's implementation of secondary indexes is based
on materialized views and the generated view's name can be extracted
from schema tables, and is generally constructed by appending `_index`
suffix to the index name:

```cql
create table main.t(id int primary key, v int);
create index on main.t(v);

select * from system_schema.indexes ;

 keyspace_name | table_name | index_name | kind       | options
---------------+------------+------------+------------+-----------------
          main |          t |    t_v_idx | COMPOSITES | {'target': 'v'}

(1 rows)


select keyspace_name, view_name from system_schema.views ;

 keyspace_name | view_name
---------------+---------------
          main | t_v_idx_index

(1 rows)

alter materialized view t_v_idx_index with synchronous_updates = true;

```

Local secondary indexes already have synchronous updates, so there's no need
to explicitly mark them as such.

## Expressions

### NULL

Scylla aims for a uniform handling of NULL values in expressions, inspired
by SQL: The overarching principle is that a NULL signifies an _unknown value_,
so most expressions calculated based on a NULL also results in a NULL.
For example, the results of `x + NULL`, `x = NULL` or `x < NULL` are all NULL,
no matter what `x` is. Even the expression `NULL = NULL` evaluates to NULL,
not TRUE.

But not all expressions of NULL evaluate to NULL. An interesting example
is boolean conjunction:`FALSE AND NULL` returns FALSE - not NULL. This is
because no matter which unknown value the NULL represents, ANDing it with
FALSE will always result in FALSE. So the return value is not unknown - it
is a FALSE. In contrast, `TRUE AND NULL` does return NULL, because if we AND
a TRUE with an unknown value the result is also unknown: `TRUE AND TRUE` is
TRUE but `TRUE AND FALSE` is FALSE.

Because `x = NULL` always evaluates to NULL, a `SELECT` filter `WHERE x = NULL`
matches no row (_matching_ means evaluating to TRUE). It does **not** match
rows where x is missing. If you want to match rows with missing x, you can use
`x IS NULL` (and similarly, `x IS NOT NULL` for rows where x is present).
On a regular or static column these operators require `ALLOW FILTERING` to be specified;
on a primary key column the rules differ per column kind. See
[IS NULL and IS NOT NULL in WHERE clause](#is-null-and-is-not-null-in-where-clause).

In contrast, Cassandra is less consistent in its handling of nulls.
The example `x = NULL` is considered an error, not a valid expression
whose result is NULL.

The rules explained above apply to most expressions, in particular to `WHERE`
filters in `SELECT`. However, the evaluation rules for LWT IF clauses
(_conditional updates_) are _different_: a `IF x = NULL` condition succeeds
if `x` is unset. This non-standard behavior of NULLs in IF expressions may
be made configurable in a future version.

## `NULL` is valid input for LWT IF clause element access

The LWT IF clauses

```cql
IF some_map[:var] = 3
```

or

```cql
IF some_map[:var] != 3
```


is an error if `:var` is `NULL` on Cassandra, but is accepted by
Scylla. The result of the comparison, for both `=` and `!=`, is `FALSE`.

## `NULL` is valid input for LWT IF clause `LIKE` patterns

The LWT IF clauses

```cql
IF some_column LIKE :pattern
```

is accepted by Scylla even if `:pattern` is `NULL`. The result of the
pattern match is then `FALSE`. Cassandra doesn't accept `LIKE` in an IF
clause at all.

## Conditions in LWT IF clauses

Beyond the conditions Cassandra accepts in an LWT `IF` clause, ScyllaDB
accepts `NOT IN`, `LIKE`, `IS NULL`, `IS NOT NULL`, parenthesized
conditions, and conditions on an element of a set:

```cql
UPDATE t SET v = 1 WHERE p = 0 IF v IS NULL;
UPDATE t SET v = 2 WHERE p = 0 IF (v NOT IN (3, 4)) AND m[1] NOT IN (5, 6);
UPDATE t SET v = 3 WHERE p = 0 IF s['a'] = 'a';
```

`IS NULL` holds exactly when `= NULL` does, and `IS NOT NULL` when `!= NULL`
does. An element `s[x]` of a set is `x` if the set contains `x`, and `NULL`
otherwise.

For more details, see:
- [Lightweight Transactions](../features/lwt.rst)
- [How does ScyllaDB LWT Differ from Apache Cassandra?](../kb/lwt-differences.rst)

## IS NULL and IS NOT NULL in WHERE clause

ScyllaDB supports `IS NULL` and `IS NOT NULL` operators in the WHERE clause of SELECT
statements. These operators allow filtering rows based on whether a column value is present or absent:

- `IS NULL` returns rows where the column has no value.
- `IS NOT NULL` returns rows where the column has a value.

Whether these operators require `ALLOW FILTERING` depends on the column:

- On a **partition key column**, `IS NOT NULL` never requires `ALLOW FILTERING`. Such a
  column can never be null, so the restriction matches every row and is dropped entirely.
  Being dropped, it also doesn't count as restricting the partition key for the rules
  below. `IS NULL` on a partition key column matches no row, but it is still a
  restriction, so it requires `ALLOW FILTERING`.
- On a **clustering key column**, both operators are ordinary restrictions on that column
  and neither is dropped, because a clustering key column *can* read as null - see below.
  They therefore need the partition key fully restricted by `=` or `IN` (a `token()` range
  is not enough) and every preceding clustering key column restricted; otherwise they
  require `ALLOW FILTERING`.
- On any **other column** - regular or static - both operators require `ALLOW FILTERING`,
  because every row's value has to be inspected. This holds even when the column is
  indexed: the index is not consulted for a null check.

A clustering key column reads as null in one case: a partition that holds a static row but
no clustering rows is returned as a single row whose clustering key columns are all null.
So on a clustering key column `IS NULL` selects exactly those static-only rows, and
`IS NOT NULL` selects exactly the clustering rows. In a table with no static columns there
are no such rows, which makes `IS NULL` match nothing and `IS NOT NULL` match everything -
but the two are still ordinary restrictions there, subject to the same rules.

```cql
CREATE TABLE events (p int, c int, v int, PRIMARY KEY (p, c));

-- no ALLOW FILTERING needed: p is a partition key column, so IS NOT NULL is
-- dropped and this is a full scan
SELECT * FROM events WHERE p IS NOT NULL;

-- no ALLOW FILTERING needed: the partition key is fixed, so IS [NOT] NULL on
-- the clustering key is an ordinary clustering key restriction
SELECT * FROM events WHERE p = 1 AND c IS NOT NULL;
SELECT * FROM events WHERE p = 1 AND c IS NULL;

-- ALLOW FILTERING needed: no partition key restriction to anchor the clustering
-- key restriction
SELECT * FROM events WHERE c IS NOT NULL ALLOW FILTERING;
SELECT * FROM events WHERE c IS NULL ALLOW FILTERING;

-- ALLOW FILTERING needed: v is a regular column
SELECT * FROM events WHERE p = 1 AND v IS NULL ALLOW FILTERING;
```

Like other Scylla filtering predicates, they can also be combined with additional
restrictions on the same column. The result follows ordinary conjunction semantics:
contradictory predicates such as `x IS NULL AND x = 3` match no rows, while
compatible predicates such as `x IS NOT NULL AND x = 3` work normally.

> **Note:** In a materialized view definition `IS NOT NULL` on a base table primary key column is a no-op,
> because a view row is only ever built from a base clustering row, and such a row has a value for every one
> of the base table's primary key columns. This is why a view definition may name those columns with
> `IS NOT NULL` freely. On a regular base table column
> promoted into the view's primary key it is *not* a no-op - see **Usage in Materialized Views** below.
> For the `SELECT` rules, which differ between partition key and clustering key columns, see the list
> above rather than this note.

Unlike the other filtering operators, `IS NULL` and `IS NOT NULL` may also be used on
non-frozen collection columns, because they only test whether the column has a value
rather than compare it against one. Note that a non-frozen collection with no elements
is indistinguishable from a missing one, so an empty collection is considered null:

```cql
CREATE TABLE tags (id int PRIMARY KEY, tags set<text>);
INSERT INTO tags (id, tags) VALUES (1, {'a'});
INSERT INTO tags (id, tags) VALUES (2, {});

SELECT * FROM tags WHERE tags IS NULL ALLOW FILTERING;

 id | tags
----+------
  2 | null
```

**Example:**

```cql
CREATE TABLE users (id int PRIMARY KEY, name text, email text);
INSERT INTO users (id, name, email) VALUES (1, 'Alice', 'alice@example.com');
INSERT INTO users (id, name) VALUES (2, 'Bob');

SELECT * FROM users WHERE email IS NULL ALLOW FILTERING;

 id | email | name
----+-------+------
  2 |  null |  Bob

SELECT * FROM users WHERE email IS NOT NULL ALLOW FILTERING;

 id | email             | name
----+-------------------+-------
  1 | alice@example.com | Alice
```

**Usage in Materialized Views:**

`IS NOT NULL` is also used in materialized view definitions to ensure that columns
included in the view's primary key are not null. This usage does not require `ALLOW FILTERING`.
On a base table primary key column the restriction is a no-op, because a view row is only ever
built from a base clustering row, and such a row has a value for every one of the base table's
primary key columns. On a regular base table column promoted into the view's primary key it is
not a no-op: it is what excludes the base rows
where that column is null from the view.
`IS NULL` is not supported in materialized view definitions, and neither operator can be
used in a view definition on a column that is not part of the view's primary key - views
do not support filtering on non-key columns.

## REDUCEFUNC for UDA

REDUCEFUNC extension adds optional reduction function to user-defined aggregate.
This allows to speed up aggregation query execution by distributing the calculations
to other nodes and reducing partial results into final one.
Specification of this function is it has to be scalar function with two arguments,
both of the same type as UDA's state, also returning the state type.

```cql
CREATE FUNCTION row_fct(acc tuple<bigint, int>, val int)
RETURNS NULL ON NULL INPUT
RETURNS tuple<bigint, int>
LANGUAGE lua
AS $$
  return { acc[1]+val, acc[2]+1 }
$$;

CREATE FUNCTION reduce_fct(acc tuple<bigint, int>, acc2 tuple<bigint, int>)
RETURNS NULL ON NULL INPUT
RETURNS tuple<bigint, int>
LANGUAGE lua
AS $$
  return { acc[1]+acc2[1], acc[2]+acc2[2] }
$$;

CREATE FUNCTION final_fct(acc tuple<bigint, int>)
RETURNS NULL ON NULL INPUT
RETURNS double
LANGUAGE lua
AS $$
  return acc[1]/acc[2]
$$;

CREATE AGGREGATE custom_avg(int)
SFUNC row_fct
STYPE tuple<bigint, int>
REDUCEFUNC reduce_fct
FINALFUNC final_fct
INITCOND (0, 0);
```

### Behavior of bind variables references with the same name

If a bind variable is referred to twice (example: `WHERE aa = :var AND bb = :var`; `:var`
is referenced twice), ScyllaDB and Cassandra treat it differently:

 - Cassandra ignores the double reference and treats the two as two separate variables. They
   can have different types, and occupy two slots in the bind variable metadata (used by
   drivers when the user provides a bind variable tuple rather than a map)
 - ScyllaDB treats the two references as referring to the same variable. The two references
   must have the same type, and occupy one slot in the bind variable metadata.

ScyllaDB can revert to the Cassandra treatment by setting the configuration item
`cql_duplicate_bind_variable_names_refer_to_same_variable` to `false`.

### Name of the bind variable of an IN restriction

The right-hand side of an `IN` restriction (example: `WHERE c IN ?`) is a synthetic bind
variable whose name is reported to drivers in the prepared statement metadata. Cassandra
names it `in(column)`, while ScyllaDB names it `IN(column)`.

Applications that bind this variable by name, and want the Cassandra spelling, can get it
by setting the configuration item `cql_in_bind_variable_name_uses_uppercase_operator` to
`false`.

The name is chosen when a statement is prepared, and the item is part of the prepared
statement cache key. Statements prepared after a change on a running node therefore get
fresh cache entries and report the new name. Executing a statement prepared under the
previous setting makes the node report it as unknown, upon which drivers prepare it
again transparently.

To change the item on a live cluster, set it on every node and have applications pick up
the new name from the refreshed prepared statement metadata. Until every node has been
switched, different coordinators can report different names for the same query, so
applications should be able to bind either spelling while the change is being rolled out.

Leaving nodes with different values for longer than that is not supported. Most drivers
resolve the name to a position when the values are bound, using the metadata of the node the
statement was prepared against, and then send the values positionally; those are unaffected
by a coordinator that would have spelled the name differently. A driver that instead sends
the names together with the values leaves the matching to the coordinator, which compares
them against its own copy of the prepared statement. A request reaching a node that prepared
the statement under the other spelling then fails with
`Missing value for bind marker with name: ...` instead of falling back to the other spelling.

The `NOT IN` restriction is a ScyllaDB extension with no Cassandra counterpart, and its
bind variable follows the same convention: `NOT IN(column)`, or `not in(column)` when the
operator is spelled in lowercase.

### Lists elements for filtering

Subscripting a list in a WHERE clause is supported as are maps.

```cql
WHERE some_list[:index] = :value
```

## Per-partition rate limit

The `per_partition_rate_limit` option can be used to limit the allowed
rate of requests to each partition in a given table. When the cluster detects
that the rate of requests exceeds configured limit, the cluster will start
rejecting some of them in order to bring the throughput back to the configured
limit. Rejected requests are less costly which can help reduce overload.

_NOTE_: Due to ScyllaDB's distributed nature, tracking per-partition request rates
is not perfect and the actual rate of accepted requests may be higher up to
a factor of keyspace's `RF`. This feature should not be used to enforce precise
limits but rather serve as an overload protection feature.

_NOTE_: This feature works best when shard-aware drivers are used (rejected
requests have the least cost).

Limits are configured separately for reads and writes. Some examples:

```cql
    ALTER TABLE t WITH per_partition_rate_limit = {
        'max_reads_per_second': 100,
        'max_writes_per_second': 200
    };
```

Limit reads only, no limit for writes:
```cql
    ALTER TABLE t WITH per_partition_rate_limit = {
        'max_reads_per_second': 200
    };
```

Rejected requests receive the scylla-specific "Rate limit exceeded" error.
If the driver doesn't support it, `Config_error` will be sent instead.

For more details, see:

- Detailed [design notes](https://github.com/scylladb/scylla/blob/master/docs/dev/per-partition-rate-limit.md)
- Description of the [rate limit exceeded](https://github.com/scylladb/scylla/blob/master/docs/dev/protocol-extensions.md#rate-limit-error) error

## Effective service level

Actual values of service level's options may come from different service levels, not only from the one user is assigned with.

To facilitate insight into which values come from which service level, there is ``LIST EFFECTIVE SERVICE LEVEL OF <role_name>`` command.
```cql
    > LIST EFFECTIVE SERVICE LEVEL OF role2;

     service_level_option | effective_service_level | value
    ----------------------+-------------------------+-------------
            workload_type |                     sl2 |       batch
                  timeout |                     sl1 |          2s
```

For more details, check [Service Levels docs](https://github.com/scylladb/scylla/blob/master/docs/cql/service-levels.rst)

## DESCRIBE SCHEMA WITH INTERNALS [AND PASSWORDS]

We extended the semantics of `DESCRIBE SCHEMA WITH INTERNALS`: aside from describing the elements of the schema,
it also describes authentication/authorization and service levels. Additionally, we introduced a new tier of the
statement: `DESCRIBE SCHEMA WITH INTERNALS AND PASSWORDS`, which also includes the information about hashed passwords of the roles.

For more details, see [the article on DESCRIBE SCHEMA](./describe-schema.rst).

(cql-per-row-ttl)=
## Per-row TTL

CQL's traditional time-to-live (TTL) feature attaches an expiration time to
each cell - i.e., each value in each column. For example, the statement:
```
UPDATE tbl USING TTL 60 SET x = 1 WHERE p = 2
```
Sets a new value for the column `x` in row `p = 2`, and asks for this value to
expire in 60 seconds. When a row is updated incrementally, with different
columns set at different times, this can result in different pieces of the
row expiring at different times. Applications rarely want partially-expired
rows, so they often need to re-write an entire row each time the row needs
updating. In particular, it is not possible to change the expiration time of
an existing row without re-writing it.

Per-row time-to-live (TTL) is a new CQL feature that is an alternative to
the traditional per-cell TTL. One column is designated as the "expiration
time" column, and the value of this column determines when the entire row
will expire. It becomes possible to update pieces of a row without changing
its expiration time, and vice versa - to change a row's expiration time
without rewriting its data.

The expiration-time column of a table can be chosen when it is created by
adding the keyword "TTL" to one of the columns:
```cql
CREATE TABLE tab (
    id int PRIMARY KEY,
    t text,
    expiration timestamp TTL
);
```
The TTL column's name, in this example `expiration`, can be anything.

Per-row TTL can also be enabled on an existing table by adding the "TTL"
designation to one of the existing columns, with:
```cql
ALTER TABLE tab TTL colname
```
Or per-row TTL can be disabled (rows will never expire), with:
```cql
ALTER TABLE tab TTL NULL
```

It is not possible to enable per-row TTL if it's already enabled, or disable
it when already disabled. If you have TTL enabled on one column and want to
enable it instead on a second column, you must do it in two steps: First
disable TTL and then re-enable it on the second column.

The designated TTL column must have the type `timestamp` or `bigint`,
and specifies the absolute time when the row should expire (the `bigint`
type is interpreted as seconds since the UNIX epoch). It must be a regular
column (not a primary key column or a static column), and there can only be
one such column.

The 32-bit type `int` (specifying number of seconds since the UNIX epoch)
is also supported, but not recommended because it will wrap around in 2038.
Unless you must use the `int` type because of pre-existing expiration data
with that type, please prefer `timestamp` or `bigint`.

Another important feature of per-row TTL is that if CDC is enabled, when a
row expires a deletion event appears in the CDC log - something that doesn't
happen in per-cell TTL. This deletion event can be distinguished from user-
initiated deletes: Whereas user-initiated deletes have `cdc_operation` set to
3 (`row_delete`) or 4 (`partition_delete`), those generated by expiration have
`cdc_operation` -3 (`service_row_delete`) or -4 (`service_partition_delete`).

Unlike per-cell TTL where a value becomes unreadable at the precise specified
second, the per-row TTL's expiration is _eventual_ - the row will expire
some time _after_ its requested expiration time, where this "some time" can
be controlled by the configuration `alternator_ttl_period_in_seconds`. Until
the row is actually deleted, it can still be read, and even written.
Importantly, the CDC event will appear immediately after the row is finally
deleted.

It's important to re-iterate that the per-cell TTL and per-row TTL features
are separate and distinct, use a different CQL syntax, have a different
implementation and provide different guarantees. It is possible to use
both features in the same table, or even the same row.

Per-row TTL cannot be enabled in keyspaces with
{ref}`strong consistency <consistency-option>`.

## JSON tuples with missing components

In `INSERT JSON` and `fromJson()`, a tuple is given as a JSON list. ScyllaDB
accepts a list with fewer items than the tuple type has components, for
example `["a"]` for a `tuple<text, int>`, and sets the missing components to
null - the same as for the tuple literal `('a')`. Cassandra rejects such a
list ("Tuple is missing items").

The reason for this difference is that ScyllaDB allows
`ALTER TABLE ... ALTER ... TYPE` to add components to a tuple column's type,
which Cassandra doesn't allow. An application written for the old, shorter
type keeps working after such a change, whether it writes tuple literals or
JSON.

`SELECT JSON` and `toJson()` always print all of a tuple's components, with
`null` for a missing component.
