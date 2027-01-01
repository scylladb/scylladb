# Protocol extensions to the Cassandra Native Protocol

This document specifies extensions to the protocol defined
by Cassandra's native_protocol_v4.spec and native_protocol_v5.spec.
The extensions are designed so that a driver supporting them can
continue to interoperate with Cassandra and other compatible servers
with no configuration needed; the driver can discover the extensions
and enable them conditionally.

An extension can be discovered by the client driver by using the OPTIONS
request; the returned SUPPORTED response will have zero or more options
beginning with `SCYLLA` indicating extensions defined in this document, in
addition to options documented by Cassandra. How to use the extension
is further explained in this document.

## Extending protocol extensions support

As mentioned above, in order to use a protocol extension feature by both
server and client, they need to negotiate the used feature set when establishing
a connection.

The negotiation procedure has the following steps:
  - Client sends the OPTIONS request to the Scylla instance to get a list of
    protocol extensions that the server understands.
  - Server sends the SUPPORTED message in reply to the OPTIONS request. The
    message body is a string multimap, in which keys describe different
    extensions and possibly one or more additional values specific to a
    particular extension (specified as distinct values under a feature key in
    the following form: `ARG_NAME=VALUE`).
  - The client determines the set of compatible extensions which it is going
    to use in the current connection by intersecting known capabilities list
    with what it has received in SUPPORTED response.
  - Client driver sends the STARTUP request with additional payload consisting
    of key-value pairs, each describing a negotiated extension.
  - Server determines the set of compatible extensions by intersecting known
    list of protocol extensions with what it has received in STARTUP request.

Both client and server use the same string identifiers for the keys to determine
negotiated extension set, judging by the presence of a particular key in the
SUPPORTED/STARTUP messages.

## Client options

`client_options` column in `system.clients` table stores all data sent by the
client in STARTUP request, as a `map<text, text>`. This column may be useful
for debugging and monitoring purposes.

Drivers may include additional metadata in the STARTUP request. For example, a
driver may send its configuration - load balancing policy, retry policy,
timeouts - as JSON under the DRIVER_CONFIG key, and a randomly generated
per-session identifier under the SESSION_ID key, which lets the connections of
one session be correlated with each other.

A driver sending DRIVER_CONFIG must validate its size client side and omit the
option if it exceeds 32 KiB, so that reporting the configuration never prevents
a connection from being established. SESSION_ID is a UUID, so it is inherently
bounded.

## Host ID discovery

The `SCYLLA_HOST_ID` option in the SUPPORTED response contains the host ID of
the node that accepted the connection, formatted as a UUID string. This is the
same value exposed as `host_id` in the connected node's `system.local` row.

This option lets drivers identify the connected node during protocol
initialization without issuing an additional `system.local` query. It is an
informational option returned by the server; clients do not send
`SCYLLA_HOST_ID` in STARTUP.

## Intranode sharding

This extension allows the driver to discover how Scylla internally
partitions data among logical cores. It can then create at least
one connection per logical core, and send queries directly to the
logical core that will serve them, greatly improving load balancing
and efficiency.

To use the extension, send the OPTIONS message. The data is returned
in the SUPPORTED message, as a set of key/value options. Numeric values
are returned as their base-10 ASCII representation.

The keys and values are:
  - `SCYLLA_SHARD` is an integer, the zero-based shard number this connection
    is connected to (for example, `3`).
  - `SCYLLA_NR_SHARDS` is an integer containing the number of shards on this
    node (for example, `12`). All shard numbers are smaller than this number.
  - `SCYLLA_PARTITIONER` is the fully-qualified name of the partitioner in use (i.e.
    `org.apache.cassandra.partitioners.Murmur3Partitioner`).
  - `SCYLLA_SHARDING_ALGORITHM` is the name of an algorithm used to select how
    partitions are mapped into shards (described below)
  - `SCYLLA_SHARDING_IGNORE_MSB` is an integer parameter to the algorithm (also
    described below)
  - `SCYLLA_SHARD_AWARE_PORT` is an additional port number where Scylla is listening
    for CQL connections. If present, it works almost the same way as port 9042 typically
    does; the difference is that client-side port number is used as an indicator to which
    shard client wants to connect. The desired shard number is calculated as:
    `desired_shard_no = client_port % SCYLLA_NR_SHARDS`. Its value is a decimal
    representation of type `uint16_t`, by default `19042`.
  - `SCYLLA_SHARD_AWARE_PORT_SSL` is an additional port number where Scylla is
    listening for encrypted CQL connections. If present, it works almost the same way
    as port 9142 typically does; the difference is that client-side port number is used
    as an indicator to which shard client wants to connect. The desired shard number
    is calculated as: `desired_shard_no = client_port % SCYLLA_NR_SHARDS`.
    Its value is a decimal representation of type `uint16_t`, by default `19142`.

Currently, one `SCYLLA_SHARDING_ALGORITHM` is defined,
`biased-token-round-robin`. To apply the algorithm,
perform the following steps (assuming infinite-precision arithmetic):

  - subtract the minimum token value from the partition's token
    in order to bias it: `biased_token = token - (-2**63)`
  - shift `biased_token` left by `ignore_msb` bits, discarding any
    bits beyond the 63rd:
      `biased_token = (biased_token << SCYLLA_SHARDING_IGNORE_MSB) % (2**64)`
  - multiply by `SCYLLA_NR_SHARDS` and perform a truncating division by 2**64:
    `shard = (biased_token * SCYLLA_NR_SHARDS) / 2**64`

(this apparently convoluted algorithm replaces a slow division instruction with
a fast multiply instruction).

in C with 128-bit arithmetic support, these operations can be efficiently
performed in three steps:

```c++
    uint64_t biased_token = token + ((uint64_t)1 << 63);
    biased_token <<= ignore_msb;
    int shard = ((unsigned __int128)biased_token * nr_shards) >> 64;
```

In languages without 128-bit arithmetic support, use the following (this example
is for Java):

```Java
    private int scyllaShardOf(long token) {
        token += Long.MIN_VALUE;
        token <<= ignoreMsb;
        long tokLo = token & 0xffffffffL;
        long tokHi = (token >>> 32) & 0xffffffffL;
        long mul1 = tokLo * nrShards;
        long mul2 = tokHi * nrShards;
        long sum = (mul1 >>> 32) + mul2;
        return (int)(sum >>> 32);
    }
```

It is recommended that drivers open connections until they have at
least one connection per shard, then close excess connections.

## LWT prepared statements metadata mark

This extension allows the driver to discover whether LWT statements have a
special bit set in prepared statement metadata flags, which indicates that
the driver currently deals with an LWT statement.

Having a designated flag gives the ability to reliably detect LWT statements
and remove the need to execute custom parsing logic for each query, which is not
only costly but also error-prone (e.g. parsing the prepared query with regular
expressions).

The feature is meant to be further utilized by client drivers to use primary
replicas consistently when dealing with conditional statements.

Choosing primary replicas in a predefined order ensures that in case of multiple
LWT queries that contend on a single key, these queries will queue up at the
replica rather than compete: choose the primary replica first, then, if the
primary is known to be down, the first secondary, then the second secondary, and
so on.
This will reduce contention over hot keys and thus increase LWT performance.

The feature is identified by the `SCYLLA_LWT_ADD_METADATA_MARK` key that is
meant to be sent in the SUPPORTED message along with the following additional
parameters:
  - `LWT_OPTIMIZATION_META_BIT_MASK` is a 32-bit unsigned integer that represents
    the bit mask that should be used by the client to test against when checking
    prepared statement metadata flags to see if the current query is conditional
    or not.

## Rate limit error

This extension allows the driver to send a new type of error in case the operation
goes over the allowed per-partition rate limit. This kind of error does not fit
other existing error codes well, hence the need for the protocol extension.

On receiving this error, the driver should not retry the request; instead,
the error should be propagated to the user so that they can decide what to do
with it - sometimes it might make sense to propagate the error, in other cases
it might make sense to retry with backoff.

The body of the error consists of the usual error code, error message and then
the following fields: `<op_type><rejected_by_coordinator>`, where:

- `op_type` is a byte which identifies the operation which is the origin
  of the rate limit.
  - 0: read
  - 1: write
- `rejected_by_coordinator` is a byte which is 1 if the operation was rejected
  on the coordinator and 0 if it was rejected by replicas.

If the driver does not understand this extension and does not enable it,
the Config_error will be used instead of the new error code.

In order to be forward compatible with error codes added in the future protocol
versions, this extension doesn't reserve a fixed error code - instead, it
advertises the integer value used as the error code in the SUPPORTED response.

This extension is identified by the `SCYLLA_RATE_LIMIT_ERROR` key.
The string map in the SUPPORTED response will contain the following parameters:

  - `ERROR_CODE`: a 32-bit signed decimal integer which Scylla
    will use as the error code for the rate limit exception.

## Failure reason map

This extension allows the driver to learn which replicas failed a request, and
why, from the `Read_failure` (0x1300) and `Write_failure` (0x1500) errors.

Protocol v4 bodies of these errors carry `<numfailures>`, the number of replicas
that failed the request. Protocol v5 replaced it with `<reason_map>`. Scylla
supports protocol v4 at most, so this extension brings `<reason_map>` to
protocol v4 connections.

When the extension is enabled, the bodies of the errors are:

- `Read_failure`: `<cl><received><blockfor><reason_map><data_present>`
- `Write_failure`: `<cl><received><blockfor><reason_map><write_type>`

All fields other than `<reason_map>` are the same as in protocol v4.
`<reason_map>` is encoded as in protocol v5: an [int] n followed by n pairs of
`<endpoint><failure_code>`, where:

- `<endpoint>` is an [inetaddr]: one [byte] with the size of the address (4 or 16)
  followed by the address. Unlike [inet], it has no port.
- `<failure_code>` is a [short] with the reason of the failure of that replica.

When the extension is not enabled, the errors carry `<numfailures>` as before.
Connections using protocol v3 receive `Read_timeout` and `Write_timeout` in place
of these errors, whether the extension is enabled or not.

The failure codes defined by protocol v5 keep their meaning. Scylla sends:

  - 0x0000 UNKNOWN: the reason is not known.
  - 0x0002 TIMEOUT: the replica did not respond in time.
  - 0x0009 INVALID_ROUTING: the replica rejected the request because its view of
    the cluster topology differs from the coordinator's.

Scylla also sends Scylla-specific failure codes. Their values are not fixed;
the driver learns them from the SUPPORTED response:

  - `REASON_RATE_LIMITED`: the replica rejected the request because the
    per-partition rate limit was exceeded.
  - `REASON_LARGE_DATA_REJECTED`: the replica rejected a write because it would
    exceed a large data threshold.
  - `REASON_CRITICAL_DISK_UTILIZATION`: the replica rejected a write because its
    disk utilization is critical.
  - `REASON_ABORTED`: the operation on the replica was aborted, for example
    because the replica is shutting down.
  - `REASON_DISCONNECTED`: the connection to the replica was lost while the
    request was in flight.

The driver must accept failure codes it does not know.

The map has one entry per failed replica. Its size can be smaller than the
number of failures `<numfailures>` would carry: a replica that forwards a write
to other replicas in its datacenter reports their failures as its own, and a
replica that has left the cluster is omitted. TIMEOUT is reported only for a
write that timed out on the coordinator acting as a replica. A write that times
out on another replica is not reported as a failure, so the request times out
rather than fails. When every failure is due to the rate limit, the
`SCYLLA_RATE_LIMIT_ERROR` error is sent in place of `Read_failure` or
`Write_failure`.

The driver must decide how to parse these errors from whether it enabled the
extension, not from the protocol version.

This extension is identified by the `SCYLLA_FAILURE_REASON_MAP` key.
The string map in the SUPPORTED response will contain the following parameters,
each a decimal integer with the value of the Scylla-specific failure code:

  - `REASON_RATE_LIMITED`
  - `REASON_LARGE_DATA_REJECTED`
  - `REASON_CRITICAL_DISK_UTILIZATION`
  - `REASON_ABORTED`
  - `REASON_DISCONNECTED`

## Tablets routing v1

This extension adds support for sending tablet info to the drivers if the 
request was routed to the wrong node/shard.

There is a need for sending tablet info to the drivers so they can be 
tablet aware.
For the best performance we want to get this info lazily only when it is 
needed.

The info is send when driver asks about the information that the specific 
tablet contains and it is directed to the wrong node/shard so it could 
use that information for every subsequent query.
If we send the query to the wrong node/shard, we want to send the RESULT 
message with additional information about the tablet in `custom_payload`:

  - `tablets-routing-v1` - tablets routing information, which contains info about token
    range (in format `(first_token, last_token]`) and tablet replicas, for every replica
    there is information about the host and shard.

The driver has to be able to receive `custom_payload` and deserialise its field
from `bytes` to:

  - for `tablets-routing-v1` - `TupleType(LongType, LongType, ListType(TupleType(UUIDType, Int32Type)))`,
    two `LongType` represent first and last token, `ListType(TupleType(UUIDType, Int32Type))`
    contains information about replicas (for every replica there is a tuple with two elements
    `UUIDType` and `Int32Type` representing host and shard ids).

When the driver receives information about the tablet, it has to check if any of
the previously received tablets has an overlapping token range.
The group of tablets that meets this criterion has to be deleted, and the new
tablet should replace them.

### Negotiating tablets-routing-v1 extension

This extension allows the driver to inform the database that it is aware of
tablets and is able to interpret the tablet information sent in `custom_payload`.

Having a designated flag gives the ability to skip tablet metadata generation
(which is quite expensive) if driver is not aware of tablets. 

The feature is identified by the `TABLETS_ROUTING_V1` key, which is meant to be sent
in the SUPPORTED message.

The extension is only available in protocol v4.

## Tablets routing v2

The `tablets-routing-v1` payload described above is only sent when a request is
routed to the wrong node or shard, and it is never produced for strongly
consistent (SC) tables. This leaves two gaps:

  - A driver whose cached replica set has gone stale is not corrected as long as
    its requests keep reaching a node that is still a replica (so no misrouting
    is observed).
  - Although it should technically be possible to adjust the protocol to cover
    strongly consistent tables, any solution would come with its own set of
    problems.

`tablets-routing-v2` closes both gaps by associating every tablet with a
`tablet_version`: an opaque 64-bit value the server derives from the tablet's
current replica set (and, for strongly consistent tablets, from the tablet's Raft
leader). Whenever a tablet's routing changes, its version changes. The driver
echoes a small fingerprint of the version it currently holds on every request,
and the server returns up-to-date routing information whenever the fingerprints
disagree.

More information on TABLETS_ROUTING_V2 can be found in [tablets-routing-v2.md](tablets-routing-v2.md).

### Presenting the version on a request

When `tablets-routing-v2` is negotiated, the driver appends one extra byte — the
`tablet_version_block` — to the body of every EXECUTE request, immediately after
the regular query parameters:

```
<id><query_parameters><tablet_version_block>
```

`tablet_version_block` is a `[byte]` carrying a single 4-bit slice of the 64-bit
`tablet_version` the driver currently holds for the target tablet:

  - the high nibble (bits 4-7) is the *block index* (`0..15`), selecting which
    4-bit slice of the version is being presented (blocks are indexed from the
    least significant bits towards the most significant ones);
  - the low nibble (bits 0-3) is the value of that slice.

Example: 0xA3 corresponds to the block of index 0xA and its value: 0x3.

Only one block is sent per request, keeping the overhead at a single byte. A
driver is expected to rotate the block index across requests so that, over time,
the whole 64-bit version is checked; any single mismatching block is enough to
trigger a refresh. A driver that holds no version yet for a tablet should still
send a byte — the resulting mismatch makes the server return the current routing.

Every BATCH request carries a routing hint, immediately after the regular batch
parameters:

```
<type><n><query_1>...<query_n><consistency><flags>[<serial_consistency>][<timestamp>]
<routing_statement_index><tablet_version_block>
```

`routing_statement_index` is a `[short]`: the 0-based position of the statement
the driver routed the batch by, or `0xFFFF` if it didn't route it by any. The
`tablet_version_block` is presented for the tablet of that statement, and it's
ignored when the index is `0xFFFF`. The driver must be able to compute the token
from the routing statement: it must be a prepared statement (kind 1) with
partition key bind indices. The server ignores a hint naming any other
statement, as the driver's metadata of a prepared statement may be stale. A
BATCH request without the hint, or with an index that's neither smaller than
`n` nor `0xFFFF`, is a protocol error. More information can be found in
[tablets-routing-v2-batches.md](tablets-routing-v2-batches.md).

### Receiving the refreshed routing info

The server takes the tablet's current `tablet_version`, extracts the same block
the driver presented, and compares the two 4-bit values:

  - if they match, the routing is considered current and nothing is added to the
    response;
  - otherwise the server attaches a `tablets-routing-v2` entry to the RESULT
    message `custom_payload`.

The driver has to be able to deserialize the `tablets-routing-v2` field from
`bytes` to:

  - `TupleType(LongType, LongType, ListType(TupleType(UUIDType, Int32Type)), LongType)`

whose elements are:

  - two `LongType`s — the first and last token of the tablet's token range, in the
    form `(first_token, last_token]`;
  - `ListType(TupleType(UUIDType, Int32Type))` — the ordered replica set, one
    `(host_id, shard)` tuple per replica;
  - a trailing `LongType` — the new 64-bit `tablet_version`, which the driver
    should remember and fingerprint on subsequent requests.

This is a superset of the `tablets-routing-v1` tuple, which has the same first
three elements but no version. As with `tablets-routing-v1`, on receiving this
payload the driver must drop every cached tablet whose token range overlaps the
new one and replace it with the received tablet.

The order of the returned replicas is deterministic. Moreover, for strongly-consistent
tables, the replicas are shifted so that the leader of the corresponding Raft
group is always the first in the list.

### Negotiating tablets-routing-v2 extension

This extension tells the database that the driver understands the
`tablets-routing-v2` mechanism described above: that it will present a
`tablet_version_block` on EXECUTE requests, a routing hint on BATCH requests,
and can interpret the `tablets-routing-v2` `custom_payload`.

The feature is identified by the `TABLETS_ROUTING_V2_EXPERIMENTAL_V2` key, which is
meant to be sent in the SUPPORTED message. It replaced `TABLETS_ROUTING_V2_EXPERIMENTAL`,
under which BATCH requests carried no routing hint.

Unlike `TABLETS_ROUTING_V1`, the server advertises
`TABLETS_ROUTING_V2_EXPERIMENTAL_V2` only when the `strongly-consistent-tables`
experimental feature is enabled. The `_EXPERIMENTAL` suffix indicates the
feature is still under development and its format may change.

The extension is only available in protocol v4.

## Negotiate sending metadata id

This extension allows the driver to inform the database that it is aware of
`metadata id` and is able to interpret the metadata id information.

Metadata id was originally introduced in CQLv5 to make metadata of prepared statement
consistent between driver and database. This extension allows to use
the same mechanism for other protocol versions, such as CQLv4.

The feature is identified by the `SCYLLA_USE_METADATA_ID` key, which is meant to be sent
in the SUPPORTED message.

## Sending the CLIENT_ROUTES_CHANGE event

This extension allows a driver to update its connections when the
`system.client_routes` table is modified.

In some network topologies a specific mapping of addresses and ports is required (e.g.
to support Private Link). This mapping can change dynamically even when no nodes are
added or removed. The driver must adapt to those changes; otherwise connectivity can be
lost.

Drivers subscribe to the `CLIENT_ROUTES_CHANGE` event using the protocol's
normal event subscription mechanism. ScyllaDB sends the event after a route is
inserted, updated, or deleted. The event body consists of:

- [string] change
- [string list] connection_ids
- [string list] host_ids

The only change value is `UPDATE_NODES`. The `connection_ids` and `host_ids`
lists identify the affected private connections and nodes. The event does not
carry the new endpoint values. On receipt, the driver reads the current rows
for its configured connection IDs, updates the affected node mappings, and
refreshes its connection pools. Route changes can therefore take effect even
when cluster topology is unchanged, without restarting the application.

Events already have a subscription mechanism similar to protocol extensions (that is,
the driver only receives the events it explicitly subscribed to), so no additional
`cql_protocol_extension` key is introduced for this feature.

## The bson type

The `bson` CQL type (a ScyllaDB extension) has no type code in the native
protocol. It is sent in result and prepared-statement metadata as a
`CUSTOM` type (`0x0000`) with the class name
`com.scylladb.db.marshal.BsonType`. Drivers that don't know the class treat
values as opaque bytes.

A value is a BSON document, encoded as the BSON specification says, with
nothing added. For example, the document `{"a": 5}` is the 12 bytes
`0c 00 00 00 10 61 00 05 00 00 00 00`. Any BSON library decodes and encodes
it. The server rejects bound values that are not valid BSON documents, and
stores and returns the others without changing a byte. See the
[data types documentation](../cql/types.rst#working-with-bson) for the
full rules.
