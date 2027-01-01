# Logstor

## Introduction

Logstor is a log-structured storage engine for ScyllaDB optimized for key-value workloads. It provides an alternative storage backend for key-value tables - tables with a partition key only, with no clustering columns, and where rows are written whole, as a single value (individual
columns are usually not updated separately).

Unlike the traditional LSM-tree based storage, logstor uses a log-structured approach with in-memory indexing, making it particularly suitable for workloads with frequent overwrites and point lookups.

## Architecture

Logstor consists of several key components:

### Components

#### Primary Index

The primary index is entirely in memory and it maps a partition key to its location in the log segments. It consists of a B+tree per each table that is ordered by `primary_index_key`: by token, and then by the hash of the key. Each key is an element of its own in the tree, so the number of keys that share a token has no limit. The leaves of the tree hold the index entries, next to their keys, so a key costs no allocation of its own.

The index does not hold the partition key itself but a `primary_index_key`: the token and a 128-bit XXH3 hash of the key's internal representation, seeded with a value drawn at random when the process starts. This keeps every entry the same small size regardless of the key length. Keys that share a token are ordered by their hash rather than by ring order; the range reader restores ring order after reading the records, which carry the full key. The hash exists only in memory: records store the partition key, and recovery recomputes the hash from it, so the seed is never persisted. A read verifies the key found in the record against the requested key, so a hash collision surfaces as an error rather than as another partition's data.

#### Segment Manager

The `segment_manager` handles the allocation and management of fixed-size segments (default 128KB). Segments are grouped into large files (default 32MB). Key responsibilities include:

- **Segment allocation**: Provides segments for writing new data
- **Space reclamation**: Tracks free space in each segment
- **Compaction**: Copies live data from sparse segments to reclaim space
- **Recovery**: Scans segments on startup to rebuild the index
- **Separator**: Writes to all _compaction groups_ (tablets and even tables) go to a single active segment. The separator splits these mixed segments, which have records from different compaction groups, into segments that each has a single compaction group. This separation is useful when migrating tablets.

The data in the segments consists of records of type `log_record`. Each record contains the value for some key as an encoded partition (`record_value`) and additional metadata. On disk a record is stored as a **record frame**, described under [Record Frames](#record-frames) below, which is also the unit the index points at.

The `segment_manager` receives new writes via a `write_buffer`, and appends each buffer to the active segment as a 4k-block-aligned chunk (see [Chunks](#chunks)).

#### Write Buffer

The `chunk_builder` builds one chunk in memory: it serializes the records and the headers, and pads the chunk to the alignment. The `write_buffer` adds the tracking of each write to a chunk builder. It can be used to write multiple records to the buffer, then seal it into a chunk and write the chunk to a segment through the segment manager. The future of each write resolves to the location of the record once the chunk is written. The `mixed_write_buffer` takes the user writes and keeps their records for the separator, and the `full_write_buffer` takes the records that compaction and the separator write to full segments.

The `write_buffer_ring` manages multiple write buffers for user writes, an active buffer and multiple flushing ones, to batch writes and manage backpressure.

#### Column Mapping Registry

The `column_mapping_registry` keeps in memory the column mapping of each schema version that records on disk were written under. There is one registry per shard.

- A write adds the mapping of the schema version of its record.
- A segment scan adds the mappings that the schema table of each chunk lists.
- A record stream sink adds the mappings that the schema table of each stream chunk lists, before it writes the records of the chunk (see [Tablet Streaming](#tablet-streaming)).
- A read under another schema version takes the mapping of the record version from the registry.
- Compaction and the separator rewrite records from their bytes, without a schema. They take the mapping of each record version from the registry, and list it in the schema table of the new chunk.

### Data Flow

**Write Path:**
1. Application writes mutation to logstor
2. Mutation is converted to a log record
3. The write looks its key up in the index. When the index has a record of the key with a higher timestamp, the write appends nothing and succeeds, because that record is on disk and recovery also keeps it. When the index has a record of the key with the same timestamp, the write continues as **Which Record the Index Keeps** below says.
4. Record is written to write buffer
5. The buffer is switched, sealed into a chunk, and the chunk is appended to the active segment.
6. Index is updated with new record locations
7. Old record locations (for overwrites) are marked as free

Only step 5 writes to the disk - all other steps only update in-memory metadata.

**Which Record the Index Keeps:**

Of two records of one key, the index keeps the record with the higher timestamp. Of two records with the same timestamp, the index keeps their merge, by the rules that reconcile two versions of a partition in the rest of ScyllaDB (`mutation::apply()`). The merge uses the compacted form of each record (`mutation::compacted()`), so it is equal to the record that a repair writes. A write with the same timestamp as the stored record does one of these:

- If the stored record has all the content of the write, the write appends nothing and succeeds.
- If the write has all the content of the stored record, and more, the record of the write replaces the stored record.
- Otherwise, the write appends the merge of the two records, and the merge replaces the stored record.

So the value of a key does not depend on the order in which its writes arrive, and a hint or a retry that arrives again after a repair does not undo the repair. Of two values of one column with one timestamp, the larger value stays, and a deletion wins against a row, as in a read that merges the answers of two replicas.

To compare the two records, the write reads the stored record from the disk. Two writes of one key that are in flight together can both find no stored record in step 3. Then the second write finds the tie when it updates the index, and it continues as above. A record that loses at the index update stays on disk with no index entry.

**Read Path:**
1. Application requests data for a partition key
2. Index lookup returns the cached partition, if the cache has it, or the record location
3. Segment manager reads record from disk
4. Record is decoded into a partition, which is added to the cache and returned

**Separator:**
1. When a record is written to the active segment, it is also written to its compaction group's separator buffer. The separator buffer holds a reference to the original segment.
2. The separator buffer is flushed when it's full, or requested to flush for other reason. It is written into a new segment in the compaction group, and it updates the location of the records from the original mixed segments to the new segments in the compaction group.
3. After the separator buffer is flushed and all records from the original segment are moved, it releases the reference of the segment. When there are no more reference to the segment it is freed.
4. A flush that fails with any error is tried again, after a sleep, until it succeeds, until the table or logstor stops, or until an erase discards the buffer. The buffer keeps its records between the attempts, and the index still points at the records in the mixed segments.
5. The copy of a record to the separator buffer of its group (step 1) has the same policy. A failed write to a group is tried again, for each compaction group by itself, so the records of the other groups of the same mixed chunk go on. When the table of a record stops or its group closes, the separator gives up the record and does not release the reference of the mixed segment, so that segment is not freed until the node restarts.

**Compaction:**
1. The amount of live data is tracked for each segment in its (in-memory) segment_descriptor. The segment descriptors are stored in a histogram by live data. This histogram is called a `segment_set` and each compaction group owns one.
2. A segment set from a single compaction group is submitted for compaction.
3. Compaction picks segments for compaction from the segment set. It chooses segments with the lowest utilization such that compacting them results in net gain of free segments.
4. It reads the segments, finding all live records, and writing them into a write buffer. When the buffer is full it is flushed into a new segment, and for each recording updating the index location to the new location.
5. Compaction does not pick a segment that another reference holds, for example a record stream source, because it cannot free the segment until the reference is released, and the copies of the records of the segment take new segments until then.
6. Compaction frees each old segment as soon as all its live records are in new segments that are written and in the index, after the reads that use the old locations. A segment without live records is freed before the compaction writes anything. So a normal compaction holds at most one new segment that the old segments it freed do not make up for, and it can run on the segments that the segment pool reserves for compaction. A split compaction frees an old segment only when both of its buffers wrote the records of the segment.

**Automatic compaction:**
1. A segment is a candidate when its utilization (live record bytes / segment size) is at most the utilization threshold, `logstor_compaction_utilization_threshold` (default 0.5).
2. The threshold is a function of the free level, the number of available segments on the shard, and it is linear between three points:
   - At the space floor (`logstor_compaction_space_floor`, default 3% of the disk, at least 16 segments and at most a quarter of the disk) and below, the threshold is 1.
   - At the anchor (twice the space floor, at most half of the disk), the threshold is the configured value.
   - At the ceiling (one segment above the anchor) and above, the threshold is a minimum, `logstor_compaction_min_utilization_threshold` (default 0.1).

   So the free level stays near the anchor as long as the threshold that holds it there is above the minimum. Below the anchor, a full disk compacts fuller segments. Above the anchor, a disk with free space compacts only emptier segments, which costs less write amplification. The minimum makes sure that a segment with a few long-lived records is compacted at any free level, which bounds the space that such segments hold.
3. One driver per shard runs while a compaction group has a batch of candidates with a net gain. Nothing throttles it: the threshold decides what it compacts, and the CPU shares decide how fast.
4. The CPU shares of the compaction scheduling group are 50, the floor of the sstable compaction controller, while the free level is at or above the anchor, and increase linearly to `logstor_compaction_max_shares` at the space floor. So when compaction does not keep up with the writes, the free level decreases below the anchor and compaction gets more CPU.
5. A job that runs next to another job starts only if its batch reclaims at least 75% of what the best batch of the shard reclaims per byte copied.
6. Automatic compaction skips the compaction groups of a table whose automatic compaction is off, for example after `nodetool disableautocompaction`. A compaction that is asked for through the logstor compaction API still runs.

**Erase:**

Tablet cleanup and truncate remove records from the index, and no newer record on disk shadows
them. So the erase saves an erased range in the erased range file of the shard (see
[Erased Ranges](#erased-ranges)) before it erases the index entries. The erased range holds the
table, the token range of the erase and `S`, the last segment sequence that the shard issued.

The table gives the groups that hold a record of the range: the registered groups that overlap the
range, and the stopped groups that still hold segments. The erase does this work:
- It drains the write path into the separator buffers. Then it takes the erase semaphore of the
  index, takes the list of the groups and reads which of them are registered. The removal of a
  group from the compaction manager holds the semaphore until the separator of the group is closed
  and the compaction of the group ended. So during the rest of the erase a registered group stays
  registered, and a group that is not registered is a stopped group with no separator flush and no
  compaction, whose segments the erase only frees.
- It disables the compaction of the registered groups and waits for its end. A tablet split can add a
  group during the wait, and a split compaction that still runs can move a segment to it. So the
  erase lists the groups again after the wait, until the list has no new group.
- It then holds the separator flushes of the registered groups before it chooses `S`, so every
  record of the range is in a segment at a sequence of at most `S`, and nothing copies one to a
  segment above `S`. The hold ends a flush in flight that waits for a free segment. The erase aborts
  the compaction of a group that the range covers in full, because the erase removes every record
  that the compaction copies. It waits for the end of the compaction of a group that the range
  covers in part.
- It discards the separator buffers after the save of the erased range and before the erase of the
  index range. When the save fails, the erase discards nothing, and the groups flush their buffers
  as before.
- It does not flush the separator buffers, because their records are copies of records in mixed
  segments, which the erased range covers. So the erase does not wait for a free segment, also when
  the disk is full. It holds the mixed segments of the discarded records until it has erased the
  index range. The drain of the write path can still wait for a free segment, or
  for a separator flush that keeps failing and is tried again.
- It discards a separator buffer whole, so the range must cover in full each registered group that
  has records in its separator buffers. A tablet cleanup gives only stopped groups, whose
  separators are closed, and a truncate erases the range of every group of the table.
- It updates and saves the erased ranges one erase at a time, because the erases of every table
  share the erased range file of the shard.
- It erases the index range, frees the segments of the groups that have no live record, and
  raises the floor of the active segment to `S`, so that the next write to the range lands at a
  sequence above `S`. The erase does not stop the active segment and does not wait for a new one.
  The next write switches from an active segment at or below the floor.

The erase does not hold the writes to the range, so its caller must allow no write to the range
until the erase ends. The callers are in these cases:
- A tablet cleanup stops the groups first, so no write reaches the range.
- A drop removes the table and waits for its writes before the erase.
- A truncate does not stop the writes to the table, which is a known limit (SCYLLADB-5484). A
  write that runs during the truncate can get a wrong result at the next restart:
  - When the truncate kept the write, reads return it until the restart, and the restart loses it,
    because the write is in the active segment at a sequence of at most `S`.
  - When the truncate erased the write, the restart brings it back when the copy of the write
    reached its separator buffer after the erase discarded the buffers, because the separator
    writes the copy to a segment above `S`.

The table must also keep each group of the erase alive, and must merge none of them into another
group, until the erase ends. The table holds its sstable list permit during the erase, and a tablet
merge moves the segments of a group under the same permit.

A group of the table that is not in the last list needs no step of the erase, for example a child
of a tablet split that starts after the last list. Such a group holds no record of the range that is
older than the erase, because a group gets a record only in these ways:
- From a write to the group or from a stream into the group. The caller allows no write to the
  range, and no tablet migrates into the range during the erase: the topology coordinator runs a
  truncate only when no tablet transition runs, and a cleanup is a stage of the transition of its
  tablet.
- From its own compaction, which copies only the records that the group holds.
- From a split compaction of another group. The erase disables the compaction of its registered
  groups, and split compaction uses the same compaction state.
- From a tablet merge, which the permit of the table stops.

## Usage

### Enabling Logstor

To use logstor, enable the experimental feature in the configuration:

```yaml
experimental_features:
  - logstor
```

### Creating Tables

Tables using logstor must have no clustering columns, and created with the `storage_engine` property equals to 'logstor':

```cql
CREATE TABLE keyspace.user_profiles (
    user_id uuid PRIMARY KEY,
    name text,
    email text,
    metadata frozen<map<text, text>>
) WITH storage_engine = 'logstor';
```

Logstor tables can be created only in a keyspace with tablets enabled.

Logstor tables cannot be created in strongly consistent keyspaces (`consistency = 'global'`) yet.

Logstor does not encrypt its files yet (SCYLLADB-2394), so a logstor table cannot use encryption at rest:
- A logstor table must leave out `scylla_encryption_options`, or set `key_provider` to `none` in them.
- A node that has `user_info_encryption` enabled rejects the creation of a logstor table. The node checks only its own configuration, so a logstor table that a different node creates, or that exists before `user_info_encryption` is enabled, stays unencrypted.

The `storage_engine` of an existing table cannot be altered, and materialized views and indexes cannot be created on logstor tables.

### Basic Operations

**Insert/Update:**

```cql
INSERT INTO keyspace.table_name (pk, v) VALUES (1, 'value1');
INSERT INTO keyspace.table_name (pk, v) VALUES (2, 'value2');

-- Overwrite with new value
INSERT INTO keyspace.table_name (pk, v) VALUES (1, 'updated_value');
```

Currently, updates must write the full row. Updating individual columns is not yet supported. Each write replaces the entire partition.

**Select:**

```cql
SELECT * FROM keyspace.table_name WHERE pk = 1;
-- Returns: (1, 'updated_value')

SELECT pk, v FROM keyspace.table_name WHERE pk = 2;
-- Returns: (2, 'value2')

SELECT * FROM keyspace.table_name;
-- Returns: (1, 'updated_value'), (2, 'value2')
```

**Delete:**

```cql
DELETE FROM keyspace.table_name WHERE pk = 1;
```

### Inspecting a Table

`SELECT ... FROM MUTATION_FRAGMENTS()` dumps the raw mutations of a logstor table as the
node they are read on stores them, bypassing the storage proxy. A logstor table has two
mutation sources:

| Source | Content |
|--------|---------|
| `logstor-cache` | The partition as held in the logstor cache, if it is cached |
| `logstor-log:${file path}:${segment}` | The log record, named after the segment holding it |

```cql
SELECT * FROM MUTATION_FRAGMENTS(keyspace.table_name) WHERE pk = 1;
```

## Space Accounting

Logstor counts the space it takes in several ways, because its consumers ask different questions. The
segments a compaction group owns hold live records and dead ones, and the dead ones stay until
compaction reclaims them.

| Number | Where | Consumers |
|--------|-------|-----------|
| Space of the segments a group owns | `compaction_group::live_disk_space_used()`, the `live_disk_space` and `logstor_segments` table metrics | the disk space of a table (nodetool, the `column_family` API) |
| Live record bytes of the segments a group owns | `compaction_group::data_size()`, the `owned_segments_live_record_bytes` metric | tablet sizes, the table size for split and merge |
| Live record bytes the index refers to, the records in mixed segments included | the `logstor_live_record_bytes` table metric, the `live_record_bytes` metric | metrics only |
| Segments that hold records | `segment_bytes_in_use`, the `segments_in_use` metric | the load of the node (`database::disk_space_used()`) |
| Files allocated for segments | `disk_usage`, the `disk_usage` metric; `segment_bytes_in_use` with sparse files (`space_on_disk`) | the capacity of the node for the tablet balancer |
| Padded live record bytes as a fraction of the usable capacity | `segment_manager::space_utilization()`, the `space_utilization` metric | the space level |

A write counts in the live record bytes of a group only after the separator moves it into a segment
of the group.

## Critical Utilization Levels

A shard rejects some writes to logstor tables before it runs out of disk space or index memory:

- Above the space level, `logstor_critical_disk_utilization_level` (0.9 by default), the shard rejects
  the writes that add live records, because compaction needs free segments to reclaim dead records.
  The level is a fraction of the logstor disk of the shard, less the segments that the segment pool
  keeps for compaction and for the separator. It limits the padded live records and the writes in
  flight.
- Above the memory level, `logstor_critical_memory_utilization_level` (0.6 by default), the shard
  rejects the writes that add a key, because nothing evicts an index entry. The level is a fraction
  of the shard memory. It limits the logstor memory, which is mostly the index and which the shard
  measures every 5 seconds, so the writes between two measurements can pass the limit. The shard also
  measures it at the end of a truncate, a drop and the cleanup of a tablet, so it accepts new keys
  again as soon as one of these frees enough index memory.

A rejected write fails with the error of node critical disk utilization mode: the coordinator keeps a
hint for the shard, or fails the write when it cannot reach its consistency level without the shard.

The shard still admits a delete of an existing key above both levels. Deletes bring the shard back
under the space level, but not under the memory level, because a tombstone keeps its index entry. Only
a truncate, a drop, or the migration of tablets to other nodes frees index memory. The memory level
does not limit the keys that tablet migration and recovery add.

The space default leaves room for compaction, which frees a segment from `n` segments only when less
than `1 - 1/n` of them is live. The memory default accounts for the index regions, which hold about a
fifth more memory than the index uses: they can take more than 0.7 of the shard memory, and the
memtables get 0.20.

The memory default does not protect a very small shard. Each shard has fixed memory costs that do not
shrink with the shard, so a shard of 256 MiB can run out of memory before logstor reaches the level.
Use shards of at least 512 MiB, and set a lower level on small shards.

## Tablet Streaming

A tablet migration sends the live records of the tablet, not its segments, so the size of the
stream follows the live record bytes of the tablet and not the dead records in its segments. The
code is in `replica/logstor/record_stream.{hh,cc}`.

On the sending node, a record stream source reads the segments of one compaction group of the
tablet and sends their live records, packed into stream chunks. Before the sources list their
segments, the node flushes the separator, so that the segments of the groups hold every write that
completed.

Compaction of a group is disabled only while its source lists the segments. The source holds each
listed segment until it reads the segment, so compaction, split compaction and a tablet merge can
run during the stream, and the source still reads each segment as it was listed. Compaction does not
select a segment that a source holds, and the source reads the least utilized segments first,
because compaction selects these segments first.

A write during the stream goes to a segment that the source does not read, and the write-both stage
of the migration sends the write to the new replica. The source still sends the older record of the
key, because the write can fail on the new replica. So the stream can carry two records of a key,
and the receiving node keeps the newer one.

Each stream chunk has the format of a chunk of a full segment, as in [Chunks](#chunks), without the
padding to a block. A stream chunk is at most `max_stream_chunk_size` (128 KiB), which does not
depend on the segment size of the two nodes, and it can hold the live records of several segments.
The schema table of a stream chunk lists the column mapping of each schema version of its records,
so the receiving node gets the mappings that it needs with the records.

On the receiving node, a record stream sink on the shard of the tablet checks each chunk, adds the
column mappings of the chunk to the registry of its shard, and packs the records into full segments,
as compaction does. When the sink writes a segment, it adds the
records to the index and the segment to the compaction group of the records. When the tablet is in
split mode, the sink packs the records of each of the two groups into segments of their own.

When a stream fails, the sink drops the records in its buffers, and the segments that it wrote stay
in their groups. A roll-back of the migration erases these segments with the rest of the tablet.

Each sink holds two write buffers, so a shard receives at most
`tablet_streaming_write_concurrency_per_shard` streams at once. The `stream_records_sent`,
`stream_records_received` and `stream_records_superseded` metrics count the records of the streams.

## Measuring Performance

Two tests measure the cost of a logstor operation on one node, at two levels.

**`scylla perf-simple-query --logstor`** measures the whole read and write path - CQL, the
coordinator, the replica and logstor - against a logstor table. It is the same test that measures an
sstable backed table, so the baseline is the same command without the flag. Use it for the cost of
an operation as a workload sees it, and for the two storage engines side by side.

**`test/perf/perf_logstor`** drives a logstor directly - no CQL, no coordinator, no replica - and
measures the steps of a read and of a write both together and one at a time, so that a change to the
hot path can be attributed to the step it moved. Its tests, its options, how its steps add up and
what a run has to get right are in the comment at the top of
[test/perf/perf_logstor.cc](../../test/perf/perf_logstor.cc).

## On-Disk Format

This section describes the parts of the format and the purpose of each part. See these files for
the exact layout, the field types and the encodings:

- [replica/logstor/ondisk.hh](../../replica/logstor/ondisk.hh) for the headers, the record frame
  and the schema table.
- the `chunk_builder` comment in
  [replica/logstor/write_buffer.hh](../../replica/logstor/write_buffer.hh) for the layout of a
  chunk.
- [replica/logstor/erased_ranges.hh](../../replica/logstor/erased_ranges.hh) and
  [replica/logstor/erased_ranges.cc](../../replica/logstor/erased_ranges.cc) for the erased range
  file.

### Files

Each shard keeps its segments in large files (default 32MB), named
`logstor-{shard}-Data-{file_id}.db`. A file holds a fixed number of segments, and logstor
pre-formats the file (fills it with zeros) before use.

### Erased Ranges

Each shard keeps the erases whose records can still be on disk in
`logstor-{shard}-Erase.db`, next to its segment files. The shard rewrites the file whole on every
erase, through `logstor-{shard}-Erase.db.tmp`, which replaces it once it is durable, so a crash
leaves either version.
When the file is missing, the shard has no erased ranges. When the file does not parse, has a format
version that this release does not read, has a CRC that does not match, or has erased ranges of a
table that overlap or are not in order, the shard does not start.
The file holds these parts, in this order:

- the **header**, which identifies the file and its format version, and gives the number of erased
  ranges and the sequence floor. The sequence floor is the highest sequence of every erased range
  that the shard ever had, and the drop of an erased range does not lower it.
- the **erased ranges**, in the order of their table and then of their tokens. An erased range
  gives a table, an inclusive range of raw tokens and a segment sequence. It erases each record of
  the table in the range that is in a chunk with a `segment_seq` of at most that sequence. The
  erased ranges of a table do not overlap, because the shard keeps, for each token, only the
  highest sequence of the erases that cover it. So an erase splits or replaces the erased ranges
  under it, and the size of the file depends on the bounds of the erased token ranges and not on
  the number of erases.
- a **CRC32** of all the bytes before it.

Recovery leaves out each record that an erased range covers. It does not read a full segment when
the erased ranges cover the table and the tokens of its chunk header at the `segment_seq` of the
segment, because then they cover every record of the segment. The segment still counts as a chunk
on disk, so the erased ranges that cover it stay until the segment is written again.

### Segments

A segment is a fixed-size region of a file (default 128KB), and it is the unit of space that
logstor allocates, compacts and frees. A `log_segment_id` identifies a segment, and the id is an
index that maps to a file and to an offset in that file. A segment holds one or more chunks, and it
has one of two kinds:

- A **mixed** segment holds the records of user writes, from any table and compaction group. Each
  flushed write buffer appends one chunk to the segment.
- A **full** segment holds the records that compaction or the separator writes, from one table and
  token range, in a single chunk.

### Chunks

A chunk is the unit that logstor writes to a segment. A write buffer builds the chunk in memory,
and the chunk starts at a 4KB block boundary and is padded to a multiple of 4KB. A chunk holds
these parts, in this order:

- the **chunk header**, which identifies a valid chunk of a given format version, gives the segment
  kind and the sequence number of the segment, and holds the sizes and the CRCs of the parts that
  follow. In a full segment, the chunk header also gives the table and the token range of the
  records, so the size of the header depends on the kind. Recovery uses the sequence number to order
  segments. After its first chunk, a segment can still hold the chunks of an earlier use of the
  segment, and recovery identifies such a chunk by its sequence number before recovery checks the
  version and the flags.
- the **record frames**, one after the other.
- the **schema table**.
- zero padding to the block boundary.

The record frames and the schema table are the body of the chunk. The body CRC lets a reader find a
chunk whose header is durable but whose body was only partly written.

### Record Frames

A record frame holds one record and has these parts, in this order:

- the **frame header**, which gives the sizes of the parts that follow and the flags of the record.
- the **record header**, which holds the token, the timestamp, the table, the schema version and the
  partition key.
- the **record value**, which is the encoded partition.
- zero padding to a multiple of `ondisk::record_alignment`.

The value of a record is encoded and decoded by `encode_record_value()` and `decode_record_value()`
in [replica/logstor/record_value.hh](../../replica/logstor/record_value.hh). All other code copies
the value as bytes, for example compaction, the separator and tablet streaming.

For each record, the index holds a `record_location`, which points at the start of the record frame
and gives the frame size, so one read at that location returns the whole record. The position of a
chunk is a `segment_position`, which holds the segment and the offset but no size. To get the
location of a record, logstor adds the offset of the record frame in the chunk to the
`segment_position` of the chunk.

The sizes of the parts of a frame are named consistently throughout the code, since several of
them are otherwise easy to confuse:

| Name | Bytes |
|------|-------|
| `header_size`  | The serialized `record_header`: its fixed part plus `key_size`. |
| `value_size`   | The serialized `record_value`. Stored in the frame header. |
| `record_size`  | `header_size + value_size`, the record without its frame header. This is what `max_record_size()` bounds. |
| `frame_size`   | `record_frame_header_size + record_size`, the frame without its padding. This is what `record_location::size` holds. |
| `records_size` | All the frames of one chunk, their padding included. Stored in the chunk header. |
| `record_bytes` | The frame sizes of a set of records summed, their padding excluded. What a `segment_descriptor` and the `live_record_bytes` metric count. |
| `padded_record_bytes` | The frame sizes of a set of records summed, each with its padding to `record_alignment`. What the space level counts (`segment_manager::live_padded_record_bytes()`). |

### Schema Table

The schema table follows the record frames. It lists the column mapping of each schema version that
the records of the chunk were written under, once per version, so that a record written under an
older version can be decoded (see [Column Mapping Registry](#column-mapping-registry)). The mappings
are on disk because the schema history in the system tables keeps superseded versions only for a
while.

The body CRC covers the table. If the table of a chunk that passes the CRC check does not parse,
lists a mapping that does not parse, or does not list the version of a record of the chunk, the
segment scan fails. So recovery fails and the node does not start, and a compaction fails and keeps
its segments.
