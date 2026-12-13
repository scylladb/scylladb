# Object storage page cache

A keyspace with the `'disk_cache': 'pages'` storage option caches, on the
node's local disk, the byte ranges of its sstables which it reads from the
object store. See the [CQL extensions](../cql/cql-extensions.md) for the
option, and the [administration guide](../operating-scylla/admin.rst) for its
configuration and metrics. The code is in the files named
`*object_storage_page_cache*`, each of which starts with a comment explaining
its part. This document explains how to use the cache, how the parts fit
together, and what its metrics tell.

## Using the cache

A keyspace on object storage (which must use tablets) uses the cache if it has
the option:

```cql
CREATE KEYSPACE ks
    WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 3 }
    AND STORAGE = { 'type' : 'S3', 'endpoint' : '...', 'bucket' : '...', 'disk_cache' : 'pages' }
    AND TABLETS = { 'enabled' : true };
```

`ALTER KEYSPACE` can add or remove the option later: storage options which
don't mention it keep it, and `'disk_cache': 'none'` removes it. The cache has
no size limit: a page stays in it until its sstable is deleted, or until `ALTER
KEYSPACE` removes the option (see "Eviction" below). Only the user's reads add
pages to the cache:
a `SELECT ... BYPASS CACHE` - say, of a full scan, which would otherwise fill
the cache with pages which won't be read again - reads the pages which are
cached but doesn't add any. Memtable flushes cache the sstables they write only
for the tables for which the cluster config option
`object_storage_page_cache_populate_on_flush` is true (see "Caching on flush"
below). The [administration guide](../operating-scylla/admin.rst) describes
all of these, and how much disk space the cache takes.

## The tables

The cache is stored in two tables of the node-local `system_cache` keyspace,
whose writes skip the commitlog (`durable_writes = false`): the cache only
holds copies of what the object store holds, so losing recent writes in a
crash is harmless. For the same reason, a snapshot or backup of all
keyspaces leaves out `system_cache` (naming it explicitly still snapshots
it), and its tables are never backed up incrementally: their snapshots would
keep on the local disk the pages which the cache evicts, until the snapshot
is cleared, and a backup would upload them.

* `system_cache.pagecache`: the cached pages, with the key
  `((shard, sstable, component), offset)` and the page as a blob. The
  component is a `tinyint`, a fixed code of the sstable component (see
  `encode_component()`), in this table and in `pagecache_hits`. Each
  component of an sstable has a partition of its own: every lookup reads
  pages of one component, and the pages which a compaction or a flush copies
  to the cache are written to an sstable of this table for each component
  (see "Copies without memtables"), which the bloom filters then keep the
  lookups of the other components from reading. Dropping the pages of an
  sstable takes a partition tombstone for each component.
* `system_cache.pagecache_hits`: a small row for each cached page, with the
  key `((shard, sstable), component, offset)` - all the rows of an sstable
  in one partition, since they are copied and deleted together - recording
  the page's size and when it was last hit. It is a separate table because
  it is rewritten on every hit, while the pages are written once; and
  counting the cache's bytes reads only this table.

Each shard's cache has a background fiber (`run_in_background()`). When the
node starts, it waits until the cache's tables are loaded, and counts the
cache's bytes (`recount_cache()`). Then it wakes up every 10 seconds, or when
the cache must be counted again, and does the periodic work described below:
it recounts the cache when needed, flushes `pagecache_hits`, and starts the
compactions of `pagecache`, one at a time.

The count of the cache's bytes finds pages only through their rows in
`pagecache_hits`, so a page left without one would stay uncounted until its
sstable is deleted:

* A page's row in `pagecache_hits` is written before the page itself - a
  failure between the two writes leaves a row without a page, which is
  harmless - and the eviction of a page doesn't come between these two
  writes: pages are evicted only when their sstable is deleted, after the
  reads which cache its pages ended. The pages which a compaction or a
  flush copies are added in an sstable after the sstable of their rows (see
  "Copies without memtables").
* A crash loses what the memtables hold, and when memtables take too much
  memory, the largest is flushed - almost always `pagecache`'s - so the rows
  of `pagecache_hits` could stay in memory for long, while their pages were
  flushed. So once a minute, the background fiber flushes `pagecache_hits` if
  pages were cached since it was last flushed, and `pagecache`'s memtable was
  sealed, to be flushed, after the first of them was cached
  (`flush_if_needed()`).
  Flushing it at other times would protect no page - until `pagecache`'s
  memtable is flushed, a crash loses the pages in it along with their rows -
  and would write tiny sstables, and compact them, even when the cache writes
  only a few pages, as when nearly all reads hit it. After the flush, the
  fiber records in `system.scylla_local`, through the commitlog, a timestamp
  taken before it: the rows of the pages written before it are flushed. A
  page is written after its row, with a later timestamp, so a crash leaves
  without their rows only pages written after this timestamp - which flushes
  of `pagecache` in about the last minute before it wrote. `pagecache`
  itself is flushed only when its memtable fills: flushing it often would
  make its sstables small, and the compactions which merge them would
  rewrite the pages more times. The price is that a crash, since
  `system_cache` has no commitlog, loses all the pages in `pagecache`'s
  memtable - up to about 750 MB per shard in a benchmark - and reads then
  fetch them from the object store again. A clean shutdown flushes the
  memtable, and loses none.
* After a crash, the cache adds the rows of such pages: `drain()` flushes
  both tables, and then records a clean shutdown of each shard in
  `system.scylla_local` - unless the shard was still looking for the pages
  which an earlier crash left without rows (see below), so that its next
  startup looks again. When the cache starts, before it adds any page, its
  background fiber deletes the record (`check_clean_shutdown()`) - so a
  crash after that isn't taken for a clean shutdown - and if it found none,
  it reads in the background, by the sstables' metadata of their newest
  writes, only the sstables of `pagecache` with writes since `pagecache_hits`
  was last flushed - normally a few small ones - and looks up the rows of the
  pages written since then (`reconcile()`). A page without a row gets one,
  without a hit, so that it is counted. Until then, the flushes record no
  timestamps. When a tablet moves to another shard before its old shard did
  this, the copy of its pages (see "Migrating tablets") adds their missing
  rows in the same way. The record and its deletion are flushed at once: the
  system keyspace's commitlog may not have been replayed when the cache
  starts, and a crash of the machine may lose its last writes. The
  timestamps aren't flushed - a crash which loses the last write of one
  leaves an older one, which only makes `reconcile()` read more - so
  `reconcile()` reads them only after the commitlog of the system tables is
  replayed (`system_tables_replayed()`). If the clock went back since they
  were recorded, they are lowered then, to a timestamp before the cache's
  first write since it started.

Both tables use the `fixed_shard_partitioner`, which puts the `shard` column
in the high bits of the token, so each shard's cache - the cache of the
sstables it owns - is stored on that shard, and is a contiguous range of
tokens. Each shard reads and writes only its own cache. Their row cache is
disabled (the pages are cached in memory by the user tables' own caches), and
their tombstones are dropped immediately. `pagecache` isn't compressed: most
of its pages are compressed chunks already, or encrypted.

After the node restarts with fewer shards, the partitions of the shards which
no longer exist are in the token range of the last shard. They are of no use
to any shard, so the last shard evicts them with the other orphans when the
node starts (see "Eviction"). Likewise, the pages of an sstable which another
shard owns after a restart are orphans on the shard which cached them.

The writes of a shard's cache - of the same rows, written, deleted and written
again - must be ordered by their timestamps: the tombstone which evicts a
page must be newer than the page, and older than the page when it is cached
again. So the cache takes its timestamps from `next_timestamp()`, which
increases on each shard even if the clock returns the same microsecond twice,
or goes back; and when the node starts, `skip_timestamps_past_tables()` moves
it past the newest timestamp in the tables' sstables.

Both tables use incremental compaction, without a space amplification goal.
Its estimate of the space amplification - the sizes of the smaller tiers,
relative to the largest - doesn't fit `pagecache`, whose pages are never
overwritten: a page is deleted by a tombstone, which is tiny, and may stay in
a small tier while the pages it deletes are compacted into the largest one.
(The pages which compactions and flushes copy are written to sstables of
their own, so their tombstones, applied to the memtable, meet them only in
compaction.) So each shard's cache compacts all of its `pagecache` sstables
itself, in a major compaction (`maybe_compact_pages()`), when no other
compaction of the table runs, and either:

* the sstables take more than `object_storage_page_cache_space_amplification_limit`
  (by default 1.2) times the disk space which the counted
  pages need - their bytes, times the disk space per byte which the output of
  the last such compaction took, over the bytes counted when it started (the
  overhead of the rows, which depends on the pages' sizes) - and at least 1
  MiB more; or
* less than 1% of the cache's bytes were added in 10 minutes, and at least
  10% of the sstables' disk space is outside their largest run - so the
  lookups of a cache which was filled and is now read read one sstable.

Unlike a user's major compaction, these compactions don't postpone the
regular compactions of the shard's other tables which merge fewer sstables
(`compaction::postpone_smaller_compactions`): they may run often - back to
back while the cache fills - and the user's tables shouldn't wait for them.

The [administration guide](../operating-scylla/admin.rst) explains these
choices, and the disk space which the cache takes.

`pagecache_hits` is compacted as little as possible: it is small, and it is
read mostly by scans of all of a shard's rows, so compacting it more would
cost at least as much as it saves. Below `min_threshold`, incremental
compaction would still compact each pair of its flushed sstables, so
`keyspace::make_column_family_config()` makes it enforce `min_threshold` for
this table.

The cache is reached through `sstables::object_storage_page_cache` (an
interface, so the sstables code doesn't depend on the code which reads and
writes tables), implemented by `db::object_storage_page_cache_table`. It
reads and writes the tables directly, rather than with internal CQL, for
the lookups and writes which reads of sstables make, and uses internal CQL
queries only for its scans of whole tables or sstables. A lookup is made
while an sstable read holds its permit of its reader concurrency semaphore,
so it must not wait on that semaphore, which could be waiting for the read:
an internal CQL query would wait there for admission - all the reads would
wait for their lookups, and their lookups for admission. So a lookup reads
the cache's table with the permit of the read which it serves, which was
already admitted (`lookup_permit()`), and the read's semaphore counts the
lookup's buffers as the read's memory. It must be the read's own permit, not
another permit of its semaphore: when the semaphore's reads use too much
memory, it lets only one permit proceed, and another permit would wait behind
it - possibly behind the very read which waits for the lookup. A lookup which
serves no read with a permit - such as a read of an index component through
the file which all the reads of an sstable share, or the lookup of which
pages are cached (`get_page_hits()`) - reads with a tracking-only permit of a
semaphore without limits, `database::object_storage_page_cache_semaphore()`,
which never waits. The results of `get_page_hits()` are counted in a memory
limiter of the cache's own: the read which asks may hold memory of the
database's, so if they waited for it too, such reads could wait for each
other forever.

On shutdown, `drain()` runs before the query processor stops: it stops the
background fiber and the cache's compaction of `pagecache`, and waits for the
writes in progress. After it, the cache only serves reads of the pages which
it holds: it caches no pages, records no hits, and evicts no sstables - the
pages of an sstable which is deleted later are evicted when the node next
starts, as orphans (see "Eviction").

## Pages

The cache holds an sstable component's bytes exactly as they are stored in
the object store - below the file I/O extensions, so the pages of an
encrypted sstable stay encrypted. A component is split into pages
(`object_storage_page_cache_geometry.hh`):

* a compressed Data component, in its compressed chunks - at the positions
  which its CompressionInfo lists, or, in the `mu` format, found in its bytes
  (see below);
* an encrypted Data component, in the encryption's 4 KiB blocks, because
  decryption needs whole blocks anyway;
* any other component - an uncompressed Data component, and the index
  components - in fixed 4 KiB pages.

The CompressionInfo of a compressed sstable of the `mu` format keeps only a
sample of the offsets of its chunks, so the cache finds its chunks in its
bytes: each chunk is framed by its length, at its start and at its end (see
`framed_chunk_codec`). Its index holds the stored positions of the chunks
(see `sstable::uses_physical_positions()`), so its readers read the Data by
its stored offsets, from the start of a chunk - and the cache finds where the
chunk ends, and the next one starts, from the chunk's header, as it reads
it. Reversed reads of such an sstable read its chunks one by one, mostly
backwards, so they know where a chunk ends, but not where it starts: they look
up in the cache the chunk which ends there
(`object_storage_page_cache::read_pages_backwards()`), and read the chunks which
aren't cached from the object store, in ranges which grow as described below.
(If the sstable is also encrypted, its pages are the encryption's 4 KiB
blocks, not its chunks, and its reversed reads read the Data through the
file described below - see `object_storage_base::file_page_cache()`.)

The Data component is read through a `data_source`
(`object_storage_page_cache_source.hh`), and the index components through a
`seastar::file` (`object_storage_page_cache_file.hh`) which uses the same
`data_source` - except for a scan of the Index component (of the formats before
BTI) from its start, which reads the `data_source` directly, as the reads of
Data do (`object_storage_base::maybe_make_page_cached_source()`). It reads the
cached pages of its range with a cursor, a mutation reader of
`system_cache.pagecache` which it keeps open from page to page - and between
pages of a query, when the querier cache saves the query's sstable reader - and
at the first page which isn't cached, reads all the rest of its range from the
object store with a single request - even if some of it is cached - and caches
the pages it reads which aren't cached already: it reads which of the following
pages of its range are cached from their rows in `pagecache_hits`, in batches,
so that caching a page again doesn't write it again, and count it twice. This
minimizes the number of requests, assuming that a request costs the same
regardless of its size. A read may skip forward - for example, between rows far
apart in a wide partition. A skip of up to a megabyte (`max_read_through_skip`)
continues with the same request, and caches the skipped pages too; after a
longer skip, the source closes the request, rather than download pages which
the read doesn't need, and continues from the cache, and with a new request at
the next page which isn't cached.

A reversed read - of a partition's rows in reverse order - reads the Data
backwards, in ranges which grow from 4 KiB to at most 128 KiB, and each of
these ranges which isn't cached costs a request: reading 10 MiB backwards
takes at least 80 requests, while reading it forwards takes one.

## Which reads populate the cache

Every read of an sstable of a `disk_cache` keyspace reads the cached pages,
but only the user's reads (`table::make_mutation_reader()`, directly or
through the row cache) without `BYPASS CACHE` add pages to the cache, and
record hits. This is the `sstables::populate_disk_cache` flag, which defaults
to `no`, so background reads - compaction, streaming, view building, and
opening an sstable - don't need to set it. A read which must not populate the
cache reads the index through a second set of index files, which don't
populate it, and doesn't use the in-memory caches of the index, which read
their misses through the populating files. So repair, streaming and view
building don't share the index pages in memory with the user's reads, or
with each other, as they do in a keyspace without the option: they read an
index page from the cache's disk if the cache has it, and otherwise from the
object store. The reader of sstables of the old `ka` and `la` formats, which
Scylla no longer writes, never populates the cache.

A read which misses caches the pages it reads before it returns them. The
cache's tables are written in the memory of user writes, in which a write
waits when it is full - say, because writes are faster than memtables are
flushed, or the cache's disk is full - so a read which caches pages then
waits for it too, as a write would - until the read's timeout, after which
the read returns its pages without caching them. (Reads of the index
components read through a file which all the reads of the sstable share,
which has no timeout, so they wait until there is memory.) A read which
finds its pages in the cache records their hits in `pagecache_hits`, whose
writes wait for memory in the same way - they are only memtable writes,
which are flushed later, in the background. The pages which compactions and
flushes copy don't use this memory (see "Copies without memtables").

## Eviction

* When an sstable is deleted, its pages are evicted
  (`object_storage_base::destroy()`), before its objects are deleted. When
  compaction deletes the sstables it compacted, the sstables it wrote already
  hold their cached data (see "Compaction-resistant caching" below).
* When `ALTER KEYSPACE` removes the `disk_cache` option, each shard evicts
  the pages of the keyspace's sstables, in the background
  (`sstables_manager::evict_table_from_page_cache()`). The sstables learn
  that they no longer cache pages from their table's storage handle
  (`table_storage_handle::caches_pages()`), which `ALTER KEYSPACE` changes
  while they are open - also for the index files which they opened when they
  did. Evicting all the pages of an sstable writes a partition tombstone for
  each of its cached components and one for its hits.
* When the node starts, after loading the sstables, each shard evicts the
  pages of sstables which no longer exist on it, or no longer cache pages -
  for example, after a crash between deleting an sstable and evicting its
  pages, when an sstable was deleted during shutdown, after the cache was
  drained, or when the `disk_cache` option was removed while the node was down
  (`sstables_manager::evict_orphans_from_page_cache()`). The startup
  doesn't wait for the cache to be recounted without these pages - a count
  scans all of the shard's `pagecache_hits`, which may take minutes in a
  large cache - but the background fiber recounts it.

The cache has no size limit: no page is evicted for other reasons, so the
cache holds the pages which were read of every sstable until the sstable is
deleted, or its keyspace no longer caches pages.

Each shard counts the bytes in its cache in memory, adding a page's size
when it is cached, and subtracting the sizes of an sstable's pages, from
their rows in `pagecache_hits`, when it evicts the sstable. A page which is
cached twice - for example, by two reads at once - is counted twice. The
bytes are counted by a scan of `pagecache_hits`, in the background
(`recount_cache()`), only when the node starts, and after it evicted the
orphans - and the evictions, which subtract the pages they evict from the
count, wait for the scan, which may have counted these pages.

## Compaction-resistant caching

Compaction replaces its input sstables with new ones, and deleting the inputs
evicts their pages. If the new sstables started with nothing cached, every
compaction would lose the cache of the data it compacts - so a workload which
writes, and therefore compacts, would keep losing its cache, and a major
compaction would drop all of it. So while compaction writes an output sstable,
it copies to the cache the pages of the output which hold data that was cached
in an input (`object_storage_page_cache_compaction.hh`). When the inputs are
deleted, the output already has their data cached. Until then, the cache
holds both - incremental compaction deletes its inputs while it runs, so this
is temporary and bounded.

Input and output pages don't correspond by their offsets - an output page holds
the merged data of all the inputs - but by the keys of their data. This must
be accurate to about a page, because when the cache holds a small part of the
data, its pages are scattered, so a neighbor of the right page is useless. So
the mapping isn't by when the pages are read and written - each input is read
ahead of the merged data which is written, by many pages - but by keys:

* For each input sstable, the reader tells, for each fragment (partition start,
  row, range tombstone change, partition end), where it starts in the Data
  component, through compaction's `read_monitor` of the sstable. Whether that
  position's page is cached is found in the sstable's rows of
  `pagecache_hits`, which are read alongside the reader, in batches - not from
  compaction's own reads, which read the cached pages only until the first page
  which isn't cached, and then read the rest of the sstable from the object
  store in one request. The rows also tell when the pages were last hit. The
  input keeps its fragments which were in cached pages ("hot"). The positions
  are data offsets, which the input maps to the stored offsets of the chunks
  which hold them, from CompressionInfo - except for a compressed sstable of
  the `mu` format, whose CompressionInfo doesn't keep the chunks' offsets:
  its reader tells the stored offset of the chunk where each fragment starts,
  and the input reads the rows of `pagecache_hits` of the stored bytes which
  the reader reads, before it decompresses them.
* For each output sstable, the writer tells the key and the offset of each
  fragment it writes, through compaction's `write_monitor`, and the fragment is
  hot if an input had a hot fragment with the same key (partition and position
  in it). The merged data is written in the order of its keys, and every input
  is read past a key before the data at that key is written - the merge needs
  the next fragment of every input to choose which is first - so the inputs and
  outputs only move forward, and keep little in memory.
* A page of the output's Data component (a compressed chunk, or 4 KiB of an
  uncompressed one) is copied if at least a 16th of its data is hot. (When
  the pages of a compressed component are 4 KiB - of an encrypted sstable -
  this decides its chunks, and the stored pages which hold a copied chunk are
  copied. The writer of a `mu` sstable tells the output the stored range of
  each chunk as it writes it, since its CompressionInfo doesn't keep them.)
  The cache
  knows which pages were read, but not which of their rows: a cached page of a
  large input holds about the same data as a page of the output, which should
  be copied - with the rows around its rows, such as rows which writes added -
  but a cached page of a small input, such as an sstable which a memtable
  flush wrote, whose rows are spread thinly over the keys, holds a range of
  keys which fills many pages of the output (about as many as the output is
  larger than the input), each with a few of its rows among many which weren't
  cached. Copying all of these would turn one cached page into tens or
  hundreds, for a read which probably needed one of its rows - and we don't
  know which. A read of a row also reads the data
  around it: a forward read reads from the start of the row's block in the
  partition's row index (or from the start of the partition, if it has no
  row index), a reversed read reads the whole block, and both parse the
  start of the row after the last one they return. The blocks of the output
  aren't those of the inputs, so when a page is copied, so are all the
  blocks with hot data in it, whole, with the start of the row after each.
* The sink which writes each of the output's components to the object store,
  below compression and the file I/O extensions, splits it into the pages in
  which reads cache it, and copies the pages to copy with
  `object_storage_page_cache::copied_pages_writer` (see "Copies without
  memtables"). A page which isn't decided
  yet - because the writer hasn't finished writing its data - waits in the
  sink until it is. The storage finds the output by the sstable's id, so the
  sstable needn't know about it.
* The index is copied too, so that a read of cached data needs no request to
  the object store at all: a partition's entries in the index are copied if its
  hot data is in Data pages which are copied. A partition usually ends before
  the page which holds its end is decided, so the decision about its index
  entries waits for the page. The Index component of a `me` sstable is read by
  intervals: a read reads the whole range of the Index between two of the
  Summary's entries - and the next range too, if the entry it looks for is the
  last in its range, to know where the partition ends. So the whole interval
  is copied if any of its partitions is hot, and so is the next interval if
  the last partition of a hot interval is hot; its pages wait in the sink until
  this is decided. (So the whole entry of a hot wide partition is copied,
  including its promoted index, even if only a few of its rows are hot.)
* The Partitions and Rows components of a BTI sstable are tries, which a read
  descends from the root to the key it looks for - and then to the next key,
  to know where its partition, or block of rows, ends. So the writer of each
  trie marks the keys whose data is hot, and the next keys, and tells the
  output the position of each node it writes whose subtree has a marked key
  - including the root - before writing the node; the page which holds the
  node is copied. (The marks are a generic feature of the trie writer: each
  key may have a 32-bit mark, which isn't written, and the writer tells its
  sink the largest mark in the subtree of each node it writes.) A key in
  Partitions is marked if its partition is hot; a key in Rows - the
  separator of a block of a partition's rows - if its block is copied; and the
  header of a partition's entry in Rows, which a read reads first, if the
  partition is hot. Whether a block is copied is decided at the end of the
  page in which it ends, or soon after, and whether a partition is hot when
  all of its blocks are, which may be after the partition ends - so the
  writer queues each entry until its mark is decided, as it queues them
  anyway until the positions of the data in a `mu` sstable are known. Each
  block's mark is decided, and passed to the writer, as soon as no page can
  copy the block any more - not when its partition ends - so neither the
  writer's queue nor the output hold the blocks of a large partition: about a
  page's worth of them.

A copied page gets the latest last hit of the input pages which made it hot,
so it looks as recently used as they were. If it got no last hit, it would
look older than every page which was hit, and if it got the current time,
data which was compacted again and again would always look recently used.

Most compactions compact data of which nothing is cached, so before a
compaction reads its inputs, it looks up whether any of them has a Data page
cached - and if none does, it doesn't track its inputs and outputs at all.

A failure to read `pagecache_hits` or to copy a page doesn't fail the
compaction: it only stops copying pages - and none of the pages of the
component whose copy failed are cached (see "Copies without memtables").
Resharding, which writes sstables of other shards, doesn't copy pages, and
neither does scrub, which may write its outputs interleaved rather than in the
order of their keys.

The copying is approximate, so the cache doesn't keep exactly what it held:

* Rows which were read only from an sstable much smaller than the compaction's
  output aren't kept. A cached page of an input holds a range of keys which
  fills about as many pages of the output as the output is larger than the
  input - so if it is more than 16 times larger, less than a 16th of each of
  these pages is hot, and none is copied. This happens when a small sstable,
  such as one which a memtable flush wrote, is compacted into much more data:
  mostly by a major compaction (or TWCS's compaction of a closed window), but
  also by a size-tiered compaction of more than 16 sstables, or by leveled
  compaction of a flush into L1, if L1 holds more than 16 times as much data.
  A size-tiered compaction of a few sstables of similar sizes, or leveled
  compaction from one level to the next, which holds 10 times as much data,
  doesn't. And because the sizes of sstables grow geometrically, sstables more
  than 16 times smaller than a compaction's output hold only a small part of
  its data (typically a few percent), though it is the newest data, which some
  workloads read more. A read of such a row misses the cache once after the
  compaction. A row which was read from a large input too is kept, because
  that input's cached page makes the output's page hot. Likewise, a hot page
  isn't copied if writes added to its range more than 15 times as much data as
  it had.
* Conversely, when the output is larger than an input by up to 16 times, a
  cached page of the input is copied as that many pages of the output (in
  size-tiered compaction, about as many as the compaction's inputs, and in
  leveled compaction from one level to the next, about 11), all with its last
  hit, though a read probably needed only one of them. Repeated compactions
  compound this, and nothing but the deletion of their sstables evicts the
  copies of pages which aren't read again; a row which is read again keeps
  about that many pages cached, rather than one.
* A copied page copies the whole row-index blocks with hot data in it, which
  a reversed read reads, though a forward read of a row reads only from the
  start of its block - so in a wide partition, a hot row may cost the cache
  up to a whole block (64 KiB by default) more than was cached. In a `me`
  sstable, the whole Index entry of a hot partition is copied, including all
  of its promoted index.
* Until the inputs are deleted, the cache holds both their pages and the
  copies. Incremental compaction deletes its inputs as it goes, but a
  compaction which deletes them only at its end can grow the cache by up to
  all of its hot data.
* The sink holds the output's pages in memory until it is decided whether
  to copy them - from the start of the row-index block being written, so
  at most about a block, except for a row larger than a block, which the
  sink holds whole (as the reader already holds it). The sink of a `me`
  sstable's Index holds the interval being written, between two of the
  Summary's entries, which includes the whole promoted index of a wide
  partition in it.
* A TWCS compaction of sstables which span several time windows splits their
  data by window, and writes the windows' outputs at once. The hot data of
  the inputs is matched with the data which the outputs write in the order of
  their keys, so when one output writes a later key than another, the hot
  data before that key is forgotten, and the other output doesn't copy its
  pages; such a compaction copies only part of the hot data.
* Reads go on during a compaction, and keep caching pages of its inputs, and
  recording hits of them - but each input fetches its rows of
  `pagecache_hits` in batches, ahead of where the compaction reads it, so it
  doesn't see the pages which are cached or hit behind that: such a page
  isn't copied, so a read of it misses the cache once after the compaction,
  and the copy of a page doesn't get such a hit, so it looks older than it
  is. With incremental compaction this lasts only
  briefly: each output sstable, once written, replaces the input sstables
  which the compaction exhausted, and reads then cache, and hit, its pages
  directly. A compaction which replaces its inputs only when it ends, such as
  a major compaction of a large table, may lose more.
* sstables which aren't written by compaction, or by a memtable flush with
  caching on flush enabled (see "Caching on flush" below) - by repair,
  streaming, or a tablet's migration to another node - start with nothing
  cached.

## Caching on flush

A workload which reads data soon after writing it would read it from the object
store after every memtable flush: memtables are flushed directly to the object
store. So with caching on flush, which is disabled by default, a flush caches
all the pages of the sstable which it writes, as it writes them, with the same
machinery as compaction-resistant caching: `make_page_cache_flush_output()`
makes an output, which the flush's write monitor gives the sstable writer,
whose data is all hot.

The flushed pages are cached as if they were hit when the flush started
(`make_page_cache_flush_output()`), as recently as the pages which reads hit
then. A table caches flushes only because its reads are mostly of data
written recently, so data written a minute ago is as likely to be read as data
read a minute ago.

It is enabled per table, by the `object_storage_page_cache_populate_on_flush`
cluster config option (default false), which a table may take from its own
setting, its keyspace's or the cluster's (see
[cluster config](cluster_config.md)). Each flush reads the option of its table,
through the cluster config manager, which is plugged into the cache after it
starts and unplugged before it stops
(`object_storage_page_cache_table::caches_flushes()`); while it isn't plugged
in - while the node starts and stops - flushes aren't cached. The cache logs,
on shard 0, when the option becomes true for a table, and when it becomes false
again.

The cost of caching on flush is local disk writes, which is why it is
disabled by default. The cache copies all the
data which flushes write, and since all the pages of the flushed sstables are
cached, compaction-resistant caching then copies the output of each compaction
of them as well. The cache's table is itself an LSM table, which writes each
byte it caches several times: when its memtable is flushed, and in its own
compactions, which rewrite it as evictions replace the cache's contents (see
its compaction strategy). So a keyspace on object storage writes to the local
disk several times as much as it would if it were on the local disk - in a
benchmark of a bulk load, about 2.6 times as much, and the load, until its
compactions finished, took more than twice as long. When the local disk can't
keep up, the cache slows the flushes down, as it would a keyspace on the local
disk: a flush writes the pages which it copies directly to sstables of the
cache's tables, at the pace of the local disk (see "Copies without
memtables"). Moreover, much of what is copied is wasted: in a benchmark of a
bulk load, most of the pages copied to the cache were evicted again, before
any read, when their sstable was compacted away. And the cache has no size
limit, while compaction copies the flushed pages to the sstables which it
writes, all of whose data is then cached - so the cache keeps all of the
table's data. Without caching
on flush, compaction still copies the pages which reads cached, so the cost
of the cache grows with what reads cache, rather than with all that is written.

So caching on flush suits workloads which mostly read data written recently -
such as a message queue, whose messages are read soon after they are written,
perhaps several times, or time series which read the last hours - and workloads
which can't tolerate the reads from the object store, and the slow warm-up, of
data right after it was loaded; it doesn't suit write-heavy workloads, bulk
loads, and workloads which write much more than they read back.

## Copies without memtables

The pages which a compaction or a flush copies to the cache aren't written
through memtables, as the pages which reads cache are, but directly to sstables
of the cache's tables (`object_storage_page_cache::copied_pages_writer`).
Through memtables, they could deadlock: the cache's tables are written in the
memory of user writes, in which a write waits when it is full, until flushes
free some. A flush which copies pages would wait for the memory which only it
can free, holding the permit which the other flushes need; and a flush may also
wait for its table's compactions, when the table has too many sstables
(`compaction_manager::maybe_wait_for_sstable_count_reduction()`), whose copies
would wait for that memory too.

The pages of each component come in offset order - the order of the keys of
both tables - so the copy of a component writes them, as they come, to two
sstables of one partition each: one of `pagecache_hits`, with the pages' rows,
and one of `pagecache`, with the pages (this is why each component has a
partition of its own in `pagecache`). It holds only the buffers of the two
sstable writers, whatever the size of the component, and if the local disk is
slower than the compaction or the flush, it slows them down. When the
component ends, the copy adds the two sstables to their tables, the one of
`pagecache_hits` first, so that no page is without its row. They are sealed
only then, so a crash before leaves nothing of them, and a failure deletes
them: either way, none of the component's pages are cached.

The cache counts the pages' bytes as they are written, and subtracts them if
they aren't cached after all. A count of the cache's bytes which starts in the
meantime doesn't read these pages, so it counts the pages which copies in
progress have written as if they were cached after it started.

Each copy adds two small sstables to the cache's tables for each component,
which the compactions of these tables merge.

## Migrating tablets

When a tablet moves between shards of the same node, its sstables are cloned
by reference, keeping their sstable id, so the pages which the old shard
cached are copied to the new shard's cache, before the clones are loaded
(`storage_service::clone_locally_tablet_storage()`). The old shard's sstables
are held until then: a compaction on the old shard which ends after the clone
would otherwise delete them, evicting their pages before they are copied, and
the clones would start uncached on the new shard. The copy is best-effort: it
is skipped, or stops, when the new shard's cache adds no pages
(`adds_pages()`), and its failure doesn't fail the migration; the pages which
weren't copied are read again from the object store. When a tablet moves to
another node, the new node starts with an empty cache, and the old node evicts
its pages when it deletes its sstables.

## Errors

A failure of the cache doesn't fail a read: a failure to read pages from the
cache is treated as a miss, and a failure to cache a page or to record a hit
is logged and ignored - though after a failure to cache a page, or a timeout
of its write, the read's source caches no more pages. The exception is a
lookup which fails because the read uses more memory than its semaphore allows
(`utils::memory_limit_reached`): the lookup reads with the read's permit (see
"The tables"), so this fails the read, as it would without the cache. And an
I/O error of the local disk, including a full disk, isolates the node, as it
does with any table on the local disk: the cache's tables go through Scylla's
usual disk error handling.

A cached page whose size isn't that of the page at its offset can't be a page
of its component: it is treated as missing, and a read which populates the
cache replaces it with the page which it reads from the object store.

A cached page is a copy, on the local disk, of bytes which the object store
holds, and may get corrupt. A reader of the Data which finds that a chunk
which it read through the cache fails its checksum reads the chunk again from
the object store (`storage::reread_data()`), and checks the chunk again: it
fails, as before, only if the chunk fails its checksum again. Only a reader
which populates the cache also replaces the cached pages which hold the
chunk, and only while the cache adds pages, which it doesn't while it starts
(see "The tables"). Otherwise - for example, after a read with
`BYPASS CACHE`, or compaction's read - the corrupt pages stay cached, and
later reads read the chunk again from the object store too, until a reader
replaces the pages or their sstable is deleted. The `errors` metric counts
these, as the operation `checksum`. This uses the checksums which the
sstables already have, and adds none: the checksum of each compressed chunk,
which every read checks, and the CRC component of an uncompressed sstable,
which only the reads which check the sstable's integrity check - compaction, scrub and streaming. User reads of an
uncompressed sstable, and reads of the index components, which have no
checksums, don't notice a corrupt page. Nor is a chunk read again if the
corrupt byte is in one of the lengths which frame a chunk of an encrypted
compressed sstable of the `mu` format: the reader finds that the chunk is
malformed before it checks its checksum, and fails the read, as it does
without the cache. (In an unencrypted `mu` sstable, whose pages are its
chunks, the cache checks a chunk's framing when it reads it, and reads a chunk
whose framing is corrupt from the object store, as if it weren't cached.)

The checks of an sstable's integrity, which a corrupt page in the cache would
fail although the sstable is intact, read from the object store instead
(`bypass_disk_cache`): validation computes the digests of the components, and
the checksums of uncompressed Data, from the object store, and so does
file-based streaming, which checks the checksums of the chunks of Data that it
sends. Opening an sstable of the "mu" format reads the footer of its Partitions
component through the cache, but if the footer fails to parse, reads it again
from the object store.

## Metrics

The [administration guide](../operating-scylla/admin.rst) lists the cache's
metrics, named `scylla_object_storage_page_cache_*`. They are per shard, and
each shard's cache is separate, so summing a metric over the shards gives the
node's. The counters are exported
only once they aren't zero (`set_skip_when_empty()`): every node has a cache,
and a node without a keyspace with `disk_cache` exports only its gauges. This
section explains what they tell, together.

### Does the cache help?

* The **hit ratio** of the reads which may populate the cache is
  `hits / (hits + misses)`, both with `reads="populating"`. These count pages,
  not requests: a page is a miss if it wasn't cached - or if it followed a
  page which wasn't cached, in the same read, which fetched the rest of its
  range from the object store with one request (see "Pages" above).
* `object_reads` is the requests which the reads through the cache sent to the
  object store: the requests which the cache didn't save. The object storage
  client's `scylla_object_storage_total_read_requests` counts all of the
  node's requests, including those which don't read through the cache, such
  as the reads of the small components of an sstable when it is opened.
* `object_read_bytes / object_reads` is the average size of a request: large
  requests are of scans and reads of large partitions, which read the rest of
  their range with one request after a miss.
* The per-table `scylla_column_family_page_cache_*` metrics, when per-table
  metrics are enabled, show which tables' reads hit or miss.

### How large is the cache?

* `bytes` is the bytes in the cache. The cache has no size limit, so it holds
  every page which was cached until its sstable is deleted, which
  `evictions{reason="sstable_deleted"}` counts. Its tables take more disk space
  than this (see the administration guide).

### What the cache costs

* `compaction_copied_bytes` is the bytes which compactions copied to the cache,
  because they held data which was cached in their input sstables (see
  "Compaction-resistant caching"), and `flush_copied_bytes`, the bytes which
  memtable flushes cached (see "Caching on flush"). The cache writes these to
  the local disk, besides the pages which reads cache - and its own tables
  write each byte several times, in their flushes and compactions.

### Is the cache healthy?

* `errors`, by operation, counts the failures of the cache, which don't fail
  any read but are logged: they should be zero.
* `unwritten_pages` counts the pages which weren't cached because the cache was
  starting (see "The tables").
* `bypasses` counts reads which couldn't use the cache; they are expected to be
  rare.
