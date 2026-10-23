# Object storage page cache

A keyspace with the `'disk_cache': 'pages'` storage option caches, on the
node's local disk, the byte ranges of its sstables which it reads from the
object store. See the [CQL extensions](../cql/cql-extensions.md) for the
option, and the [administration guide](../operating-scylla/admin.rst) for its
configuration and metrics. The code is in the files named
`*object_storage_page_cache*`, each of which starts with a comment explaining
its part. This document explains how the parts fit together.

## The tables

The cache is stored in two tables of the node-local `system_cache` keyspace,
whose writes skip the commitlog (`durable_writes = false`): the cache only
holds copies of what the object store holds, so losing recent writes in a
crash is harmless.

* `system_cache.pagecache`: the cached pages, with the key
  `((shard, sstable, component), offset)` and the page as a blob. The
  component is a `tinyint`, a fixed code of the sstable component (see
  `encode_component()`), in this table and in `pagecache_hits`. Each
  component of an sstable has a partition of its own: every lookup reads
  pages of one component, and the bloom filters keep it from reading the
  sstables of this table which hold only other components. Dropping the
  pages of an sstable takes a partition tombstone for each component.
* `system_cache.pagecache_hits`: a small row for each cached page, with the
  key `((shard, sstable), component, offset)` - all the rows of an sstable
  in one partition, since they are copied and deleted together - recording
  the page's size and when it was last hit. It is a separate table because
  it is rewritten on every hit, while the pages are written once; and
  counting the cache's bytes reads only this table.

Each shard's cache has a background fiber (`run_in_background()`). When the
node starts, it waits until the cache's tables are loaded, and counts the
cache's bytes (`recount_cache()`). Then it wakes up once a minute, or when the
cache must be counted again, and does the periodic work described below: it
recounts the cache when needed, and flushes `pagecache_hits`.

The count of the cache's bytes finds pages only through their rows in
`pagecache_hits`, so a page left without one would stay uncounted until its
sstable is deleted:

* A page's row in `pagecache_hits` is written before the page itself - a
  failure between the two writes leaves a row without a page, which is
  harmless - and the eviction of a page doesn't come between these two
  writes: pages are evicted only when their sstable is deleted, after the
  reads which cache its pages ended.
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
  only a few pages, as when nearly all reads hit it. Then a crash leaves
  without their rows only pages which flushes of `pagecache` in about the last
  minute before it wrote. `pagecache`
  itself is flushed only when its memtable fills: flushing it often would
  make its sstables small, and the compactions which merge them would
  rewrite the pages more times. The price is that a crash, since
  `system_cache` has no commitlog, loses all the pages in `pagecache`'s
  memtable - up to about 750 MB per shard in a benchmark - and reads then
  fetch them from the object store again. A clean shutdown flushes the
  memtable, and loses none.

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
background fiber, and waits for the writes in progress. After it, the cache
only serves reads of the pages which it holds: it caches no pages, records no
hits, and evicts no sstables - the pages of an sstable which is deleted later
are evicted when the node next starts, as orphans (see "Eviction").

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
aren't cached from the object store.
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
which are flushed later, in the background.

## Eviction

* When an sstable is deleted, its pages are evicted
  (`object_storage_base::destroy()`), before its objects are deleted.
* When the node starts, after loading the sstables, each shard evicts the
  pages of sstables which no longer exist on it - for example, after a crash
  between deleting an sstable and evicting its pages, or when an sstable was
  deleted during shutdown, after the cache was drained
  (`sstables_manager::evict_orphans_from_page_cache()`). The startup
  doesn't wait for the cache to be recounted without these pages - a count
  scans all of the shard's `pagecache_hits`, which may take minutes in a
  large cache - but the background fiber recounts it.

The cache has no size limit: no page is evicted for other reasons, so the
cache holds the pages which were read of every sstable until the sstable is
deleted.

Each shard counts the bytes in its cache in memory, adding a page's size
when it is cached, and subtracting the sizes of an sstable's pages when it
evicts the sstable - it counts the pages of each sstable. A page which is
cached twice - for example, by two reads at once - is counted twice. The
bytes are counted by a scan of `pagecache_hits`, in the background
(`recount_cache()`), only when the node starts, and after it evicted the
orphans - and the evictions, which subtract the pages they evict from the
count, wait for the scan, which may have counted these pages.

## Migrating tablets

When a tablet moves between shards of the same node, its sstables are cloned
by reference, keeping their sstable id, so the pages which the old shard
cached are copied to the new shard's cache, before the clones are loaded
(`storage_service::clone_locally_tablet_storage()`). The old shard's sstables
are held until then: a compaction on the old shard which ends after the clone
would otherwise delete them, evicting their pages before they are copied, and
the clones would start uncached on the new shard. The copy is best-effort: its
failure doesn't fail the migration, and the pages which weren't copied are
read again from the object store. When a tablet moves to another node, the new
node starts with an empty cache, and the old node evicts its pages when it
deletes its sstables.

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
