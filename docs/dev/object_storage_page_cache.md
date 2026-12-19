# Object storage page cache

A keyspace created with the `'disk_cache': 'pages'` storage option caches, on
the node's local disk, the byte ranges of its sstables which it reads from the
object store. See the [CQL extensions](../cql/cql-extensions.md) for the
option, and the [administration guide](../operating-scylla/admin.rst) for its
configuration and metrics. The code is in the files named
`*object_storage_page_cache*`, each of which starts with a comment explaining
its part. This document explains how to use the cache, how the parts fit
together, and what its metrics tell.

## Using the cache

A keyspace on object storage (which must use tablets) uses the cache if it is
created with it:

```cql
CREATE KEYSPACE ks
    WITH REPLICATION = { 'class' : 'NetworkTopologyStrategy', 'replication_factor' : 3 }
    AND STORAGE = { 'type' : 'S3', 'endpoint' : '...', 'bucket' : '...', 'disk_cache' : 'pages' }
    AND TABLETS = { 'enabled' : true };
```

`ALTER KEYSPACE` can add or remove the option later. The cache of
each node is limited by the cluster config option
`object_storage_page_cache_size_in_mb` (default 10 GiB), divided equally among
its shards. Only the user's reads add pages to the cache:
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
  `((shard, sstable, component), offset)` and the page as a blob. Each
  component of an sstable has a partition of its own: every lookup reads
  pages of one component, and the pages which a compaction or a flush copies
  to the cache are written to an sstable of this table for each component
  (see "Copies without memtables"), which the bloom filters then keep the
  lookups of the other components from reading. Dropping the pages of an
  sstable takes a partition tombstone for each component.
* `system_cache.pagecache_hits`: a small row for each cached page, with the
  key `((shard, sstable), component, offset)` - so the rows of a component are
  in the same order as its pages - recording the page's size and when it was
  last hit. It is a separate table because it is rewritten on every hit, while
  the pages are written once; and because counting the cache's pages, and how
  long ago they were hit, then reads this small table, and only one page of each
  cached component.

The count of the cache's bytes finds pages only through their rows in
`pagecache_hits`. An eviction pass (see "Eviction") reads both tables, so it
corrects the differences between them: it counts a page without a row, and
gives it one if it keeps the page; and it stops counting a row without a page,
and deletes it. A page which is cached again is counted again; if that happens
during a pass, the pass drops the older copy which it reads, and stops counting
it. Between these passes, the cache avoids such differences:

* A page's row in `pagecache_hits` is written before the page itself. The pages
  which a compaction or a flush copies are added in an sstable after the
  sstable of their rows (see "Copies without memtables"). So a failure between
  the two writes leaves a row without a page, which makes the cache evict
  earlier, rather than a page which isn't counted. A pass which starts
  between these writes leaves the row (`writes_in_progress`).
* If a component has rows but no pages, no pass reads it. So
  `recount_cache()`, which runs before each eviction pass, looks for such
  components, doesn't count their rows, and deletes them.
* A crash loses what the memtables hold, and when memtables take too much
  memory, the largest is flushed - almost always `pagecache`'s - so the rows
  of `pagecache_hits` could stay in memory for long, while their pages were
  flushed. So once a minute, the background fiber flushes `pagecache_hits` if
  `pagecache`'s memtable was sealed, to be flushed, since `pagecache_hits` was
  last flushed, and pages were cached since then (`flush_if_needed()`).
  Flushing it at other times would protect no page - until `pagecache`'s
  memtable is flushed, a crash loses the pages in it along with their rows -
  and would write tiny sstables, and compact them, even when the cache writes
  only a few pages, as when nearly all reads hit it. After the flush, the
  fiber records in `system.scylla_local`, through the commitlog, a timestamp
  taken before it: the rows of the pages written before it are flushed. A
  page is written after its row, with a later timestamp, so a crash leaves
  without their rows only pages written after this timestamp - which flushes
  of `pagecache` in about the last minute before it wrote. `pagecache`
  itself is flushed only when its memtable fills, and when an eviction pass
  starts: flushing it often would make its sstables small, and the
  compactions which merge them would rewrite the pages more times.
  The price is that a crash, since `system_cache` has no commitlog,
  loses all the pages in `pagecache`'s memtable - up to about 750 MB per
  shard in a benchmark - and reads then fetch them from the object store
  again. A clean shutdown flushes the memtable, and loses none.
* After a crash, the cache adds the rows of such pages: `drain()`
  flushes both tables, and then records a clean shutdown of each shard in
  `system.scylla_local`. When the cache starts, before it adds any page, its
  background fiber deletes the record (`check_clean_shutdown()`) - so a
  crash after that isn't taken for a clean shutdown - and if it found none,
  it reads in the background, by the sstables' metadata of their newest
  writes, only the sstables of `pagecache` with writes since `pagecache_hits`
  was last flushed - normally a few small ones - and looks up the rows of the
  pages written since then (`reconcile()`). A page without a row gets one,
  without a hit, so that it is counted, and evicted first - and
  `pagecache_hits` is then flushed. Until then, the flushes record no
  timestamps. When a tablet moves to another shard before its old shard
  did this, the copy of its pages (see "Migrating tablets") adds their
  missing rows in the same way. The record and its deletion are flushed at
  once: the system keyspace's commitlog may not have been replayed when the
  cache starts, and a crash of the machine may lose its last writes. The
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
their tombstones are dropped immediately.

Both tables use incremental compaction, without a space amplification goal.
Its estimate of the space amplification - the sizes of the smaller tiers,
relative to the largest - doesn't fit `pagecache`, whose pages are never
overwritten: when an sstable is deleted, the pages of each of its components
are deleted by one tombstone, which is tiny, and may stay in a small tier while
the pages it deletes are compacted into the largest one. (The pages which
compactions and flushes copy are written to sstables of their own, so their
tombstones, applied to the memtable, meet them only in compaction.) So each
shard's cache compacts all of its `pagecache` sstables itself, in a major
compaction (`maybe_compact_pages()`, `compact_pages()`), when:

* the cache is over its limit. This compaction is also what evicts pages: see
  "Eviction"; or
* the sstables take more than `object_storage_page_cache_space_amplification_limit`
  (by default 1.2) times the disk space which the counted
  pages need - their bytes, times the disk space per byte which the output of
  the last such compaction took, over the bytes which it kept (the
  overhead of the rows, which depends on the pages' sizes) - and at least 1%
  of the cache's limit more. This is the space of the pages of deleted
  sstables: pages which were evicted because the cache was full leave none; or
* less than 1% of the cache's bytes were added in 10 minutes, and at least
  10% of the sstables' disk space is outside their largest run - so the
  lookups of a cache which was filled and is now read read one sstable.

The last two wait until no other compaction of the table runs, unless the local
disk is almost full. Unlike a user's major compaction, none of them waits for
the shard's only slot for maintenance operations
(`compaction::take_maintenance_slot`), which a user's major compaction may hold
for hours. Nor do they postpone the regular compactions of
the shard's other tables which merge fewer sstables
(`compaction::postpone_smaller_compactions`): they may run often, and the user's
tables shouldn't wait for them. The
[administration guide](../operating-scylla/admin.rst) explains these choices,
and the disk space which the cache takes.

The cache is reached through `sstables::object_storage_page_cache` (an
interface, so the sstables code doesn't depend on the code which reads and
writes tables), implemented by `db::object_storage_page_cache_table`. It
reads and writes the tables directly, rather than with internal CQL, for
the lookups and writes which reads of sstables make, and uses internal CQL
queries only for its scans of whole tables or sstables. A lookup is made
while an sstable read holds its permit of its reader concurrency semaphore,
so it must not wait on that semaphore, which could be waiting for the read:
an internal CQL query would wait there for admission - all the reads would
wait for their lookups, and their lookups for admission - and even a lookup
which skips admission would wait there for memory, when the semaphore's
reads use too much memory, and let only one of them proceed - possibly the
one waiting for the lookup. So the lookups read with permits of a semaphore
without limits, `database::object_storage_page_cache_semaphore()`, which
never waits; the pages which a read keeps, and the memory of its lookups'
readers, are charged to its own permit, without waiting either - so its
semaphore counts them when it decides whether to admit other reads.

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

The Data component is read through a `data_source`
(`object_storage_page_cache_source.hh`), and the index components through a
`seastar::file` (`object_storage_page_cache_file.hh`) which uses the same
`data_source` - except for a scan of the Index component (of the formats
before BTI) from its start, which reads the `data_source` directly, as the
reads of Data do (`object_storage_base::maybe_make_page_cached_source()`). It reads the cached pages of its range with a cursor, a
mutation reader of `system_cache.pagecache` which it keeps open from page to
page - and between pages of a query, when the querier cache saves the
query's sstable reader - and at the first page which isn't cached, reads all the rest of its range from the
object store with a single request - even if some of it is cached - and
caches the pages it reads which aren't cached already: it reads which of the
following pages of its range are cached from their rows in `pagecache_hits`, in batches,
so that caching a page again doesn't write it again, and count it twice.
This minimizes the number of requests, assuming that a request costs the
same regardless of its size. A read may skip
forward - for example, between rows far apart in a wide partition. A skip of
up to a megabyte (`max_read_through_skip`) continues with the same request,
and caches the skipped pages too; after a longer skip, the source closes the
request, rather than download pages which the read doesn't need, and
continues from the cache, and with a new request at the next page which
isn't cached.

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
their misses through the populating files. The reader of sstables of the old
`ka` and `la` formats, which Scylla no longer writes, never populates the
cache.

A read which misses caches the pages it reads before it returns them. The
cache's tables are written in the memory of user writes, in which a write
waits when it is full - say, because writes are faster than memtables are
flushed, or the cache's disk is full - so a read which caches pages then
waits for it too, as a write would - until the read's timeout, after which
the read returns its pages without caching them. (Reads of the index
components read through a file which all the reads of the sstable share,
which has no timeout, so rather than wait for memory, they don't cache the
pages which they read while it is full.) The hits are
recorded in the background,
so a read which finds its pages in the cache doesn't wait. Nor do the pages
which compactions and flushes copy use this memory (see "Copies without
memtables").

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
  each of its cached components and one for its hits. How many pages and bytes
  each sstable has in the cache is counted in memory, so evicting it doesn't
  read its rows.
* When the node starts, after loading the sstables, each shard evicts the
  pages of sstables which no longer exist on it, or no longer cache pages -
  for example, after a crash between deleting an sstable and evicting its
  pages, or when the `disk_cache` option was removed while the node was down
  (`sstables_manager::evict_orphans_from_page_cache()`). The startup
  doesn't wait for the cache to be recounted without these pages - a count
  scans all of the shard's `pagecache_hits`, which may take minutes in a
  large cache - but the background fiber recounts it.
* When a shard's cache grows beyond its share of
  `object_storage_page_cache_size_in_mb`, it evicts the pages which were least
  recently hit, approximately, until it holds 85% of its limit (see below).
* When the node's local disk is almost full, the cache shrinks below its
  configured size (`apply_disk_space()`). At `critical_disk_utilization_level`
  the node rejects user writes and drains all compaction, so the cache couldn't
  evict pages then, or free the space of deleted ones: both take a
  compaction. So the cache acts before that: shard 0 listens
  to every poll of the disk space monitor, and tells every shard's cache of
  the disk's usage. When the utilization is within 5 points of the critical
  level, a shard adds no pages, and lowers its limit below the bytes it
  holds by its share of the space used beyond that point - again at most
  once a minute, while compaction frees the space of the evicted pages,
  which otherwise would evict the whole cache before the first evictions
  free anything. If this happens while the cache is already evicting pages, it
  evicts more (see below). While its limit is lowered, it also flushes
  `pagecache` once a minute, if sstables were evicted: only after a flush can
  compaction drop their pages.
  2 points lower, it adds pages again, up to the lowered
  limit, and 4 points lower, its configured size applies again - so a disk
  whose utilization hovers around one of these points doesn't switch the
  cache back and forth on every poll. When the node starts, a shard lowers
  its limit only after it counted its bytes: until then it doesn't know how
  much it holds, and it only stops adding pages. The filter of pages hit in
  a pass stays sized for the configured size.

### Eviction by compaction

When the cache is over its limit, it starts an eviction pass: a major compaction
of all of the shard's `pagecache` sstables, which doesn't write the pages that
it evicts to its output (`compact_pages()`, `evicting_reader`). It is one
sequential pass over the cache, which both chooses the pages and frees their
disk space. The alternative, writing a tombstone for each evicted page, needs a
compaction later anyway to free the space.

No tombstones are needed for the pages which a pass drops. If an sstable which
the compaction didn't read has an older copy of such a page, the page is just
still cached, which is harmless, because a page never changes.

The compaction frees disk space as it goes: each time it read whole input
sstables of about 1 GB, it completes its output sstable, and deletes the inputs
(see `compaction_descriptor::filter`). So it doesn't need free space for another
copy of the cache. But sstables which have keys from the whole token range,
such as those which memtable flushes wrote, are deleted only when it ends.

A pass rewrites the pages which it keeps. To rewrite them fewer times, it evicts
15% of the cache: the cache shrinks to 85% of its limit (`eviction_target()`),
and grows back to the limit before the next pass. So it holds 92.5% of its limit
on average, and each byte evicted costs writing about six bytes which are kept.
A lower target would rewrite fewer bytes per byte evicted, but it evicts pages
which are still read: they miss, are cached again, and must be evicted again. In
scaled-down benchmarks of point reads of more data than the cache holds, a
target of 75% missed more than a target of 83% to 90%, and wrote more to the
local disk; a target of 90% passed more often, and wrote more, than 83% to 85%.

#### Which pages are evicted

First the pages which were never hit since they were cached, starting with
those cached longest ago, and then those which were hit, starting with those
last hit longest ago. A pass reads the pages in the order of their keys, not
of their ages, so it needs a cutoff: it evicts the pages which were last hit - or,
if they were never hit, cached - before it. It chooses the cutoff from a histogram of
the pages' ages, so that the older pages add up to what it needs to evict.

* The pass first counts the pages and their ages (`recount_cache()`), by
  scanning the shard's `pagecache_hits`. The previous pass also counted them, but
  most pages may have been hit since then - for example, if a scan filled the
  cache, and it was then read for hours before its limit was lowered. The rows
  are much smaller than the pages, which the pass reads and writes anyway.
  If this count is a little lower than the one which started the pass - say,
  because pages were cached again, and counted twice - the pass still evicts
  pages, unless the cache holds less than 85% of its limit: otherwise it would
  rewrite all of the cache without evicting any, and the cache would be over
  its limit again in a moment.
* The compaction reads each page's last hit from `pagecache_hits`, along with
  the pages: the rows of each component are in the same order as its pages. When
  a page was cached is the timestamp of its write or of its row's, the earlier of
  the two. The row's is usually slightly earlier, but it is later if a pass wrote
  the row because it was missing. A page without a row, as a crash may leave, was
  never hit. The pass deletes the rows of the pages which
  it evicts.
* While the pass runs, more pages are cached and hit, and the limit may change.
  So each time it reads 1/256 of the cache, it chooses the cutoff again,
  by how much it still needs to evict, and the ages of the pages which it
  didn't read yet (`choose_cutoffs()`). It stops evicting when the cache is
  down to its target.

#### Stopping a pass and starting again

If the limit is lowered when a pass already read most of the cache, the pass can
only evict pages from the rest - which would evict pages hit recently, after it
kept pages which weren't. So if a pass read more than half of the cache, and can
keep less than half of the fraction of the remaining pages which it planned to
keep when it started, it stops, and another pass starts, which chooses from all
the pages (`advance_pass()`). It doesn't stop if the pages which it planned to
evict just happen to be among the remaining ones, as when a scan cached a large
sstable. A pass which is almost done, with less than 1/8 of the cache left,
doesn't stop either. A compaction which started for another reason, when the
cache wasn't over its limit, evicts nothing, so it also stops if the cache is
over its limit now.

Stopping is cheap, and safe at any point, as when a user stops any major
compaction: the inputs which were already replaced stay replaced by complete
output sstables, so their space stays free. Only the incomplete output sstable
is lost, and the inputs which weren't replaced stay whole. So pages which were
dropped from them are still cached, although their rows in `pagecache_hits` were
already deleted. The next pass counts them as it reads them. So after a pass
which evicted pages didn't complete - because it stopped, failed, or was stopped
by a user - another one always starts, although the cache may not seem to be over
its limit. This one doesn't stop itself, so the sstables which are deleted only
when a pass ends are eventually deleted. If the node shuts down first, it records
that a pass is needed, in its record of a clean shutdown (see "The tables"),
and the pass starts when the node starts again. (After a crash, the cache may exceed its
limit by these pages, until its next pass.)

When memtables take too much memory, a pass doesn't wait for it, so it doesn't
write the rows of such pages. Its own count includes them, but counting the rows
again would miss them. So then the next pass starts with the count of this one,
and with its ages of the pages, instead of calling `recount_cache()`. If these
ages are too old for choosing which pages to evict, the pass stops, and the one
after it counts them again. If the rows are counted before that for another
reason - because evicting an sstable failed - another pass starts, as after an
incomplete one.

#### When pages are hit, or cached, too fast

If pages are hit after their ages were counted, a pass may evict too little. If
two passes in a row left the cache over its limit, and the pages which were hit
are more than the cache's target, the next pass evicts pages regardless of
their hits. This keeps the cache within its limit even if all of its pages are
hit all the time.

Pages may also be cached faster than a pass evicts them - by a scan without
`BYPASS CACHE`, which reads all of a large table's pages once. Evicting the pages
which reads hit wouldn't help then, as more of the scan's pages would take their
place. So:

* While the cache is more than 10% over its limit, pages which were never hit
  aren't cached (they are counted in `overflow_unwritten_pages`), so the cache
  stops growing. Such a page is cached when it is read again, once the cache is
  within its limit. Pages which compaction or a flush copies with a hit are still
  cached. A tablet which moves from another shard is copied without its pages
  which were never hit, too.
* A pass which starts after such pages weren't cached evicts only pages
  which were never hit, if they are enough to bring the cache within its limit,
  although not to its target.

#### Recording hits

To save writes, each shard remembers which pages it recorded a hit of since the
last pass started, and doesn't write their hits again - so a page's last hit is
known only to within a pass. It remembers them in a Bloom filter, of about 1.2
bytes per page, sized for the pages which the cache can hold: about 1% of the
other pages seem to be in it, so their first hit isn't recorded, and they may be
evicted a pass early. A page cached while it is in the filter is written with a
hit, because the filter can't forget it. The filter is allocated only at the
first hit, so a node which never uses the cache doesn't pay for it. A read
records its hits in the background, rather than wait for their writes - which
wait when memtables take too much memory - and if too many of these writes are in
progress, it doesn't record its hits at all.

#### Counting the cache's bytes

Each shard counts the bytes in its cache in memory, for each sstable, adding a
page's size when it is cached and subtracting it when it is evicted. Caching a
page which was already cached - for example, when a long read which missed the
cache fetches the rest of its range, including pages which were cached - counts
it again. So each pass counts the pages which it keeps, and the ones cached since
it started, and when it ends, this replaces the count.

`recount_cache()` counts the pages from their rows when the node starts, before
each eviction pass, after the orphans were evicted, and after evicting an
sstable failed. Evictions of sstables, which subtract their pages from the
count, wait for it.

The cache doesn't evict pages until it knows its size: when a node starts, the
cache has the option's default size until the cluster config manager delivers the
option's value, soon after - and a cache configured to be larger than the
default would otherwise evict most of its pages whenever its node starts.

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
so it is evicted when they would have been. If it got no last hit, it would be
evicted first - in a full cache, by the next pass - and if it got the current
time, data which was compacted again and again would look recently used, and
never be evicted.

Most compactions compact data of which nothing is cached, so before a
compaction reads its inputs, it looks up whether any of them has a Data page
cached - and if none does, it doesn't track its inputs and outputs at all.

A failure to read `pagecache_hits` or to copy a page doesn't fail the
compaction: it only stops copying pages - and none of the pages of the
component whose copy failed are cached (see "Copies without memtables").
Resharding, which writes sstables of
other shards, doesn't copy pages, and neither does scrub, which may write its
outputs interleaved rather than in the order of their keys.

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
  compound this, until the copies of pages which aren't read again are
  evicted, as their last hits age; a row which is read again keeps about that
  many pages cached, rather than one.
* A copied page copies the whole row-index blocks with hot data in it, which
  a reversed read reads, though a forward read of a row reads only from the
  start of its block - so in a wide partition, a hot row may cost the cache
  up to a whole block (64 KiB by default) more than was cached. In a `me`
  sstable, the whole Index entry of a hot partition is copied, including all
  of its promoted index.
* Until the inputs are deleted, the cache holds both their pages and the
  copies. Incremental compaction deletes its inputs as it goes, but a
  compaction which deletes them only at its end can grow the cache by up to
  all of its hot data - and if this exceeds the cache's limit, the cache may
  evict copies, whose last hits are those of the input pages, rather than
  the input pages, which will be deleted anyway.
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
  is, and may be evicted sooner. With incremental compaction this lasts only
  briefly: each output sstable, once written, replaces the input sstables
  which the compaction exhausted, and reads then cache, and hit, its pages
  directly. A compaction which replaces its inputs only when it ends, such as
  a major compaction of a large table, may lose more.
* sstables which aren't written by compaction, or by a memtable flush with
  caching on flush enabled (see "Caching on flush" below) - by repair,
  streaming, or a tablet's migration to another node - start with nothing
  cached.

## Caching on flush

A workload which reads data soon after writing it would read it from the
object store after every memtable flush: memtables are flushed directly to
the object store. So with caching on flush, which is disabled by default, a
flush caches all the pages of
the sstable which it writes, as it writes them, with the same machinery as
compaction-resistant caching: `make_page_cache_flush_output()` makes an output, which the flush's
write monitor gives the sstable writer, whose data is all hot.

The flushed pages are cached in the middle of the order in which pages are
evicted, nearer to its start: as if they were last hit just after the pages
which were never hit, or last hit longest ago, which make up a quarter of the
cache (`flushed_page_last_hit()`, from the histogram of the pages' ages). So they
are evicted soon, unless they are read, but not before the pages which were never hit, such as
those which a scan cached; and if those are a quarter of the cache, the
flushed pages join them. Caching them as just hit would let a write-heavy
workload push out the pages which reads use; caching them as never hit would
let them be evicted before the reads which follow the writes come.

It is enabled per table, by the `object_storage_page_cache_populate_on_flush`
cluster config option (default false), which a table may take from its own
setting, its keyspace's or the cluster's (see [cluster config](cluster_config.md)).
Each flush reads the option of its table, through the cluster config manager,
which is plugged into the cache after it starts and unplugged before it stops
(`object_storage_page_cache_table::caches_flushes()`); while it isn't plugged
in - while the node starts and stops - flushes aren't cached. The cache logs,
on shard 0, when the option becomes true for a table, and when it becomes
false again.

The cost of caching on flush is local disk writes, which is why it is
disabled by default. The cache copies all the
data which flushes write, and since all the pages of the flushed sstables are
cached, compaction-resistant caching then copies the output of each compaction
of them as well. The cache's table is itself an LSM table, which writes each
byte it caches several times: when its memtable is flushed, and in its own
compactions, which rewrite it each time they evict pages (see "Eviction"). So a keyspace on object storage writes to the local
disk several times as much as it would if it were on the local disk - in a
benchmark of a bulk load, about 2.6 times as much, and the load, until its
compactions finished, took more than twice as long. When the local disk can't
keep up, the cache slows the flushes down, as it would a keyspace on the local
disk: a flush writes the pages which it copies directly to sstables of the
cache's tables, at the pace of the local disk (see "Copies without
memtables"). Moreover, much of what is copied is wasted when the data written is
more than the cache holds: in a benchmark of a bulk load of 1.3 times as much
data as the cache held, of the pages copied to the cache, most were evicted
again when their sstable was compacted away, a quarter were evicted for room
before any read, and only a quarter were left in the cache. Without caching
on flush, compaction still copies the pages which reads cached, so the cost
of the cache grows with what reads cache, rather than with all that is written.

So caching on flush suits workloads which mostly read data written recently -
such as time series which read the last hours - and workloads which can't
tolerate the reads from the object store, and the slow warm-up, of data
right after it was loaded; it doesn't suit write-heavy workloads, bulk loads,
and workloads which write much more than they read back.

## Copies without memtables

The pages which a compaction or a flush copies to the cache aren't written
through memtables, as the pages which reads cache are, but directly to
sstables of the cache's tables (`object_storage_page_cache::copied_pages_writer`).
Through memtables, they could deadlock: the cache's tables are written in the
memory of user writes, in which a write waits when it is full, until flushes
free some. A flush which copies pages would wait for the memory which only it
can free, holding the permit which the other flushes need; and a flush may
also wait for its table's compactions, when the table has too many sstables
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

An eviction pass doesn't see the pages before their sstables are added, but the
cache counts their bytes as they are written, and subtracts them if they aren't
cached after all. If the cache's bytes are counted again in the meantime, the new
count misses these pages, until the next pass.

Each copy adds two small sstables to the cache's tables for each component,
which the compactions of these tables merge.

## Migrating tablets

When a tablet moves between shards of the same node, its sstables are cloned
by reference, keeping their sstable id, so the pages which the old shard
cached are copied to the new shard's cache, before the clones are loaded
(`storage_service::clone_locally_tablet_storage()`). The old shard's sstables
are held until then: a compaction on the old shard which ends after the clone
would otherwise delete them, evicting their pages before they are copied, and
the clones would start uncached on the new shard. When a tablet moves to
another node, the new node starts with an empty cache, and the old node evicts
its pages when it deletes its sstables.

## Errors

A failure of the cache never fails a read: a failure to read pages from the
cache is treated as a miss, and a failure to cache a page or to record a hit
is logged and ignored. But an I/O error of the local disk, including a full
disk, isolates the node, as it does with any table on the local disk: the
cache's tables go through Scylla's usual disk error handling.

A cached page is a copy, on the local disk, of bytes which the object store
holds, and may get corrupt. A reader of the Data which finds that a chunk
which it read through the cache fails its checksum reads the chunk again from
the object store (`storage::reread_data()`), and checks the chunk again: it
fails, as before, only if the chunk fails its checksum again. Only a reader
which populates the cache also replaces the cached pages which hold the
chunk, and only while the cache adds pages, which it doesn't while the local
disk is almost full (see "Eviction"). Otherwise - for example, after a read
with `BYPASS CACHE`, or compaction's read - the corrupt pages stay cached,
and later reads read the chunk again from the object store too, until a
reader replaces the pages or they are evicted. The `errors` metric counts these, as the operation
`checksum`. This uses the checksums which the sstables already have, and adds
none: the checksum of each compressed chunk, which every read checks, and the
CRC component of an uncompressed sstable, which only the reads which check the
sstable's integrity check - compaction, scrub and streaming. User reads of an
uncompressed sstable, and reads of the index components, which have no
checksums, don't notice a corrupt page. Nor is a chunk read again if the
corrupt byte is in one of the lengths which frame a chunk of a compressed
sstable of the `mu` format: the reader finds that the chunk is malformed
before it checks its checksum, and fails the read, as it does without the
cache.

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
each shard's cache is separate, with its own share of the node's size, so
summing a metric over the shards gives the node's. The counters are exported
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

### Is the cache the right size?

* If `bytes` stays below `capacity_bytes`, the cache isn't full, and a larger
  cache wouldn't hit more: all the pages which were read are still cached.
* Likewise, if `evictions{reason="capacity"}` grows slowly, the cache rarely
  evicts pages to make room, so its size doesn't limit it much.
* Otherwise, a larger cache would keep more pages, but whether it would hit
  more depends on whether the evicted pages are read again - which the
  counters of hits and misses don't tell: a miss of a page which was never
  read before would miss in a cache of any size.
* `eviction_age_seconds` is how long a page which isn't read stays in the
  cache, now that it is full: the last eviction pass (see "Eviction") keeps
  the pages which were last hit more recently than this, and may evict older
  ones. If it is much longer than the time in which the workload reads its
  data again, the cache is large enough for it; if it is shorter, pages are
  evicted before they are read again, and a larger cache would hit them. It
  is the time since the pass's cutoff - or, when it evicts only pages
  which were never hit, since the oldest hit of a cached page, all of which
  it keeps. (So the age grows while the cache doesn't need to evict.) It is
  zero before the cache first needed to evict, when a pass evicts pages
  regardless of their hits - when pages are hit faster than it can evict
  older ones - and when it evicts only pages which were never hit, and the
  cache holds no page which was.
* `never_hit_evictions` counts the pages which were evicted to make room, but
  were never hit since they were cached: the cache spent room on them for
  nothing. If it is most of `evictions{reason="capacity"}`, the cache fills
  with pages which are read once - say, by scans, which should be read with
  `BYPASS CACHE` - and a larger cache would hold more such pages, rather than
  hit more. The pages which compactions and flushes cache get a last hit (see
  "Compaction-resistant caching" and "Caching on flush"), so they don't count
  as never hit unless their flush cached them as never hit.

### How many misses would another size have?

`estimated_misses`, with the label `size` of `0.25x`, `0.5x`, `1x`, `2x`, `4x`
and `8x`, estimates how many misses the cache would have had if it were that
multiple of its average size when it is full: whenever the cache is larger
than its limit, it evicts pages until it holds 85% of its limit, so a full cache
holds 85% to 100% of its limit - 92.5% on average. Divided by the pages which were
read, it is the estimated miss ratio of that size - over a time range, say in
Prometheus:

```
sum(rate(scylla_object_storage_page_cache_estimated_misses{size="2x"}[1h]))
/ (sum(rate(scylla_object_storage_page_cache_hits{reads="populating"}[1h]))
   + sum(rate(scylla_object_storage_page_cache_misses{reads="populating"}[1h])))
```

If the miss ratio of `2x` is much lower than that of `1x`, doubling the cache
would save many misses; if it is about the same, it wouldn't. Likewise, if the
miss ratio of `0.5x` is about that of `1x`, the cache could be halved and stay
about as effective. Compare the other sizes with the estimate of `1x`, rather
than with the actual miss ratio: all the sizes are estimated with the same
model (see below), so its error mostly cancels out between them. The estimate
of `1x` can be compared with the actual miss ratio, to see how well the model
fits the cache.

The model is of an LRU cache, and this cache's miss ratio may differ from the
estimate of `1x` in either direction. It evicts first the pages which
were never hit, so a small cache keeps the pages which are read repeatedly
longer than an LRU cache, which evicts them before pages which were read only
once, but more recently - and may miss less than the estimate. In a benchmark
of point reads of keys with a normal distribution, a cache of 37% of the data
missed 62% of the pages, while the estimate (of an LRU cache of the cache's
whole limit) was 68% - and a cache of 75% of the data missed 25%, while the
estimate was 19%. So halving or doubling the cache changed its miss ratio by
2.5 times, while the estimates changed by 3.6 times: the estimates tell
whether another size would save many misses or few, but may overstate how
many.

An LRU cache holds all the pages which a smaller one would hold, so its miss
ratio never grows with its size: the miss ratio of a size between two of the
estimated ones is between theirs. So if `0.5x` misses about as much as `1x`,
so does `0.75x`.

The estimate counts misses of pages, not requests. For point reads, a missed
page costs about one request. But a scan, or a read of a large partition,
fetches all the pages after its first miss with one request, so for such
reads the change in misses overstates the change in requests.

The smaller sizes are estimated less precisely, because fewer of the sampled
pages fit in them (see below). When most reads are of pages which were read
recently, as in skewed workloads, the imprecision makes the estimate of a
small size count more misses than an LRU cache of that size would have: in a
unit test of a skewed workload, the estimated miss ratios were 0.0096 too
high at `0.25x`, 0.0055 at `0.5x` and 0.0033 at `1x`. So when the estimate says
that a smaller cache would be about as effective, it probably would be.

The estimate is of an LRU cache, which the order of eviction
approximates. An LRU cache hits a read of a page if the pages read since the
page's last read - its "reuse distance", in bytes of distinct pages - fit in
the cache with the page. So the reuse distances of all the reads give the miss
ratio of every size at once - the "miss ratio curve". Computing them exactly
would take memory for every page, so the estimate uses SHARDS ("Spatially
Hashed Approximate Reuse Distance Sampling", C. A. Waldspurger, N. Park, A.
Garthwaite and I. Ahmad, ["Efficient MRC Construction with
SHARDS"](https://www.usenix.org/system/files/conference/fast15/fast15-paper-waldspurger.pdf),
USENIX FAST 2015): it computes the reuse distances only of the pages whose
hash is below a threshold - a fraction R of the pages, sampled with all their
reads - among themselves, scaled by 1/R, and counts each read of them as 1/R
reads. The number of sampled pages is limited to 8192 per shard (about 1 MiB of
memory), so when there are more, the threshold is lowered. Only the pages
which fit in the largest size are kept, as the others would miss at every
size, so the sample is spent on the sizes which are estimated. Reading a page
which isn't sampled costs only a hash; reading a sampled page costs a hash
table lookup and an update of a balanced tree, logarithmic in the number of
samples. The paper reports, for 124 traces of production storage systems, a
median error of the miss ratios of 0.0027 with 8K samples, and 0.012 with
128 - so the smaller sizes, which fewer of the sampled pages fit, are
estimated less precisely. The code is in `utils/miss_ratio_estimator.hh`.

The estimate counts the reads which may populate the cache, of pages read from
the cache and from the object store, like `hits` and `misses` with
`reads="populating"` - including the pages which a read fetches after a miss,
although some of them may be cached. A compaction's or a flush's copies of
cached pages are placed in its order of reads at the last hits which they
get, without counting them as reads, and the copies cached as never hit before
all the other pages, as the cache evicts them first - so a read of a page which
a flush or a compaction cached is counted as a miss only of the sizes too
small to keep it until it is read. The pages of a tablet which moves to
another shard are copied to the new shard's estimate too, at their last hits,
as they are to its cache. The estimate forgets the pages of deleted sstables.

The estimate is kept only in memory, while the cache persists across
restarts: after a node restarts, the first read of each page is counted as a
miss of every size, although the cache hits it - so until the workload read
its pages again, the estimated misses are far more than the cache's, at every
size, and don't tell which size would be better. Similarly, when the cache's
limit is lowered - when the local disk is almost full, or its size is
changed - the pages which no longer fit in its largest size are dropped from
the estimate, and their next reads are counted as misses of every size, even
after the limit is raised again. And the sample's threshold is never raised:
the precision lost when there were many pages isn't regained when they are
fewer, until the node restarts. A page which the cache doesn't write -
because the local disk is almost full (see `unwritten_pages`) - is still in
the estimate, which then counts as hits its
next reads, which the cache misses.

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
* `unrecorded_hits` counts the hits which weren't recorded because too many
  recordings were in progress - `hit_writes_in_progress`, at most 1000 on a
  shard - which makes the choice of pages to evict less accurate. It should be
  small compared to `hits`.
* `unwritten_pages` counts the pages which weren't cached because the local
  disk was almost full (see "Eviction"), or the cache was starting.
* `overflow_unwritten_pages` counts the pages which weren't cached because the
  cache was more than 10% over its limit: pages were cached faster than they
  were evicted (see "Eviction"), usually because of a scan without
  `BYPASS CACHE`.
* `bypasses` counts reads which couldn't use the cache; they are expected to be
  rare.
