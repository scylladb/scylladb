/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// This file is part of the object storage page cache (the 'disk_cache': 'pages'
// keyspace storage option): the schema of the system_cache.pagecache table,
// which stores the cache, and the implementation of the cache's interface over
// it. See db/object_storage_page_cache_table.hh.

#include <algorithm>
#include <functional>
#include <seastar/core/coroutine.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include "db/object_storage_page_cache_table.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db_clock.hh"
#include "dht/fixed_shard.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "mutation/mutation_fragment_v2.hh"
#include "partition_slice_builder.hh"
#include "readers/mutation_reader.hh"
#include "replica/database.hh"
#include "schema/caching_options.hh"
#include "schema/schema_builder.hh"
#include "service/storage_proxy.hh"
#include "sstables/compressor.hh"
#include "tombstone_gc_options.hh"
#include "types/types.hh"
#include "utils/fragment_range.hh"
#include "utils/on_internal_error.hh"

namespace db {

// The object storage page cache: byte ranges ("pages") of sstable components,
// which were read from the object store.
//
// The table is in the system_cache keyspace, not in the system keyspace:
// the cache may fill most of the node's disk, while the system keyspace
// holds small metadata tables. Moreover, the system_cache keyspace has
// durable_writes = false, so writes to this table skip the commitlog. A
// crash may then lose the most recently cached pages, which is fine: they
// are only copies of data that the object store holds.
schema_ptr object_storage_page_cache_table::schema() {
    static thread_local auto schema = std::invoke([] {
        auto id = generate_legacy_id(SYSTEM_CACHE, PAGECACHE);
        return schema_builder(this_smp_shard_count(), SYSTEM_CACHE, PAGECACHE, id)
            // The shard that owns the sstable. The fixed_shard_partitioner
            // (below) stores the partition on that shard, so a shard reads
            // and writes the cache of its sstables without crossing shards.
            .with_column("shard", short_type, column_kind::partition_key)
            // The sstable's sstable_id (sstable::sstable_identifier()), which
            // is also in the names of its objects on the object store.
            .with_column("sstable", uuid_type, column_kind::partition_key)
            // Every lookup reads the pages of one component, so each component
            // of an sstable has a partition of its own: a lookup doesn't read
            // the sstables of this table which hold only other components of
            // the sstable, whose bloom filters exclude them. Dropping the
            // cache of an sstable takes a partition tombstone for each
            // component.
            .with_column("component", byte_type, column_kind::partition_key)
            // The pages of each component are sorted by offset, so reading a
            // range of consecutive pages is a sequential scan.
            .with_column("offset", long_type, column_kind::clustering_key)
            .with_column("page", bytes_type)
            .set_comment("The object storage page cache: pages of sstables on object storage, cached on the local disk")
            .with_hash_version()
            .with_partitioner(dht::fixed_shard_partitioner::classname)
            .with_sharder(dht::fixed_shard_sharder::instance())
            // A page read from this table is cached in memory anyway, by the
            // user table's caches (its row cache for Data pages, its index
            // cache for index pages), so the row cache would only hold a
            // second copy. Unlike BYPASS CACHE, disabling the row cache in the
            // schema keeps this table's own index cached.
            .set_caching_options(caching_options::get_disabled_caching_options())
            // Most pages are already compressed - the compressed chunks of
            // a Data component - or encrypted, so compressing them again
            // would cost CPU on every write, read and compaction, and save
            // almost nothing.
            .set_compressor_params(compression_parameters::no_compression())
            // The table is local, so it has no other replicas which a
            // tombstone needs to reach before it may be dropped.
            .with_tombstone_gc_options(tombstone_gc_options(tombstone_gc_mode::immediate))
            .build();
    });
    return schema;
}

// The codes follow the alphabetical order of the components' names. A
// component added to sstables::component_type fails the build here until it is
// given a code - a new one, since codes may be stored already.
int8_t object_storage_page_cache_table::encode_component(sstables::component_type component) {
    using enum sstables::component_type;
    switch (component) {
    case CRC: return 1;
    case CompressionInfo: return 2;
    case Data: return 3;
    case Digest: return 4;
    case Filter: return 5;
    case Index: return 6;
    case Partitions: return 7;
    case Rows: return 8;
    case Scylla: return 9;
    case Statistics: return 10;
    case Summary: return 11;
    case TOC: return 12;
    case TemporaryHashes: return 13;
    case TemporaryStatistics: return 14;
    case TemporaryTOC: return 15;
    case Unknown:
        break;
    }
    utils::on_internal_error(fmt::format("No page cache code for sstable component {}", int(component)));
}

// When each cached page was last hit - read from the cache by a read which
// may populate it - for choosing which pages to evict when the cache is
// full. Caching a page writes its row here without last_hit: so every
// cached page has a row here - choosing which pages to evict scans only
// this table - but a page which was read only once, when it was cached,
// has no hit, and so looks older than any page which was read again.
//
// This is a separate table from the pages, although its key has the same
// columns, because they are written very differently: a page is written once,
// and is large, while its row here is small, and is rewritten on every hit.
// Mixing them would make compaction rewrite the large pages again and again,
// because of the frequently rewritten hits. Also, choosing which pages to
// evict needs to scan only this small table.
schema_ptr object_storage_page_cache_table::hits_schema() {
    static thread_local auto schema = std::invoke([] {
        auto id = generate_legacy_id(SYSTEM_CACHE, PAGECACHE_HITS);
        return schema_builder(this_smp_shard_count(), SYSTEM_CACHE, PAGECACHE_HITS, id)
            // The columns of the pagecache table's key, but all the rows of an
            // sstable are in one partition, so that the operations on all of
            // an sstable's cached pages - such as dropping them - read or
            // delete one partition. The shard places the partitions as in
            // the pagecache table.
            .with_column("shard", short_type, column_kind::partition_key)
            .with_column("sstable", uuid_type, column_kind::partition_key)
            .with_column("component", byte_type, column_kind::clustering_key)
            .with_column("offset", long_type, column_kind::clustering_key)
            .with_column("last_hit", timestamp_type)
            .set_comment("When the pages of the object storage page cache were last hit")
            .with_hash_version()
            .with_partitioner(dht::fixed_shard_partitioner::classname)
            .with_sharder(dht::fixed_shard_sharder::instance())
            // The table is written much more than it is read, so caching it
            // in memory would be a waste.
            .set_caching_options(caching_options::get_disabled_caching_options())
            // The table is local, so it has no other replicas which a
            // tombstone needs to reach before it may be dropped.
            .with_tombstone_gc_options(tombstone_gc_options(tombstone_gc_mode::immediate))
            .build();
    });
    return schema;
}

// The cache of each shard is in the partitions whose "shard" column is
// that shard, which the fixed_shard_partitioner stores on that shard. So
// the queries below, which always name the calling shard, never leave it.
// The shard column is a smallint, which the fixed_shard_partitioner
// requires, so the shard number is passed as an int16_t.
static int16_t this_shard() {
    return int16_t(this_shard_id());
}

// The keys of pagecache_hits: ((shard, sstable), component, offset).
static partition_key cache_partition_key(const schema& s, int16_t shard, utils::UUID sstable) {
    return partition_key::from_exploded(s, {data_value(shard).serialize_nonnull(), data_value(sstable).serialize_nonnull()});
}

static clustering_key cache_clustering_key(const schema& s, int8_t component, int64_t offset) {
    return clustering_key::from_exploded(s, {data_value(component).serialize_nonnull(), data_value(offset).serialize_nonnull()});
}

// The keys of pagecache: ((shard, sstable, component), offset).
static partition_key page_partition_key(const schema& s, int16_t shard, utils::UUID sstable, int8_t component) {
    return partition_key::from_exploded(s, {data_value(shard).serialize_nonnull(), data_value(sstable).serialize_nonnull(),
            data_value(component).serialize_nonnull()});
}

static clustering_key page_clustering_key(const schema& s, int64_t offset) {
    return clustering_key::from_exploded(s, {data_value(offset).serialize_nonnull()});
}

// The codes of the components whose pages the cache holds (see
// object_storage_base::file_page_cache() and maybe_make_page_cached_source()
// in sstables/storage.cc), in the order in which pagecache_hits sorts them.
static const std::vector<int8_t>& cached_component_codes() {
    static thread_local const std::vector<int8_t> codes = std::invoke([] {
        std::vector<int8_t> codes;
        for (auto c : {sstables::component_type::Data, sstables::component_type::Index,
                sstables::component_type::Partitions, sstables::component_type::Rows}) {
            codes.push_back(object_storage_page_cache_table::encode_component(c));
        }
        std::ranges::sort(codes);
        return codes;
    });
    return codes;
}

api::timestamp_type object_storage_page_cache_table::next_timestamp() noexcept {
    static thread_local api::timestamp_type last = api::min_timestamp;
    last = std::max(api::new_timestamp(), last + 1);
    return last;
}

// A mutation which writes a cached page, like an INSERT of it.
static mutation page_mutation(int16_t shard, utils::UUID sstable, int8_t component, int64_t offset, bytes_view page) {
    auto s = object_storage_page_cache_table::schema();
    auto ts = object_storage_page_cache_table::next_timestamp();
    auto ck = page_clustering_key(*s, offset);
    mutation m(s, page_partition_key(*s, shard, sstable, component));
    m.partition().clustered_row(*s, ck).apply(row_marker(ts));
    const auto& page_column = *s->get_column_definition("page");
    m.set_clustered_cell(ck, page_column, atomic_cell::make_live(*page_column.type, ts, page));
    return m;
}

// A mutation which writes a page's row in the hits table, like an INSERT
// of the given columns: a column which isn't given keeps its value.
static mutation hits_mutation(int16_t shard, utils::UUID sstable, int8_t component, int64_t offset,
        std::optional<db_clock::time_point> last_hit) {
    auto s = object_storage_page_cache_table::hits_schema();
    auto ts = object_storage_page_cache_table::next_timestamp();
    auto ck = cache_clustering_key(*s, component, offset);
    mutation m(s, cache_partition_key(*s, shard, sstable));
    m.partition().clustered_row(*s, ck).apply(row_marker(ts));
    if (last_hit) {
        m.set_clustered_cell(ck, "last_hit", data_value(*last_hit), ts);
    }
    return m;
}

// A mutation which deletes all the rows of an sstable in pagecache_hits.
static mutation hits_sstable_deletion(int16_t shard, utils::UUID sstable) {
    auto s = object_storage_page_cache_table::hits_schema();
    mutation m(s, cache_partition_key(*s, shard, sstable));
    m.partition().apply(tombstone(object_storage_page_cache_table::next_timestamp(), gc_clock::now()));
    return m;
}

// A mutation which deletes all the pages of a component of an sstable.
static mutation component_deletion(int16_t shard, utils::UUID sstable, int8_t component) {
    auto s = object_storage_page_cache_table::schema();
    mutation m(s, page_partition_key(*s, shard, sstable, component));
    m.partition().apply(tombstone(object_storage_page_cache_table::next_timestamp(), gc_clock::now()));
    return m;
}

// The cache writes its tables by applying mutations to them directly,
// not with internal CQL statements: a statement adds the cost of its
// execution, and of the coordinator's write path - in a benchmark, writing
// directly cut a write's instructions by a third - and the cache writes
// often: a page for each page which a read misses, and a hit for each page
// which is hit. The mutations are of this shard's partitions (or of shards
// which no longer exist, which are stored on the last shard), so they are
// applied on this shard.
future<> object_storage_page_cache_table::apply(mutation m, db::timeout_clock::time_point timeout) {
    auto s = m.schema();
    co_await _db.apply(std::move(s), freeze(m), {}, db::commitlog_force_sync::no, timeout);
}

future<> object_storage_page_cache_table::put_page(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout) {
    auto component_code = encode_component(component);
    // The cache's tables are written in the memory of the user's writes (see
    // maybe_write_in_user_memory()), so when that memory is full - say,
    // because writes are faster than the flushes of memtables, or the
    // cache's disk is full - the write waits for memory, and so does the
    // read which caches the page, as a write would - until the read's
    // timeout, after which the page isn't cached.
    co_await apply(page_mutation(this_shard(), sst.uuid(), component_code, int64_t(offset),
            bytes(reinterpret_cast<const int8_t*>(data.get()), data.size())), timeout);
    // Writing only the key doesn't write last_hit, so a page which is
    // cached again keeps its last hit.
    co_await apply(hits_mutation(this_shard(), sst.uuid(), component_code, int64_t(offset), std::nullopt), timeout);
}

// Reads the pages of a range of an sstable's component from the cache's
// table, in offset order, with a mutation reader of the table - which the
// reader keeps open between pages, so reading consecutive pages looks the
// range up in the table's sstables only once.
//
// The reader reads the table directly, not with an internal CQL query. The
// sstable read which looks up its pages holds a permit of the reader
// concurrency semaphore of its scheduling group, and a CQL query would wait
// for admission on the same semaphore, behind other reads - which also hold
// their permits while waiting for their own lookups. So with more concurrent
// reads than the semaphore admits, all of them would wait until they time
// out. Instead, the reader reads with the permit of the read which it serves,
// which was already admitted - so the read's semaphore counts the reader's
// memory (its buffers) as the read's, and limits it like the memory of the
// read's other readers.
//
// It must be the read's own permit, not another permit of its semaphore:
// while a read runs, it requests memory from its permit's semaphore (through
// tracked files), which, when its reads use too much memory, lets only one
// permit proceed, and makes the others wait. Another permit would wait
// behind the read which proceeds - possibly the very read which waits for
// this reader - and so would all the reads. With the read's own permit, the
// reader proceeds whenever the read does. A lookup which serves no read with
// a permit - such as a read through the file which all the reads of an
// sstable share - reads with a tracking-only permit of a semaphore without
// limits (database::object_storage_page_cache_semaphore()), which never
// makes it wait, for admission or for memory. Its memory is bounded anyway,
// by the size of its buffers.
//
// The table's mutation reader returns the rows as they are stored, with the
// tombstones which delete them - evict_sstable() evicts all of an sstable's
// pages with a partition tombstone - so the reader skips the pages which a
// tombstone deletes, as a query would. A page which is cached again after it was
// evicted is written with a later timestamp, so the tombstone doesn't delete
// it.
//
// A reversed reader reads the pages in decreasing offset order, with the
// table's reversed schema and a slice in the reversed order (see
// docs/dev/reverse-reads.md), in which the range tombstones still apply to
// the rows which follow them.
class object_storage_page_cache_table::cached_pages_reader {
    replica::table& _table;
    schema_ptr _schema;
    const column_definition& _page_column;
    // The ranges which the mutation reader reads, which must live as long as
    // it does.
    dht::partition_range _range;
    query::partition_slice _slice;
    mutation_reader _reader;
    tombstone _partition_tombstone;
    tombstone _range_tombstone;
public:
    cached_pages_reader(object_storage_page_cache_table& cache, sstables::sstable_id sst, int8_t component_code,
            uint64_t from, uint64_t to, reader_permit permit, bool reversed = false)
        : _table(cache.pages_table().table)
        , _schema(reversed ? cache.pages_table().reversed_schema : cache.pages_table().schema)
        , _page_column(cache.pages_table().page_column)
        , _range(dht::partition_range::make_singular(dht::decorate_key(*_schema,
                page_partition_key(*_schema, this_shard(), sst.uuid(), component_code))))
        , _slice(make_slice(*_table.schema(), from, to, reversed))
        , _reader(_table.make_mutation_reader(_schema, std::move(permit),
                _range, _slice, nullptr, streamed_mutation::forwarding::no, mutation_reader::forwarding::no))
    {}
    // The mutation reader refers to _range and _slice.
    cached_pages_reader(cached_pages_reader&&) = delete;

    // Returns the next page which no tombstone deletes, or nothing after the
    // last one.
    future<std::optional<sstables::object_storage_page_cache::page>> next() {
        while (auto mf = co_await _reader()) {
            switch (mf->mutation_fragment_kind()) {
            case mutation_fragment_v2::kind::partition_start:
                _partition_tombstone = mf->as_partition_start().partition_tombstone();
                break;
            case mutation_fragment_v2::kind::range_tombstone_change:
                _range_tombstone = mf->as_range_tombstone_change().tombstone();
                break;
            case mutation_fragment_v2::kind::clustering_row:
                if (auto page = live_page(mf->as_clustering_row())) {
                    co_return page;
                }
                break;
            case mutation_fragment_v2::kind::static_row:
            case mutation_fragment_v2::kind::partition_end:
                break;
            }
        }
        co_return std::nullopt;
    }

    future<> close() noexcept {
        return _reader.close();
    }
private:
    // The slice of the pages whose offsets are in [from, to), of the table's
    // schema - or reversed, for its reversed schema.
    static query::partition_slice make_slice(const ::schema& s, uint64_t from, uint64_t to, bool reversed) {
        auto slice = partition_slice_builder(s).with_range(query::clustering_range::make(
                {page_clustering_key(s, int64_t(from)), true},
                {page_clustering_key(s, int64_t(to)), false})).build();
        return reversed ? query::reverse_slice(s, std::move(slice)) : slice;
    }

    std::optional<sstables::object_storage_page_cache::page> live_page(const clustering_row& row) const {
        auto cell = row.cells().find_cell(_page_column.id);
        if (!cell) {
            return std::nullopt;
        }
        auto t = std::max({_partition_tombstone, _range_tombstone, row.tomb().tomb()});
        auto page = cell->as_atomic_cell(_page_column);
        if (!page.is_live(t, false)) {
            return std::nullopt;
        }
        auto value = page.value();
        temporary_buffer<char> data(value.size_bytes());
        auto out = data.get_write();
        for (bytes_view fragment : fragment_range(value)) {
            out = std::copy_n(reinterpret_cast<const char*>(fragment.data()), fragment.size(), out);
        }
        return sstables::object_storage_page_cache::page{
            .offset = uint64_t(value_cast<int64_t>(long_type->deserialize_value(row.key().get_component(*_schema, 0)))),
            .data = std::move(data),
        };
    }
};

const object_storage_page_cache_table::pages_table_info& object_storage_page_cache_table::pages_table() {
    if (!_pages_table) {
        auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE);
        auto schema = table.schema();
        _pages_table.emplace(table, schema, schema->make_reversed(), *schema->get_column_definition("page"));
    }
    return *_pages_table;
}

reader_permit object_storage_page_cache_table::lookup_permit(const std::optional<reader_permit>& read_permit, const char* op_name) {
    if (read_permit) {
        return *read_permit;
    }
    return _db.object_storage_page_cache_semaphore().make_tracking_only_permit(pages_table().schema, op_name, db::no_timeout, {});
}

// A cursor of read_pages(), which reads the pages with a cached_pages_reader.
class object_storage_page_cache_table::page_cursor_impl : public sstables::object_storage_page_cache::page_cursor {
    // The longest gap before the page which the cursor is asked for that it
    // reads through: reading through a gap reads the cached pages in it from
    // the table, while a new lookup reads only the indexes of the table's
    // sstables, so a longer gap is cheaper to look up anew. The limit is the
    // size of an sstable reader's buffer (default_sstable_buffer_size): the
    // pages of a shorter gap may already be in the buffer.
    static constexpr uint64_t max_read_through_gap = 128 * 1024;

    object_storage_page_cache_table& _cache;
    sstables::sstable_id _sst;
    int8_t _component_code;
    uint64_t _from;
    uint64_t _to;
    sstables::populate_disk_cache _populate;
    // The permit of the read which the cursor serves, if any, for its
    // readers (see cached_pages_reader).
    std::optional<reader_permit> _permit;
    std::unique_ptr<cached_pages_reader> _reader;
    // The offset after which _reader returns the next page: the start of its
    // range, or the offset of the last page which it returned.
    uint64_t _reader_pos = 0;
    // Whether the reader returned all the pages up to the end of the range.
    bool _exhausted = false;
    // The page which the reader returned after the offset that get_page()
    // was asked for, which a later get_page() may ask for.
    std::optional<page> _next;
public:
    page_cursor_impl(object_storage_page_cache_table& cache, sstables::sstable_id sst, sstables::component_type component,
            uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit* read_permit)
        : _cache(cache)
        , _sst(sst)
        , _component_code(encode_component(component))
        , _from(from)
        , _to(to)
        , _populate(populate)
        , _permit(read_permit ? std::optional<reader_permit>(*read_permit) : std::nullopt)
        , _reader_pos(from)
    {}

    virtual future<temporary_buffer<char>> get_page(uint64_t offset) override {
        if (offset < _from || offset >= _to) {
            co_return temporary_buffer<char>();
        }
        if (!_next || _next->offset < offset) {
            _next.reset();
            if (!_exhausted) {
                if (!_reader || (offset > _reader_pos && offset - _reader_pos > max_read_through_gap)) {
                    co_await close_reader();
                    _reader = std::make_unique<cached_pages_reader>(_cache, _sst, _component_code,
                            offset, _to, _cache.lookup_permit(_permit, "object_storage_page_cache_read_pages"));
                    _reader_pos = offset;
                }
                while (auto p = co_await _reader->next()) {
                    _reader_pos = p->offset;
                    if (p->offset >= offset) {
                        _next = std::move(p);
                        break;
                    }
                }
                if (!_next) {
                    // No page is left in the range, so the reader isn't needed.
                    _exhausted = true;
                    co_await close_reader();
                }
            }
        }
        if (!_next || _next->offset != offset) {
            co_return temporary_buffer<char>();
        }
        auto data = std::move(_next->data);
        _next.reset();
        if (_populate) {
            co_await _cache.record_hits(_sst, _component_code, {int64_t(offset)}, _permit ? _permit->timeout() : db::no_timeout);
        }
        co_return data;
    }

    virtual future<> close() noexcept override {
        return close_reader();
    }
private:
    future<> close_reader() noexcept {
        if (_reader) {
            co_await _reader->close();
            _reader.reset();
        }
    }
};

std::unique_ptr<sstables::object_storage_page_cache::page_cursor>
object_storage_page_cache_table::read_pages(sstables::sstable_id sst, sstables::component_type component,
        uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit* read_permit) {
    return std::make_unique<page_cursor_impl>(*this, sst, component, from, to, populate, read_permit);
}

// A cursor of read_pages_backwards(), which reads the pages with a reversed
// cached_pages_reader.
class object_storage_page_cache_table::backward_page_cursor_impl : public sstables::object_storage_page_cache::backward_page_cursor {
    // The longest gap before the end which the cursor is asked for that it
    // reads through (see page_cursor_impl).
    static constexpr uint64_t max_read_through_gap = 128 * 1024;

    object_storage_page_cache_table& _cache;
    sstables::sstable_id _sst;
    int8_t _component_code;
    uint64_t _from;
    uint64_t _to;
    sstables::populate_disk_cache _populate;
    // The permit of the read which the cursor serves, if any (see
    // page_cursor_impl).
    std::optional<reader_permit> _permit;
    std::unique_ptr<cached_pages_reader> _reader;
    // The offset before which _reader returns the next page: the end of its
    // range, or the offset of the last page which it returned.
    uint64_t _reader_pos;
    // Whether the reader returned all the pages down to the start of the
    // range.
    bool _exhausted = false;
    // The page which the reader returned, starting before the end which
    // get_page_ending_at() was asked for, which a later call may ask for.
    std::optional<page> _next;
public:
    backward_page_cursor_impl(object_storage_page_cache_table& cache, sstables::sstable_id sst, sstables::component_type component,
            uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit* read_permit)
        : _cache(cache)
        , _sst(sst)
        , _component_code(encode_component(component))
        , _from(from)
        , _to(to)
        , _populate(populate)
        , _permit(read_permit ? std::optional<reader_permit>(*read_permit) : std::nullopt)
        , _reader_pos(to)
    {}

    virtual future<std::optional<page>> get_page_ending_at(uint64_t end) override {
        end = std::min(end, _to);
        if (end <= _from) {
            co_return std::nullopt;
        }
        if (!_next || _next->offset >= end) {
            _next.reset();
            if (!_exhausted) {
                if (!_reader || (end < _reader_pos && _reader_pos - end > max_read_through_gap)) {
                    co_await close_reader();
                    _reader = std::make_unique<cached_pages_reader>(_cache, _sst, _component_code,
                            _from, end, _cache.lookup_permit(_permit, "object_storage_page_cache_read_pages_backwards"), true);
                    _reader_pos = end;
                }
                while (auto p = co_await _reader->next()) {
                    _reader_pos = p->offset;
                    if (p->offset < end) {
                        _next = std::move(p);
                        break;
                    }
                }
                if (!_next) {
                    // No page is left in the range, so the reader isn't needed.
                    _exhausted = true;
                    co_await close_reader();
                }
            }
        }
        if (!_next || _next->offset + _next->data.size() != end) {
            co_return std::nullopt;
        }
        auto p = std::move(*_next);
        _next.reset();
        if (_populate) {
            co_await _cache.record_hits(_sst, _component_code, {int64_t(p.offset)}, _permit ? _permit->timeout() : db::no_timeout);
        }
        co_return p;
    }

    virtual future<> close() noexcept override {
        return close_reader();
    }
private:
    future<> close_reader() noexcept {
        if (_reader) {
            co_await _reader->close();
            _reader.reset();
        }
    }
};

std::unique_ptr<sstables::object_storage_page_cache::backward_page_cursor>
object_storage_page_cache_table::read_pages_backwards(sstables::sstable_id sst, sstables::component_type component,
        uint64_t from, uint64_t to, sstables::populate_disk_cache populate, reader_permit* read_permit) {
    return std::make_unique<backward_page_cursor_impl>(*this, sst, component, from, to, populate, read_permit);
}

future<std::vector<sstables::object_storage_page_cache::page>>
object_storage_page_cache_table::get_pages(sstables::sstable_id sst, sstables::component_type component,
        uint64_t from, uint64_t to, size_t max_pages, sstables::populate_disk_cache populate) {
    auto component_code = encode_component(component);
    cached_pages_reader reader(*this, sst, component_code, from, to, lookup_permit(std::nullopt, "object_storage_page_cache_get_pages"));
    std::vector<page> pages;
    std::exception_ptr ex;
    try {
        while (pages.size() < max_pages) {
            auto p = co_await reader.next();
            if (!p) {
                break;
            }
            pages.push_back(std::move(*p));
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await reader.close();
    if (ex) {
        std::rethrow_exception(ex);
    }
    if (populate && !pages.empty()) {
        std::vector<int64_t> offsets;
        for (const auto& p : pages) {
            offsets.push_back(int64_t(p.offset));
        }
        co_await record_hits(sst, component_code, std::move(offsets));
    }
    co_return pages;
}

future<> object_storage_page_cache_table::record_hits(sstables::sstable_id sst, int8_t component_code,
        std::vector<int64_t> offsets, db::timeout_clock::time_point timeout) {
    auto now = db_clock::now();
    co_await coroutine::parallel_for_each(offsets, [&] (int64_t offset) -> future<> {
        co_await apply(hits_mutation(this_shard(), sst.uuid(), component_code, offset, now), timeout);
    });
}

future<> object_storage_page_cache_table::evict_sstable(sstables::sstable_id sst) {
    for (const auto& component : cached_component_codes()) {
        co_await apply(component_deletion(this_shard(), sst.uuid(), component));
    }
    co_await apply(hits_sstable_deletion(this_shard(), sst.uuid()));
}

future<> object_storage_page_cache_table::evict_other_sstables(const std::unordered_set<sstables::sstable_id>& live) {
    // The fixed_shard_partitioner puts the shard in the high bits of the
    // token, so the partitions of this shard are a contiguous range of
    // tokens, which the queries below read without leaving this shard. The
    // last shard also holds the partitions of shards which no longer exist,
    // after the node restarted with fewer shards: their tokens are after
    // its own, and their pages are of no use to any shard.
    auto first = dht::fixed_shard_partitioner::token_for_shard(this_shard_id(), 0);
    auto last = this_shard_id() == smp::count - 1
            ? dht::fixed_shard_partitioner::token_for_shard(dht::fixed_shard_partitioner::max_shard, dht::fixed_shard_partitioner::hash_mask)
            : dht::fixed_shard_partitioner::token_for_shard(this_shard_id(), dht::fixed_shard_partitioner::hash_mask);
    // The partition of another shard number, which no longer exists, is on
    // this shard too, so the deletions below don't leave it either.
    auto orphan = [&] (const cql3::untyped_result_set_row& row) {
        return row.get_as<int16_t>("shard") != this_shard() || !live.contains(sstables::sstable_id(row.get_as<utils::UUID>("sstable")));
    };
    static const auto select_pages = fmt::format("SELECT DISTINCT shard, sstable, component FROM {}.{} "
            "WHERE token(shard, sstable, component) >= ? AND token(shard, sstable, component) <= ?", SYSTEM_CACHE, PAGECACHE);
    co_await _qp.query_internal(select_pages, db::consistency_level::ONE, {first.raw(), last.raw()},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
        if (orphan(row)) {
            co_await apply(component_deletion(row.get_as<int16_t>("shard"), row.get_as<utils::UUID>("sstable"), row.get_as<int8_t>("component")));
        }
        co_return stop_iteration::no;
    });
    static const auto select_hits = fmt::format("SELECT DISTINCT shard, sstable FROM {}.{} "
            "WHERE token(shard, sstable) >= ? AND token(shard, sstable) <= ?", SYSTEM_CACHE, PAGECACHE_HITS);
    co_await _qp.query_internal(select_hits, db::consistency_level::ONE, {first.raw(), last.raw()},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
        if (orphan(row)) {
            co_await apply(hits_sstable_deletion(row.get_as<int16_t>("shard"), row.get_as<utils::UUID>("sstable")));
        }
        co_return stop_iteration::no;
    });
}

future<> object_storage_page_cache_table::copy_sstable_from_shard(sstables::sstable_id sst, shard_id from) {
    // Unlike the other queries, these read the partitions of another shard,
    // so they are executed on that shard.
    static const auto select = fmt::format("SELECT component, offset, page FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ?",
            SYSTEM_CACHE, PAGECACHE);
    // A page may be as large as a compressed chunk, but the query's paging
    // limits each of its pages of results to the page size in bytes (1 MiB
    // by default), so many cached pages can be read at a time.
    for (const auto& component_code : cached_component_codes()) {
        co_await _qp.query_internal(select, db::consistency_level::ONE, {int16_t(from), sst.uuid(), component_code},
                cql3::query_processor::default_internal_page_size,
                [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
            co_await apply(page_mutation(this_shard(), sst.uuid(), row.get_as<int8_t>("component"), row.get_as<int64_t>("offset"),
                    row.get_blob_unfragmented("page")));
            co_return stop_iteration::no;
        });
    }
    // Copy also when the pages were last hit, so that the new shard evicts
    // them in the same order as the old one would.
    static const auto select_hits = fmt::format("SELECT component, offset, last_hit FROM {}.{} WHERE shard = ? AND sstable = ?",
            SYSTEM_CACHE, PAGECACHE_HITS);
    co_await _qp.query_internal(select_hits, db::consistency_level::ONE, {int16_t(from), sst.uuid()},
            cql3::query_processor::default_internal_page_size,
            [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
        auto component = row.get_as<int8_t>("component");
        auto offset = row.get_as<int64_t>("offset");
        co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, row.get_opt<db_clock::time_point>("last_hit")));
        co_return stop_iteration::no;
    });
}

} // namespace db
