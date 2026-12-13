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
#include <boost/lexical_cast.hpp>
#include <functional>
#include <ranges>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/core/metrics.hh>
#include "db/object_storage_page_cache_table.hh"
#include "db/cluster_config_registry.hh"
#include "db/system_keyspace.hh"
#include "compaction/compaction_group_view.hh"
#include "compaction/compaction_manager.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db_clock.hh"
#include "dht/fixed_shard.hh"
#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "mutation/mutation_fragment_v2.hh"
#include "partition_slice_builder.hh"
#include "query/query-result-set.hh"
#include "query/query-result.hh"
#include "readers/mutation_reader.hh"
#include "readers/queue.hh"
#include "replica/database.hh"
#include "schema/caching_options.hh"
#include "schema/schema_builder.hh"
#include "service/storage_proxy.hh"
#include "sstables/compressor.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "tasks/types.hh"
#include "tombstone_gc_options.hh"
#include "types/types.hh"
#include "utils/chunked_vector.hh"
#include "utils/error_injection.hh"
#include "utils/fragment_range.hh"
#include "utils/log.hh"
#include "utils/on_internal_error.hh"

namespace db {

static logging::logger pclogger("object_storage_page_cache");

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
            // Incremental compaction, without a space amplification goal:
            // its estimate of the space amplification - the size of the
            // smaller tiers, relative to the largest one - doesn't fit this
            // table, whose pages are never overwritten. A page is deleted by
            // a tombstone - a partition tombstone deletes all the pages of a
            // component - which is tiny, so it doesn't make a tier grow, and
            // may stay in a small tier while the pages which it deletes are
            // compacted into the largest one. So the cache itself compacts
            // all of the table's sstables, when they take much more disk
            // space than the pages which it counts, or when the cache
            // changed little for a while (see maybe_compact_pages()).
            .set_compaction_strategy(compaction::compaction_strategy_type::incremental)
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

// When each cached page was last hit - read from the cache by a read which may
// populate it - and its size, for choosing which pages to evict when the cache
// is full. Caching a page writes its row here without last_hit: so every
// cached page has a row here - choosing which pages to evict scans only this
// table - but a page which was read only once, when it was cached, has no hit,
// and so looks older than any page which was read again.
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
            .with_column("size", int32_type)
            .set_comment("When the pages of the object storage page cache were last hit")
            .with_hash_version()
            .with_partitioner(dht::fixed_shard_partitioner::classname)
            .with_sharder(dht::fixed_shard_sharder::instance())
            // The table is written much more than it is read, so caching it
            // in memory would be a waste.
            .set_caching_options(caching_options::get_disabled_caching_options())
            // The table is small, so its space amplification costs little
            // disk space, and it is read only by reads of the rows of an
            // sstable, and by a scan of a shard's whole table when the node
            // starts - so its space amplification costs only the reading of
            // the garbage in these reads. Reducing it would cost compaction,
            // which reads the garbage too, and writes the live rows again -
            // and the table changes all the time, since each hit of a page
            // rewrites its row, so compacting more, to read less, would cost
            // at least as much as it saves. So the table uses the
            // default incremental compaction, without a space amplification
            // goal, which compacts the least; leveled compaction, which
            // compacts the most, would be the worst choice. But when no tier
            // has min_threshold sstables, incremental compaction compacts a
            // pair of sstables of the same tier - so it would compact each
            // pair of this table's flushed sstables, and then each pair of
            // their outputs, rewriting its rows many more times. So
            // keyspace::make_column_family_config() makes it enforce
            // min_threshold for this table.
            .set_compaction_strategy(compaction::compaction_strategy_type::incremental)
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

// The fixed_shard_partitioner puts the shard in the high bits of the token,
// so the partitions of this shard are a contiguous range of tokens, which a
// query reads without leaving this shard. The last shard also holds the
// partitions of shards which no longer exist, after the node restarted with
// fewer shards: their tokens are after its own. Returns the range of the
// shard's tokens, which includes both of its ends.
static dht::token_range this_shard_token_range() {
    auto first = dht::fixed_shard_partitioner::token_for_shard(this_shard_id(), 0);
    auto last = this_shard_id() == this_smp_shard_count() - 1
            ? dht::fixed_shard_partitioner::token_for_shard(dht::fixed_shard_partitioner::max_shard, dht::fixed_shard_partitioner::hash_mask)
            : dht::fixed_shard_partitioner::token_for_shard(this_shard_id(), dht::fixed_shard_partitioner::hash_mask);
    return dht::token_range::make({first, true}, {last, true});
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

// The last timestamp which next_timestamp() returned on this shard.
static thread_local api::timestamp_type last_timestamp = api::min_timestamp;

api::timestamp_type object_storage_page_cache_table::next_timestamp() noexcept {
    last_timestamp = std::max(api::new_timestamp(), last_timestamp + 1);
    return last_timestamp;
}

void object_storage_page_cache_table::reset_timestamps() noexcept {
    last_timestamp = api::min_timestamp;
}

void object_storage_page_cache_table::skip_timestamps_past_tables() {
    for (auto name : {PAGECACHE, PAGECACHE_HITS}) {
        auto sstables = _db.find_column_family(SYSTEM_CACHE, name).get_sstables();
        for (const auto& sst : *sstables) {
            last_timestamp = std::max(last_timestamp, sst->get_stats_metadata().max_timestamp);
        }
    }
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
        std::optional<int32_t> size, std::optional<db_clock::time_point> last_hit) {
    auto s = object_storage_page_cache_table::hits_schema();
    auto ts = object_storage_page_cache_table::next_timestamp();
    auto ck = cache_clustering_key(*s, component, offset);
    mutation m(s, cache_partition_key(*s, shard, sstable));
    m.partition().clustered_row(*s, ck).apply(row_marker(ts));
    if (size) {
        m.set_clustered_cell(ck, "size", data_value(*size), ts);
    }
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

object_storage_page_cache_table::object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp)
    : _db(db)
    , _qp(qp)
    , _space_amplification_limit(cluster_config_registry::to_floating_point(*cluster_config_registry::find(
            cluster_config_registry::option_name::object_storage_page_cache_space_amplification_limit), std::nullopt))
    // A query of get_page_hits() returns at most a few hundred small rows, so
    // this is enough for hundreds of concurrent queries.
    , _page_hits_result_memory(std::make_unique<query::result_memory_limiter>(16 * 1024 * 1024))
{}

object_storage_page_cache_table::~object_storage_page_cache_table() = default;

bool object_storage_page_cache_table::caches_flushes(const ::schema& s) const noexcept {
    if (!_cluster_config) {
        return false;
    }
    try {
        const auto* opt = cluster_config_registry::find(cluster_config_registry::option_name::object_storage_page_cache_populate_on_flush);
        return _cluster_config->resolve_boolean_config(*opt, cluster_config_manager::lookup_context{
                .keyspace_name = s.ks_name(),
                .table_name = s.cf_name(),
        });
    } catch (...) {
        // Not caching a flush is harmless.
        pclogger.warn("Failed to read the object_storage_page_cache_populate_on_flush option of {}.{}: {}",
                s.ks_name(), s.cf_name(), std::current_exception());
        return false;
    }
}

void object_storage_page_cache_table::plug_cluster_config(cluster_config_manager& ccm) {
    _cluster_config = &ccm;
    // Registers the callback of an option which is one of the cache's
    // settings, which parses the option's value, sets it, and logs it.
    auto register_setting = [&ccm, this] (std::string_view name, auto parse, auto set) {
        return ccm.register_config_callback(sstring(cluster_config_registry::find(name)->name),
                [this, parse, set] (const cluster_config_registry::option& opt, const cluster_config_manager::lookup_context&,
                        std::optional<sstring> value) -> future<> {
            auto parsed = parse(opt, value);
            co_await (this->*set)(parsed);
            pclogger.info("The object storage page cache's {} is {}", opt.name, parsed);
        });
    };
    // The cache's settings are the same on every shard, so shard 0 follows
    // them, and sets them on every shard.
    if (this_shard_id() == 0) {
        _space_amplification_limit_registration = register_setting(cluster_config_registry::option_name::object_storage_page_cache_space_amplification_limit,
                cluster_config_registry::to_floating_point, &object_storage_page_cache_table::set_space_amplification_limit);
        // The manager delivers each table's value of the option when it
        // starts, and then whenever it changes - after it installed the new
        // value, which caches_flushes() then reads. Logged on one shard, but
        // each shard gets its own delivery.
        const auto* opt = cluster_config_registry::find(cluster_config_registry::option_name::object_storage_page_cache_populate_on_flush);
        _populate_on_flush_logger = ccm.register_config_callback(sstring(opt->name),
                [this] (const cluster_config_registry::option& opt, const cluster_config_manager::lookup_context& ctx, std::optional<sstring> value) {
            auto table = std::make_pair(ctx.keyspace_name.value_or(""), ctx.table_name.value_or(""));
            bool enabled = cluster_config_registry::to_boolean(opt, value);
            if (enabled ? _tables_caching_flushes.insert(table).second : _tables_caching_flushes.erase(table) > 0) {
                pclogger.info("Caching on flush to the object storage page cache is {} for {}.{}",
                        enabled ? "enabled" : "disabled", table.first, table.second);
            }
            return make_ready_future<>();
        });
    }
}

future<> object_storage_page_cache_table::unplug_cluster_config() noexcept {
    // The settings keep their last values.
    if (_space_amplification_limit_registration) {
        co_await _space_amplification_limit_registration->stop();
        _space_amplification_limit_registration.reset();
    }
    if (_populate_on_flush_logger) {
        co_await _populate_on_flush_logger->stop();
        _populate_on_flush_logger.reset();
        _tables_caching_flushes.clear();
    }
    _cluster_config = nullptr;
}

future<> object_storage_page_cache_table::set_space_amplification_limit(double space_amplification_limit) {
    co_await _db.container().invoke_on_all([space_amplification_limit] (replica::database& db) {
        if (auto* cache = db.get_object_storage_page_cache()) {
            cache->_space_amplification_limit = space_amplification_limit;
        }
    });
}

// The cache writes its tables by applying mutations to them directly,
// not with internal CQL statements: a statement adds the cost of its
// execution, and of the coordinator's write path - in a benchmark, writing
// directly cut a write's instructions by a third - and the cache writes
// often: a page for each page which a read misses, and a hit for each page
// which is hit. The mutations are of this shard's partitions (or of shards
// which no longer exist, which are stored on the last shard - see
// this_shard_token_range()), so they are applied on this shard.
future<> object_storage_page_cache_table::apply(mutation m, db::timeout_clock::time_point timeout) {
    auto s = m.schema();
    co_await _db.apply(std::move(s), freeze(m), {}, db::commitlog_force_sync::no, timeout);
}

future<> object_storage_page_cache_table::put_page(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout) {
    return do_put_page(sst, component, offset, std::move(data), timeout).discard_result();
}

future<bool> object_storage_page_cache_table::do_put_page(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout) {
    utils::get_local_injector().inject("object_storage_page_cache_put_page", [] {
        throw std::runtime_error("object_storage_page_cache_put_page: injected error");
    });
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). Not caching a page is harmless.
        co_return false;
    }
    if (!adds_pages()) {
        // See check_clean_shutdown().
        _stats.unwritten_pages++;
        co_return false;
    }
    auto component_code = encode_component(component);
    // The hits row is written first: the count of the cache's bytes finds
    // pages only through their hits rows, so if the page's write fails, a
    // hits row without a page is counted harmlessly, while a page without a
    // hits row would stay uncounted until its sstable is deleted. Not
    // writing last_hit means that a page which is cached again keeps its
    // last hit.
    //
    // The cache's tables are written in the memory of the user's writes
    // (see maybe_write_in_user_memory()), so when that memory is full - say,
    // because writes are faster than the flushes of memtables, or the
    // cache's disk is full - the write waits for memory, and so does the
    // read which caches the page, as a write would - until the read's
    // timeout, after which the page isn't cached. The pages which a
    // compaction or a memtable flush copies are written without memtables
    // (see copied_pages_writer_impl), so a flush never waits here for the
    // memory which only it can free.
    co_await apply(hits_mutation(this_shard(), sst.uuid(), component_code, int64_t(offset),
            int32_t(data.size()), std::nullopt), timeout);
    note_page_written();
    // If the page's write fails, the failure is passed on only after the
    // hits row is counted (see below).
    std::exception_ptr error;
    try {
        utils::get_local_injector().inject("object_storage_page_cache_put_page_write_error", [] {
            throw std::runtime_error("object_storage_page_cache_put_page_write_error: injected error");
        });
        co_await apply(page_mutation(this_shard(), sst.uuid(), component_code, int64_t(offset),
                bytes(reinterpret_cast<const int8_t*>(data.get()), data.size())), timeout);
    } catch (...) {
        error = std::current_exception();
    }
    // A hits row without its page is counted like a page - recount_cache()
    // counts it too - until its sstable is evicted, which subtracts its size.
    // A page which was already cached is counted twice, until the bytes are
    // recounted.
    add_page_bytes(sst.uuid(), data.size());
    if (error) {
        std::rethrow_exception(std::move(error));
    }
    co_return true;
}

namespace {

// An sstable of one of the cache's tables which is written directly, not
// through a memtable, with one partition, whose rows are given in their
// order (see copied_pages_writer_impl). Started by start(); then finish()
// and add() add it to the table, and abort() deletes it if it isn't added.
class direct_sstable_writer {
    replica::table& _table;
    reader_permit _permit;
    sstables::sstable_writer_config _cfg;
    sstables::shared_sstable _sst;
    std::optional<queue_reader_handle> _handle;
    std::optional<future<>> _written;
public:
    direct_sstable_writer(replica::table& table, reader_permit permit)
        : _table(table)
        , _permit(std::move(permit))
        , _cfg(table.get_sstables_manager().configure_writer("object_storage_page_cache"))
    {
        // The sstable is sealed only when it is added to the table, so a
        // crash before that leaves nothing of it in the table: the next
        // startup deletes it.
        _cfg.leave_unsealed = true;
    }

    bool started() const noexcept {
        return bool(_sst);
    }

    // Starts the sstable, and its partition.
    future<> start(const partition_key& key) {
        auto s = _table.schema();
        auto [reader, handle] = make_queue_reader(s, _permit);
        _sst = _table.make_sstable();
        _handle.emplace(std::move(handle));
        _written = _sst->write_components(std::move(reader), 1, s, _cfg, encoding_stats{});
        co_await _handle->push(mutation_fragment_v2(*s, _permit, partition_start(dht::decorate_key(*s, key), tombstone())));
    }

    // Writes the only row of the mutation, which must be of the sstable's
    // partition, and come after the rows written before it.
    future<> push(mutation m) {
        auto s = m.schema();
        auto& row = *m.partition().clustered_rows().begin();
        co_await _handle->push(mutation_fragment_v2(*s, _permit, clustering_row(std::move(row))));
    }

    // Ends the sstable, and waits until it is written.
    future<> finish() {
        auto s = _table.schema();
        co_await _handle->push(mutation_fragment_v2(*s, _permit, partition_end()));
        _handle->push_end_of_stream();
        co_await std::exchange(_written, std::nullopt).value();
        co_await _sst->open_data();
    }

    // Adds the finished sstable to the table.
    future<> add() {
        auto on_add = [sst = _sst, backup = _cfg.backup] (sstables::shared_sstable added) -> future<> {
            if (added == sst) {
                co_await added->seal_sstable(backup);
            }
        };
        // If it fails, add_new_sstable_and_update_cache() deletes the sstable.
        co_await _table.add_new_sstable_and_update_cache(std::exchange(_sst, nullptr), std::move(on_add));
    }

    // Stops writing the sstable, and deletes it - if it was started, and
    // wasn't added.
    future<> abort() noexcept {
        if (_handle && !_handle->is_terminated()) {
            _handle->abort(std::make_exception_ptr(std::runtime_error("copy to the object storage page cache aborted")));
        }
        if (_written) {
            // The write fails, because it was aborted.
            co_await std::exchange(_written, std::nullopt)->handle_exception([] (std::exception_ptr) {});
        }
        if (auto sst = std::exchange(_sst, nullptr)) {
            try {
                co_await sst->unlink();
            } catch (...) {
                // The next startup deletes the unsealed sstable.
                pclogger.warn("Failed to delete sstable {}: {}", sst->get_filename(), std::current_exception());
            }
        }
    }
};

} // anonymous namespace

// Writes the pages of a component to two sstables, which are added to the
// tables when the component ends: one of pagecache_hits, with the rows of
// the pages, and one of pagecache, with the pages. The pages are written as
// they come, so the writer holds only the buffers of the sstables' writers,
// whatever the component's size.
//
// The hits sstable is added first, so that a page is never without its row
// (see do_put_page()). The pages are counted in the cache's bytes as they are
// written - a count which starts meanwhile adds them to its own (see
// _counts_added) - and if they aren't cached after all, close() subtracts
// them. Counting the pages only once their rows are visible would need to
// remember each page, whatever the component's size.
class object_storage_page_cache_table::copied_pages_writer_impl : public sstables::object_storage_page_cache::copied_pages_writer {
    object_storage_page_cache_table& _cache;
    // drain() waits until the writer is closed.
    gate::holder _operation;
    sstables::sstable_id _sst;
    int8_t _component_code;
    // Held in a unique_ptr, so that if the writer is destroyed before it is
    // closed, its sstables are deleted in the background.
    struct sstables_writers {
        direct_sstable_writer hits;
        direct_sstable_writer pages;
    };
    std::unique_ptr<sstables_writers> _writers;
    // The bytes of the pages written, which are counted in the cache's
    // bytes, but not cached unless finish() succeeds.
    uint64_t _bytes = 0;
    uint64_t _pages = 0;
    bool _finished = false;
    // Whether the pages are in the cache's _pages_being_copied.
    bool _being_copied = false;
public:
    copied_pages_writer_impl(object_storage_page_cache_table& cache, gate::holder operation,
            sstables::sstable_id sst, sstables::component_type component)
        : _cache(cache)
        , _operation(std::move(operation))
        , _sst(sst)
        , _component_code(encode_component(component))
    {
        auto& db = cache._db;
        auto permit = [&] (const replica::table& table) {
            return db.object_storage_page_cache_semaphore().make_tracking_only_permit(table.schema(),
                    "object_storage_page_cache_copy", db::no_timeout, {});
        };
        auto& hits = db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS);
        auto& pages = db.find_column_family(SYSTEM_CACHE, PAGECACHE);
        _writers = std::make_unique<sstables_writers>(direct_sstable_writer(hits, permit(hits)), direct_sstable_writer(pages, permit(pages)));
    }

    ~copied_pages_writer_impl() {
        if (_writers) {
            // Not closed: the sstables are deleted in the background, and
            // drain() waits for it.
            (void)abort(std::move(_writers)).finally([operation = std::move(_operation)] {});
            uncount();
        }
    }

    virtual future<bool> put(uint64_t offset, temporary_buffer<char> data, std::optional<db_clock::time_point> last_hit) override {
        utils::get_local_injector().inject("object_storage_page_cache_put_page", [] {
            throw std::runtime_error("object_storage_page_cache_put_page: injected error");
        });
        if (!_cache.adds_pages()) {
            // See check_clean_shutdown().
            _cache.get_stats().unwritten_pages++;
            co_return false;
        }
        auto shard = this_shard();
        if (!_writers->pages.started()) {
            co_await _writers->hits.start(cache_partition_key(*hits_schema(), shard, _sst.uuid()));
            co_await _writers->pages.start(page_partition_key(*schema(), shard, _sst.uuid(), _component_code));
        }
        auto size = data.size();
        co_await _writers->hits.push(hits_mutation(shard, _sst.uuid(), _component_code, int64_t(offset), int32_t(size), last_hit));
        co_await _writers->pages.push(page_mutation(shard, _sst.uuid(), _component_code, int64_t(offset),
                bytes(reinterpret_cast<const int8_t*>(data.get()), size)));
        _cache.add_page_bytes(_sst.uuid(), size);
        _cache._pages_being_copied[_sst.uuid()].add({size, 1});
        _being_copied = true;
        _bytes += size;
        _pages++;
        co_return true;
    }

    virtual future<> finish() override {
        if (!_writers->pages.started()) {
            // No page was written.
            co_return;
        }
        co_await _writers->hits.finish();
        co_await _writers->pages.finish();
        // Lets tests fail the copy after its sstables were written.
        utils::get_local_injector().inject("object_storage_page_cache_copy_finish", [] {
            throw std::runtime_error("object_storage_page_cache_copy_finish: injected error");
        });
        co_await _writers->hits.add();
        // From here on, the pages are counted rightly even if adding their
        // sstable fails: their rows are counted until their sstable is
        // evicted (see do_put_page()).
        _finished = true;
        co_await _writers->pages.add();
        stop_being_copied();
    }

    virtual future<> close() noexcept override {
        co_await abort(std::move(_writers));
        uncount();
    }

private:
    static future<> abort(std::unique_ptr<sstables_writers> writers) noexcept {
        co_await writers->hits.abort();
        co_await writers->pages.abort();
    }

    void stop_being_copied() noexcept {
        if (std::exchange(_being_copied, false)) {
            if (auto it = _cache._pages_being_copied.find(_sst.uuid()); it != _cache._pages_being_copied.end()) {
                it->second.subtract({_bytes, _pages});
                if (!it->second.pages) {
                    _cache._pages_being_copied.erase(it);
                }
            }
        }
    }

    void uncount() noexcept {
        stop_being_copied();
        if (!_finished) {
            // Unless forget_sstable() subtracted them already.
            if (auto it = _cache._counts.find(_sst.uuid()); it != _cache._counts.end()) {
                _cache._bytes -= std::min({_cache._bytes, _bytes, it->second.bytes});
            }
            for (auto* counts : {&_cache._counts, _cache._counts_added ? &*_cache._counts_added : nullptr}) {
                if (counts) {
                    if (auto it = counts->find(_sst.uuid()); it != counts->end()) {
                        it->second.subtract({_bytes, _pages});
                    }
                }
            }
        }
    }
};

std::unique_ptr<sstables::object_storage_page_cache::copied_pages_writer> object_storage_page_cache_table::make_copied_pages_writer(
        sstables::sstable_id sst, sstables::component_type component) {
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()).
        return nullptr;
    }
    return std::make_unique<copied_pages_writer_impl>(*this, std::move(*operation), sst, component);
}

// Reads the rows of an sstable's component in the given table of the cache,
// whose offsets are in [from, to), but at most max_rows of them - directly
// from the table, with a permit of a semaphore which never makes it wait (see
// cached_pages_reader), and the memory of the given limiter for the result.
static future<query::result_set> query_component(replica::database& db, query::result_memory_limiter& result_memory,
        std::string_view table_name, sstables::sstable_id sst,
        int8_t component_code, uint64_t from, uint64_t to, size_t max_rows, const char* op_name) {
    auto& table = db.find_column_family(object_storage_page_cache_table::SYSTEM_CACHE, table_name);
    auto s = table.schema();
    auto key = dht::decorate_key(*s, cache_partition_key(*s, this_shard(), sst.uuid()));
    auto cmd = query::read_command(s->id(), s->version(),
            partition_slice_builder(*s).with_range(query::clustering_range::make(
                    {cache_clustering_key(*s, component_code, int64_t(from)), true},
                    {cache_clustering_key(*s, component_code, int64_t(to)), false})).build(),
            query::max_result_size(query::result_memory_limiter::unlimited_result_size), query::tombstone_limit::max,
            query::row_limit(max_rows));
    auto ranges = dht::partition_range_vector{dht::partition_range::make_singular(key)};
    auto permit = db.object_storage_page_cache_semaphore().make_tracking_only_permit(s, op_name, db::no_timeout, {});
    auto result = co_await table.query(s, std::move(permit), cmd, query::result_options::only_result(), ranges, {},
            result_memory, db::no_timeout);
    co_return query::result_set::from_raw_result(s, cmd.slice, *result);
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
        utils::get_local_injector().inject("object_storage_page_cache_read_pages", [] {
            throw std::runtime_error("object_storage_page_cache_read_pages: injected error");
        });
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
        utils::get_local_injector().inject("object_storage_page_cache_read_pages", [] {
            throw std::runtime_error("object_storage_page_cache_read_pages: injected error");
        });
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
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). Not recording a hit only
        // makes the choice of pages to evict less accurate.
        co_return;
    }
    auto now = db_clock::now();
    // Recording the hits is only for choosing which pages to evict, so a
    // failure to record them doesn't fail the read of the pages.
    try {
        co_await coroutine::parallel_for_each(offsets, [&] (int64_t offset) -> future<> {
            co_await apply(hits_mutation(this_shard(), sst.uuid(), component_code, offset, std::nullopt, now), timeout);
        });
    } catch (const timed_out_error&) {
        // The writes waited for memory until the read's timeout: the read is
        // late already, so it doesn't wait for more.
    } catch (...) {
        static thread_local logging::logger::rate_limit rate_limit{std::chrono::minutes(1)};
        _stats.hit_recording_errors++;
        pclogger.log(log_level::warn, rate_limit, "Failed to record hits in the object storage page cache: {}", std::current_exception());
    }
}

future<std::vector<sstables::object_storage_page_cache::page_hits>>
object_storage_page_cache_table::get_page_hits(sstables::sstable_id sst, sstables::component_type component,
        uint64_t from, uint64_t to, size_t max_pages) {
    utils::get_local_injector().inject("object_storage_page_cache_get_page_hits", [] {
        throw std::runtime_error("object_storage_page_cache_get_page_hits: injected error");
    });
    // Read directly from the table, like cached_pages_reader: reads through the
    // cache, and compaction, ask which pages are cached while they hold their
    // permits.
    auto rs = co_await query_component(_db, *_page_hits_result_memory, PAGECACHE_HITS, sst, encode_component(component),
            from, to, max_pages, "object_storage_page_cache_get_page_hits");
    std::vector<page_hits> ret;
    ret.reserve(rs.rows().size());
    for (const auto& row : rs.rows()) {
        ret.push_back(page_hits{
            .offset = uint64_t(row.get_nonnull<int64_t>("offset")),
            .size = uint64_t(std::max(0, row.get<int32_t>("size").value_or(0))),
            .last_hit = row.get<db_clock::time_point>("last_hit"),
        });
    }
    co_return ret;
}

future<> object_storage_page_cache_table::evict_sstable(sstables::sstable_id sst) {
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). The sstable's pages are
        // evicted on the next startup, with the other orphans (see
        // evict_other_sstables()).
        co_return;
    }
    // While the cache is counted (see _count_lock) - rarely, but for minutes
    // in a large cache - this waits, and so does the deletion of the
    // sstable's objects, which evicts its pages first.
    auto count_lock = co_await get_shared_lock(_count_lock);
    // If a deletion fails, the pages which it didn't delete need to be
    // counted again.
    auto recount = defer([this] () noexcept {
        _recount_needed = true;
        _background_wakeup.signal();
    });
    // Pages which are cached meanwhile are counted, although they may be
    // deleted here, until the bytes are recounted. Another eviction of
    // the sstable which runs meanwhile - say, when ALTER KEYSPACE removed the
    // 'disk_cache' option of its keyspace, added it, and removed it again
    // (see sstables_manager::evict_table_from_page_cache()) - finds its pages
    // no longer counted.
    _stats.sstable_evictions += forget_sstable(sst.uuid()).pages;
    for (const auto& component : cached_component_codes()) {
        co_await apply(component_deletion(this_shard(), sst.uuid(), component));
    }
    co_await apply(hits_sstable_deletion(this_shard(), sst.uuid()));
    recount.cancel();
}

future<> object_storage_page_cache_table::evict_other_sstables(const std::unordered_set<sstables::sstable_id>& live) {
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). The orphans are evicted on
        // the next startup.
        co_return;
    }
    // Also if a query below fails, after it deleted some of the orphans.
    auto recount = defer([this] () noexcept {
        _recount_needed = true;
        _background_wakeup.signal();
    });
    // The queries read only this shard's partitions - including, on the last
    // shard, those of shards which no longer exist, whose pages are of no
    // use to any shard (see this_shard_token_range()).
    auto range = this_shard_token_range();
    auto first = range.start()->value().raw();
    auto last = range.end()->value().raw();
    // The partition of another shard number, which no longer exists, is on
    // this shard too, so the deletions below don't leave it either.
    auto orphan = [&] (const cql3::untyped_result_set_row& row) {
        return row.get_as<int16_t>("shard") != this_shard() || !live.contains(sstables::sstable_id(row.get_as<utils::UUID>("sstable")));
    };
    static const auto select_pages = fmt::format("SELECT DISTINCT shard, sstable, component FROM {}.{} "
            "WHERE token(shard, sstable, component) >= ? AND token(shard, sstable, component) <= ?", SYSTEM_CACHE, PAGECACHE);
    co_await _qp.query_internal(select_pages, db::consistency_level::ONE, {first, last},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
        if (orphan(row)) {
            co_await apply(component_deletion(row.get_as<int16_t>("shard"), row.get_as<utils::UUID>("sstable"), row.get_as<int8_t>("component")));
        }
        co_return stop_iteration::no;
    });
    static const auto select_hits = fmt::format("SELECT DISTINCT shard, sstable FROM {}.{} "
            "WHERE token(shard, sstable) >= ? AND token(shard, sstable) <= ?", SYSTEM_CACHE, PAGECACHE_HITS);
    co_await _qp.query_internal(select_hits, db::consistency_level::ONE, {first, last},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
        if (orphan(row)) {
            co_await apply(hits_sstable_deletion(row.get_as<int16_t>("shard"), row.get_as<utils::UUID>("sstable")));
        }
        co_return stop_iteration::no;
    });
    // The deletions don't subtract the orphans' pages from _bytes, so they
    // don't wait for a count which may be in progress (see _count_lock): the
    // background fiber recounts the cache after them, and its count replaces
    // any earlier one. It does so in the background because a count scans
    // all of the shard's pagecache_hits, and this function runs while the
    // node starts - so recount, above, asks for it when this returns.
}

future<> object_storage_page_cache_table::copy_sstable_from_shard(sstables::sstable_id sst, shard_id from) {
    auto operation = _operations.try_hold();
    if (!operation || !adds_pages()) {
        // The cache was drained (see drain()), or adds no pages now (see
        // adds_pages()). The pages which aren't copied will be read again
        // from the object store.
        co_return;
    }
    // Unlike the other queries, these read the partitions of another shard,
    // so they are executed on that shard.
    // Each page's hits row is written before the page, as put_page() writes
    // them: if the copy fails in the middle, a hits row without a page is
    // harmless, but a page without a hits row would stay, uncounted, until
    // its sstable is deleted. The hits rows also have when the pages were
    // last hit. The rows are read first, but a row with a size is written,
    // and counted, only with its page - a page which isn't found isn't
    // copied.
    static const auto select_hits = fmt::format("SELECT component, offset, last_hit, size FROM {}.{} WHERE shard = ? AND sstable = ?",
            SYSTEM_CACHE, PAGECACHE_HITS);
    // A crash may leave pages of the old shard without their rows, or with
    // rows without a size, until its reconcile() adds them - which doesn't
    // see their copies. So the rows with a size are remembered - in the order
    // in which the query returns them, as the query of the pages returns
    // those - and the copy of a page without one counts it, as reconcile()
    // does.
    struct sized_row {
        int64_t offset;
        int32_t size;
        int8_t component;
        std::optional<db_clock::time_point> last_hit;
    };
    // The rows are held until the pages are copied: 32 bytes for each cached
    // page of the sstable - say, 80 MB if all of a 5 GB sstable is cached, in
    // 2 KiB chunks - but only while a tablet moves between shards, which
    // copies its sstables one at a time. Reading the rows along with the
    // pages, a page of results of each query at a time, would hold only those,
    // but would complicate the copy more than it's worth for now.
    utils::chunked_vector<sized_row> sized;
    co_await _qp.query_internal(select_hits, db::consistency_level::ONE, {int16_t(from), sst.uuid()},
            cql3::query_processor::default_internal_page_size,
            [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
        auto component = row.get_as<int8_t>("component");
        auto offset = row.get_as<int64_t>("offset");
        auto size = row.get_opt<int32_t>("size");
        auto last_hit = row.get_opt<db_clock::time_point>("last_hit");
        if (!adds_pages()) {
            // The cache stopped adding pages during the copy (see
            // adds_pages()).
            co_return stop_iteration::yes;
        }
        if (!size) {
            co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, std::nullopt, last_hit));
            co_return stop_iteration::no;
        }
        sized.push_back(sized_row{.offset = offset, .size = *size, .component = component, .last_hit = last_hit});
        co_return stop_iteration::no;
    });
    static const auto select = fmt::format("SELECT component, offset, page FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ?",
            SYSTEM_CACHE, PAGECACHE);
    // A page may be as large as a compressed chunk, but the query's paging
    // limits each of its pages of results to the page size in bytes (1 MiB
    // by default), so many cached pages can be read at a time. The
    // components are read in the order in which pagecache_hits sorts them,
    // as the rows above were.
    size_t next_sized = 0;
    for (const auto& component_code : cached_component_codes()) {
        if (!adds_pages()) {
            break;
        }
        co_await _qp.query_internal(select, db::consistency_level::ONE, {int16_t(from), sst.uuid(), component_code},
                cql3::query_processor::default_internal_page_size,
                [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
            auto component = row.get_as<int8_t>("component");
            auto offset = row.get_as<int64_t>("offset");
            if (!adds_pages()) {
                // As above. The pages copied so far have rows in
                // pagecache_hits, and the rows without a page are harmless
                // (see put_page()).
                co_return stop_iteration::yes;
            }
            auto page = row.get_blob_unfragmented("page");
            // The rows with a size before the page lost their pages since they
            // were read, so they aren't copied.
            while (next_sized < sized.size()
                    && std::pair(sized[next_sized].component, sized[next_sized].offset)
                            < std::pair(component, offset)) {
                next_sized++;
            }
            if (next_sized < sized.size() && sized[next_sized].component == component && sized[next_sized].offset == offset) {
                const auto& r = sized[next_sized];
                co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, r.size, r.last_hit));
                add_page_bytes(sst.uuid(), r.size);
            } else {
                // Without a hit, unless it was hit since the old shard restarted,
                // as reconcile() does - the row without a size, written above,
                // keeps it.
                auto size = int32_t(page.size());
                co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, size, std::nullopt));
                add_page_bytes(sst.uuid(), size);
            }
            // Lets tests pause between a page's row and the page.
            co_await utils::get_local_injector().inject("object_storage_page_cache_copy_page",
                    utils::wait_for_message(std::chrono::minutes(5)), false);
            note_page_written();
            co_await apply(page_mutation(this_shard(), sst.uuid(), component, offset, std::move(page)));
            co_return stop_iteration::no;
        });
    }
}

void object_storage_page_cache_table::add_page_bytes(utils::UUID sstable, uint64_t size) {
    _bytes += size;
    _bytes_added += size;
    _counts[sstable].add({size, 1});
    if (_counts_added) {
        (*_counts_added)[sstable].add({size, 1});
    }
}

void object_storage_page_cache_table::replace_counts(page_counts counts) {
    if (_counts_added) {
        for (const auto& [sstable, added] : *_counts_added) {
            counts[sstable].add(added);
        }
        _counts_added.reset();
    }
    _bytes = 0;
    for (const auto& [sstable, count] : counts) {
        _bytes += count.bytes;
    }
    _counts = std::move(counts);
}

// Adds the pages being copied to the pages cached since a count started (see
// _pages_being_copied). If a copy adds its sstables before the count reads
// them, its pages are counted twice, until the next count.
void object_storage_page_cache_table::count_pages_being_copied() {
    for (const auto& [sstable, count] : _pages_being_copied) {
        (*_counts_added)[sstable].add(count);
    }
}

object_storage_page_cache_table::page_count object_storage_page_cache_table::forget_sstable(utils::UUID sstable) {
    page_count count;
    if (auto it = _counts.find(sstable); it != _counts.end()) {
        count = it->second;
        _bytes -= std::min(_bytes, count.bytes);
        _counts.erase(it);
    }
    if (_counts_added) {
        _counts_added->erase(sstable);
    }
    _pages_being_copied.erase(sstable);
    return count;
}

future<> object_storage_page_cache_table::recount_cache() {
    auto range = this_shard_token_range();
    auto first = range.start()->value().raw();
    auto last = range.end()->value().raw();
    static const auto query = fmt::format("SELECT sstable, size FROM {}.{} "
            "WHERE token(shard, sstable) >= ? AND token(shard, sstable) <= ?", SYSTEM_CACHE, PAGECACHE_HITS);
    // Pages evicted during the count would be subtracted from _bytes, which
    // the count then replaces - with a count which may include them. So the
    // evictions wait for the count (see _count_lock). It only reads
    // pagecache_hits, so it doesn't wait for them in turn.
    auto count_lock = co_await get_unique_lock(_count_lock);
    auto started = std::chrono::steady_clock::now();
    uint64_t rows = 0;
    page_counts counts;
    _counts_added.emplace();
    // The pages which copies in progress wrote aren't in pagecache_hits
    // yet, so the count doesn't read them: it counts them as if they were
    // cached after it started. If a copy adds its sstables before the
    // count reads them, they are counted twice, until the next count.
    count_pages_being_copied();
    auto counts_done = defer([this] () noexcept { _counts_added.reset(); });
    co_await _qp.query_internal(query, db::consistency_level::ONE, {first, last},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) {
        rows++;
        if (auto size = row.get_or<int32_t>("size", 0)) {
            counts[row.get_as<utils::UUID>("sstable")].add({uint64_t(size), 1});
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    co_await utils::get_local_injector().inject("object_storage_page_cache_counted",
            utils::wait_for_message(std::chrono::minutes(5)), false);
    // The pages added while the query ran may or may not have been counted
    // by it, so count them again: counting a page twice only makes the count
    // a little too high, until the next count, while not counting it at all
    // would leave it out until then.
    replace_counts(std::move(counts));
    _bytes_counted = true;
    // A count scans all of the shard's pagecache_hits, which may take long in
    // a large cache - so say when it ended, and how long it took.
    pclogger.info("Counted {} bytes in {} pages of the object storage page cache, in {:.3f} seconds",
            _bytes, rows, std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count());
}

void object_storage_page_cache_table::start(scheduling_group sg) {
    register_metrics();
    _clearing_clean_shutdown = true;
    _background_fiber = with_scheduling_group(sg, [this] { return run_in_background(); });
}

void object_storage_page_cache_table::register_metrics() {
    namespace sm = seastar::metrics;
    auto reads = sm::label("reads");
    auto reason = sm::label("reason");
    auto operation = sm::label("operation");
    // Every shard exports each of its metrics as a series of its own, and a
    // node which has no keyspace with disk_cache never uses the cache. So the
    // counters are exported only once they aren't zero: such a node exports
    // only gauges.
    _metrics.add_group("object_storage", {
        sm::make_counter("page_cache_hits", [this] { return _stats.populating.hits; },
                sm::description("Pages read from the object storage page cache, by reads which may populate it"), {reads("populating")}).set_skip_when_empty(),
        sm::make_counter("page_cache_hits", [this] { return _stats.non_populating.hits; },
                sm::description("Pages read from the object storage page cache, by reads with BYPASS CACHE and background reads"), {reads("non_populating")}).set_skip_when_empty(),
        sm::make_counter("page_cache_misses", [this] { return _stats.populating.misses; },
                sm::description("Pages read from the object store through the object storage page cache, by reads which may populate it"), {reads("populating")}).set_skip_when_empty(),
        sm::make_counter("page_cache_misses", [this] { return _stats.non_populating.misses; },
                sm::description("Pages read from the object store through the object storage page cache, by reads with BYPASS CACHE and background reads"), {reads("non_populating")}).set_skip_when_empty(),
        sm::make_gauge("page_cache_bytes", [this] { return _bytes; },
                sm::description("Bytes in the object storage page cache")),
        sm::make_counter("page_cache_object_reads", [this] { return _stats.object_reads; },
                sm::description("Requests which reads through the object storage page cache sent to the object store")).set_skip_when_empty(),
        sm::make_counter("page_cache_object_read_bytes", [this] { return _stats.object_read_bytes; },
                sm::description("Bytes which reads through the object storage page cache requested from the object store")).set_skip_when_empty(),
        sm::make_counter("page_cache_evictions", [this] { return _stats.sstable_evictions; },
                sm::description("Pages evicted from the object storage page cache because their sstable was deleted"), {reason("sstable_deleted")}).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.read_errors; },
                sm::description("Failures to read the object storage page cache, after which the object store was read instead"), {operation("read")}).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.write_errors; },
                sm::description("Failures to write pages to the object storage page cache"), {operation("write")}).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.hit_recording_errors; },
                sm::description("Failures to record hits of pages of the object storage page cache"), {operation("record_hits")}).set_skip_when_empty(),
        sm::make_counter("page_cache_unwritten_pages", [this] { return _stats.unwritten_pages; },
                sm::description("Pages which weren't cached in the object storage page cache, because the cache was starting")).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.eviction_errors; },
                sm::description("Failures to evict pages from the object storage page cache"), {operation("evict")}).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.checksum_errors; },
                sm::description("Ranges of sstables read through the object storage page cache which failed their checksum, "
                        "and were read again from the object store, replacing the cached pages which held them"), {operation("checksum")}).set_skip_when_empty(),
        sm::make_counter("page_cache_bypasses", [this] { return _stats.dup_bypasses; },
                sm::description("Index files of sstables which use the object storage page cache, duplicated for resharding, which read without it"), {reason("dup")}).set_skip_when_empty(),
        sm::make_counter("page_cache_bypasses", [this] { return _stats.transform_bypasses; },
                sm::description("Reads of sstables which use the object storage page cache, transformed by a file I/O extension in a way which prevents it"), {reason("transform")}).set_skip_when_empty(),
        sm::make_counter("page_cache_compaction_copies", [this] { return _stats.compaction_copied_pages; },
                sm::description("Pages which compaction wrote and copied to the object storage page cache, because their data was cached in its input sstables")).set_skip_when_empty(),
        sm::make_counter("page_cache_compaction_copied_bytes", [this] { return _stats.compaction_copied_bytes; },
                sm::description("Bytes of the pages which compaction wrote and copied to the object storage page cache")).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.compaction_errors; },
                sm::description("Failures of compaction to find which data of its input sstables was in the object storage page cache, or to copy pages to it"), {operation("compaction")}).set_skip_when_empty(),
        sm::make_counter("page_cache_flush_copies", [this] { return _stats.flush_copied_pages; },
                sm::description("Pages which memtable flushes wrote and copied to the object storage page cache")).set_skip_when_empty(),
        sm::make_counter("page_cache_flush_copied_bytes", [this] { return _stats.flush_copied_bytes; },
                sm::description("Bytes of the pages which memtable flushes wrote and copied to the object storage page cache")).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.flush_errors; },
                sm::description("Failures of memtable flushes to copy pages to the object storage page cache"), {operation("flush")}).set_skip_when_empty(),
    });
}

future<> object_storage_page_cache_table::drain() noexcept {
    if (_stopping) {
        // Drained, or being drained, by an earlier call.
        co_return;
    }
    _metrics.clear();
    _stopping = true;
    _background_wakeup.broken();
    _system_tables_replayed_cv.broken();
    if (_background_fiber) {
        co_await std::exchange(_background_fiber, std::nullopt).value();
    }
    // Stop the cache's compaction of pagecache (see maybe_compact_pages())
    // rather than wait for it - again, if it hadn't started yet when it was
    // asked to stop.
    while (_compacting_pages) {
        auto id = schema()->id();
        co_await _db.get_compaction_manager().stop_ongoing_compactions("object storage page cache drain", std::nullopt,
                [id] (const compaction::compaction_group_view* v) { return v->schema()->id() == id; });
        if (_compacting_pages) {
            co_await sleep(std::chrono::milliseconds(10));
        }
    }
    co_await _operations.close();
    co_await record_clean_shutdown();
}

future<> object_storage_page_cache_table::stop() noexcept {
    // Nothing is left to do after drain(): the readers which may have used
    // the cache after it are gone, and they wrote nothing.
    co_await drain();
}

// How often the background fiber checks whether to compact pagecache (see
// maybe_compact_pages()).
static std::chrono::milliseconds compaction_check_period();

future<> object_storage_page_cache_table::run_in_background() {
    // The cache is plugged before the system keyspaces are loaded, so
    // retry counting its bytes until they are. Their tables exist before
    // their sstables are loaded, and a read then finds none of their rows
    // - so wait until the cache's tables are writable, which the system
    // keyspaces' tables are made only after all of them are loaded (see
    // system_keyspace::mark_writable()).
    auto loaded = [this] {
        return _db.find_column_family(SYSTEM_CACHE, PAGECACHE).ready_for_writes()
                && _db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS).ready_for_writes();
    };
    std::optional<bool> clean_shutdown;
    while (!_stopping) {
        bool counted = false;
        bool was_loaded = false;
        try {
            was_loaded = loaded();
            if (was_loaded) {
                skip_timestamps_past_tables();
                if (!clean_shutdown) {
                    clean_shutdown = co_await check_clean_shutdown();
                }
                // A recount requested during this count may have deleted pages
                // which it counted, so it is done again.
                _recount_needed = false;
                co_await recount_cache();
                counted = true;
            }
        } catch (...) {
            pclogger.debug("Failed to count the bytes in the object storage page cache, will retry: {}", std::current_exception());
        }
        if (counted) {
            break;
        }
        try {
            // The system keyspaces are loaded soon after the cache is
            // plugged, so check often until they are - a node's startup, and
            // a test which waits for the count, shouldn't wait for a whole
            // period. A count which failed is retried after a second.
            co_await _background_wakeup.wait(was_loaded ? std::chrono::milliseconds(1000) : std::chrono::milliseconds(10));
        } catch (const condition_variable_timed_out&) {
        } catch (const broken_condition_variable&) {
            co_return;
        }
    }
    if (clean_shutdown && !_stopping) {
        // In the background: it waits for the replay of the system tables'
        // commitlog, and may read many pages. It holds _operations, which
        // drain() waits for.
        (void)after_system_tables_replayed(*clean_shutdown).handle_exception([] (std::exception_ptr ep) {
            pclogger.warn("Failed to look for pages of the object storage page cache without their rows in pagecache_hits: {}", ep);
        });
    }
    bool failed = false;
    while (!_stopping) {
        try {
            // Wake up at least once per compaction check period - shorter
            // than the flush period - to check whether to compact pagecache,
            // and to flush pagecache_hits if needed.
            try {
                co_await _background_wakeup.wait(compaction_check_period(), [this] {
                    return _stopping || _recount_needed;
                });
            } catch (const condition_variable_timed_out&) {
            }
            if (!_stopping && std::exchange(_recount_needed, false)) {
                try {
                    co_await recount_cache();
                } catch (...) {
                    _recount_needed = true;
                    throw;
                }
            }
            if (!_stopping) {
                co_await flush_if_needed();
                maybe_compact_pages();
            }
        } catch (const broken_condition_variable&) {
            break;
        } catch (...) {
            pclogger.warn("Failed to count or flush the object storage page cache: {}", std::current_exception());
            failed = true;
        }
        if (failed) {
            // Don't retry in a tight loop.
            failed = false;
            try {
                co_await _background_wakeup.wait(std::chrono::seconds(1));
            } catch (const condition_variable_timed_out&) {
            } catch (const broken_condition_variable&) {
                break;
            }
        }
    }
}

// The tables skip the commitlog, and are flushed separately, so a crash may
// leave pages without their rows in pagecache_hits (see flush_if_needed()) -
// which the count of the cache's bytes goes by: such a page would stay,
// uncounted, until its sstable is deleted. So after a crash, the
// cache looks for them, and adds their rows (reconcile()) - among the writes
// since the tables were last flushed (see flush_if_needed()). It does so only
// when the
// previous shutdown wasn't recorded as clean: drain() flushes both tables,
// and then records a clean shutdown in system.scylla_local - one record per
// shard, whose partitions of the tables are its own (see
// this_shard_token_range()). When the cache starts, the background fiber
// deletes the record, before the cache adds any page, so that a crash after
// that isn't taken for a clean shutdown. Both are flushed at once: the
// system keyspace's commitlog may not be replayed yet when the cache starts,
// and a crash of the machine may lose its last writes. (reconcile() reads
// the flushed-before timestamp, which isn't flushed, only after the replay
// - see after_system_tables_replayed().)
static sstring clean_shutdown_key() {
    return fmt::format("object_storage_page_cache_clean_shutdown_{}", this_shard_id());
}

// The key of this shard's flushed-before timestamp in system.scylla_local:
// the rows in pagecache_hits of the pages written before it are flushed (see
// flush_if_needed()).
static sstring rows_flushed_before_key() {
    return fmt::format("object_storage_page_cache_rows_flushed_before_{}", this_shard_id());
}

// Writes the value of a key of system.scylla_local - or deletes it, without a
// value - with the given timestamp, and flushes the table. Directly to the
// table's memtable, on the shard which owns the key, without the commitlog:
// when the cache records a clean shutdown, the storage proxy, through which
// internal CQL writes go, and the system keyspace's commitlog, are already
// closed - and the write is flushed anyway.
static future<> write_scylla_local_here(replica::database& db, sstring key, std::optional<sstring> value, api::timestamp_type ts) {
    auto& table = db.find_column_family(db::system_keyspace::NAME, db::system_keyspace::SCYLLA_LOCAL);
    auto s = table.schema();
    mutation m(s, partition_key::from_singular(*s, data_value(key)));
    if (value) {
        m.set_clustered_cell(clustering_key::make_empty(), "value", data_value(*value), ts);
    } else {
        m.partition().apply(tombstone(ts, gc_clock::now()));
    }
    co_await table.apply(m, {}, db::no_timeout);
    co_await table.flush();
}

static future<> write_scylla_local(replica::database& db, sstring key, std::optional<sstring> value, api::timestamp_type ts) {
    auto& table = db.find_column_family(db::system_keyspace::NAME, db::system_keyspace::SCYLLA_LOCAL);
    auto s = table.schema();
    auto dk = dht::decorate_key(*s, partition_key::from_singular(*s, data_value(key)));
    co_await db.container().invoke_on(table.shard_for_reads(dk.token()), [key = std::move(key), value = std::move(value), ts] (replica::database& db) {
        return write_scylla_local_here(db, key, value, ts);
    });
}

future<bool> object_storage_page_cache_table::check_clean_shutdown() {
    static const auto select = fmt::format("SELECT value, writetime(value) AS written FROM {}.{} WHERE key = ?",
            db::system_keyspace::NAME, db::system_keyspace::SCYLLA_LOCAL);
    auto key = clean_shutdown_key();
    auto rs = co_await _qp.execute_internal(select, {key}, cql3::query_processor::cache_internal::yes);
    bool clean = !rs->empty() && rs->one().has("value");
    if (clean) {
        // After the record's write, even if the clock went back since.
        auto ts = std::max(api::new_timestamp(), rs->one().get_as<int64_t>("written") + 1);
        co_await write_scylla_local(_db, std::move(key), std::nullopt, ts);
    } else {
        pclogger.info("No clean shutdown of the object storage page cache was recorded - the node crashed, or is new: looking "
                "for its pages without rows in pagecache_hits, which a crash may leave, in the background");
    }
    _reconciled = clean;
    _clearing_clean_shutdown = false;
    co_return clean;
}

future<> object_storage_page_cache_table::record_clean_shutdown() noexcept {
    if (!_reconciled) {
        co_return;
    }
    try {
        co_await _db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS).flush();
        co_await _db.find_column_family(SYSTEM_CACHE, PAGECACHE).flush();
        co_await write_scylla_local(_db, clean_shutdown_key(), sstring("true"), api::new_timestamp());
    } catch (...) {
        pclogger.warn("Failed to record a clean shutdown of the object storage page cache, so its next startup will look "
                "for its pages without rows in pagecache_hits: {}", std::current_exception());
    }
}

void object_storage_page_cache_table::system_tables_replayed() noexcept {
    _system_tables_replayed = true;
    _system_tables_replayed_cv.broadcast();
}

future<std::optional<std::pair<api::timestamp_type, api::timestamp_type>>> object_storage_page_cache_table::read_flushed_before(const sstring& key) {
    static const auto select = fmt::format("SELECT value, writetime(value) AS written FROM {}.{} WHERE key = ?",
            db::system_keyspace::NAME, db::system_keyspace::SCYLLA_LOCAL);
    auto rs = co_await _qp.execute_internal(select, {key}, cql3::query_processor::cache_internal::yes);
    if (rs->empty() || !rs->one().has("value")) {
        co_return std::nullopt;
    }
    co_return std::pair(boost::lexical_cast<api::timestamp_type>(rs->one().get_as<sstring>("value")),
            rs->one().get_as<int64_t>("written"));
}

future<> object_storage_page_cache_table::record_flushed_before(const sstring& key, api::timestamp_type flushed_before,
        std::optional<api::timestamp_type> ts) {
    try {
        auto& table = _db.find_column_family(db::system_keyspace::NAME, db::system_keyspace::SCYLLA_LOCAL);
        auto s = table.schema();
        auto dk = dht::decorate_key(*s, partition_key::from_singular(*s, data_value(key)));
        // The mutation is made on the shard which applies it, with that
        // shard's schema_ptr: a schema_ptr may not be copied on another shard.
        co_await _db.container().invoke_on(table.shard_for_reads(dk.token()),
                [&key, value = fmt::to_string(flushed_before), ts = ts.value_or(api::new_timestamp())] (replica::database& db) -> future<> {
            auto s = db.find_column_family(db::system_keyspace::NAME, db::system_keyspace::SCYLLA_LOCAL).schema();
            mutation m(s, partition_key::from_singular(*s, data_value(key)));
            m.set_clustered_cell(clustering_key::make_empty(), "value", data_value(value), ts);
            auto fm = freeze(m);
            co_await db.apply(s, fm, {}, db::commitlog_force_sync::no, db::no_timeout);
        });
    } catch (...) {
        // An older timestamp only makes reconcile() read more.
        static thread_local logging::logger::rate_limit rate_limit{std::chrono::minutes(1)};
        pclogger.log(log_level::warn, rate_limit, "Failed to record when the object storage page cache's tables were flushed: {}",
                std::current_exception());
    }
}

future<> object_storage_page_cache_table::after_system_tables_replayed(bool clean_shutdown) {
    auto operation = _operations.try_hold();
    if (!operation) {
        co_return;
    }
    try {
        co_await _system_tables_replayed_cv.wait([this] { return _system_tables_replayed; });
    } catch (const broken_condition_variable&) {
        co_return;
    }
    // The cache's writes since it was constructed have timestamps after
    // _started_ts. If the flushed-before timestamp is after it - the clock
    // went back since it was recorded - a crash before it is recorded again
    // would leave pages written since without their rows before it, where
    // reconcile() doesn't look for them. So it is lowered to _started_ts -
    // with a write timestamp after the old one's, which a replay of the
    // commitlog then doesn't override.
    auto key = rows_flushed_before_key();
    if (auto flushed_before = co_await read_flushed_before(key); flushed_before && flushed_before->first > _started_ts) {
        co_await record_flushed_before(key, _started_ts, std::max(api::new_timestamp(), flushed_before->second + 1));
    }
    if (!clean_shutdown) {
        co_await reconcile();
    }
}

// Calls func with the keys of this shard's pages in an sstable of pagecache
// which may have lost their rows in pagecache_hits in a crash - those written
// since the given flushed-before timestamp, since which the rows weren't
// flushed. The sstable alone doesn't tell whether they did, which reconcile()
// then looks up.
static future<> for_each_reconcile_candidate(replica::database& db, const replica::table& table, sstables::shared_sstable sst,
        api::timestamp_type since, std::function<future<>(utils::UUID, int8_t, int64_t)> func) {
    auto s = table.schema();
    auto permit = db.object_storage_page_cache_semaphore().make_tracking_only_permit(s, "object_storage_page_cache_reconcile", db::no_timeout, {});
    auto range = dht::to_partition_range(this_shard_token_range());
    auto reader = sst->make_reader(s, permit, range, s->full_slice());
    std::exception_ptr ex;
    try {
        std::optional<utils::UUID> sstable;
        int8_t component = 0;
        while (auto mf = co_await reader()) {
            if (mf->is_partition_start()) {
                auto key = mf->as_partition_start().key().key().explode(*s);
                // The partitions of shards which no longer exist, which are
                // in the last shard's range, are orphans, which
                // evict_other_sstables() evicts.
                sstable.reset();
                if (value_cast<int16_t>(short_type->deserialize(key[0])) == this_shard()) {
                    sstable = value_cast<utils::UUID>(uuid_type->deserialize(key[1]));
                    component = value_cast<int8_t>(byte_type->deserialize(key[2]));
                }
            } else if (mf->is_clustering_row() && sstable) {
                const auto& row = mf->as_clustering_row();
                if (row.marker().is_live() && row.marker().timestamp() >= since) {
                    auto key = row.key().explode(*s);
                    co_await func(*sstable, component, value_cast<int64_t>(long_type->deserialize(key[0])));
                }
            }
        }
    } catch (...) {
        ex = std::current_exception();
    }
    co_await reader.close();
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
}

future<> object_storage_page_cache_table::reconcile() {
    auto operation = _operations.try_hold();
    if (!operation) {
        co_return;
    }
    static const auto hits_query = fmt::format("SELECT size, last_hit FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ? AND offset = ?",
            SYSTEM_CACHE, PAGECACHE_HITS);
    static const auto page_query = fmt::format("SELECT page FROM {}.{} WHERE shard = ? AND sstable = ? AND component = ? AND offset = ?",
            SYSTEM_CACHE, PAGECACHE);
    // The sstables of pagecache with pages written since the rows were
    // flushed - all of them if the flush wasn't recorded.
    auto rows_flushed_before = co_await read_flushed_before(rows_flushed_before_key());
    uint64_t found_pages = 0;
    uint64_t found_bytes = 0;
    size_t read_sstables = 0;
    uint64_t read_bytes = 0;
    // Adds the row of a page, if it has none, or its size, if its row has
    // none.
    auto reconcile_page = [&] (utils::UUID sst, int8_t component, int64_t offset) -> future<> {
        auto rs = co_await _qp.execute_internal(hits_query, {this_shard(), sst, component, offset}, cql3::query_processor::cache_internal::yes);
        // A row without a size was written by a hit of the page after the
        // crash (see record_hits()).
        std::optional<db_clock::time_point> last_hit;
        if (!rs->empty()) {
            if (rs->one().has("size")) {
                co_return;
            }
            last_hit = rs->one().get_opt<db_clock::time_point>("last_hit");
        }
        // A page which is still cached had its row's size, if it had one,
        // when its row was read: a page is cached after its row is written.
        auto page_rs = co_await _qp.execute_internal(page_query, {this_shard(), sst, component, offset},
                cql3::query_processor::cache_internal::yes);
        if (page_rs->empty()) {
            co_return;
        }
        auto size = int32_t(page_rs->one().get_blob_unfragmented("page").size());
        // Without a hit, unless it was hit since the restart.
        co_await apply(hits_mutation(this_shard(), sst, component, offset, size, std::nullopt));
        add_page_bytes(sst, size);
        found_pages++;
        found_bytes += size;
    };
    auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE);
    auto since = rows_flushed_before ? rows_flushed_before->first : api::min_timestamp;
    // A snapshot of the table's sstables, which keeps them while they are
    // read, even if a compaction replaces them.
    auto sstables = table.get_sstables();
    for (const auto& sst : *sstables) {
        if (sst->get_stats_metadata().max_timestamp < since) {
            continue;
        }
        read_sstables++;
        read_bytes += sst->data_size();
        co_await for_each_reconcile_candidate(_db, table, sst, since, reconcile_page);
        if (_stopping) {
            co_return;
        }
    }
    if (found_pages) {
        note_page_written();
    }
    pclogger.info("Found {} pages, of {} bytes, of the object storage page cache without rows in pagecache_hits, and added their rows "
            "(read {} sstables, of {} bytes, with writes since the last flush)", found_pages, found_bytes, read_sstables, read_bytes);
    _reconciled = true;
}

// The tables skip the commitlog, so a crash loses what their memtables hold.
// But the count of the cache's bytes finds pages only through their rows in
// pagecache_hits, so a crash must not leave a page in pagecache without its
// row in pagecache_hits. A page's row in pagecache_hits is written before the
// page (put_page()), but when memtables take too much memory, the largest one
// is flushed - almost always pagecache's - so pagecache_hits' rows could stay
// in memory for long, while their pages are flushed.
//
// So the background fiber, every flush_period, flushes pagecache_hits if
// pages were written since it was last flushed, and pagecache's memtable was
// sealed, to be flushed, after the first of them was written. Flushing it at
// other times would protect no page - until pagecache's memtable is flushed, a
// crash loses the pages in it along with their rows - and would write tiny
// sstables, and compact them, even when the cache writes only a few pages,
// as when nearly all reads hit it. Then a crash leaves without their rows
// only pages which flushes of pagecache in about the last flush_period
// before it wrote. Recorded hits don't require a flush: losing them is
// harmless. pagecache, whose memtable is large, is flushed only when it
// fills - flushing it often would make its sstables small, and the
// compactions which merge them would rewrite the cache's pages more times.
//
// After the flush, the cache records in system.scylla_local a timestamp
// taken before it (see next_timestamp()): the rows of the pages written
// before it are flushed. A page is written after its row in pagecache_hits,
// with a later timestamp, so a page written before the timestamp had its row
// applied before the flush, which persisted it. So after a crash, reconcile()
// reads only the sstables of pagecache with writes since: normally only
// those which its last flush wrote. The timestamp is written through the
// commitlog, rather than flushed: a crash which loses its last write leaves
// an older one, which only makes reconcile() read more. It advances only
// while every page has its row (see _reconciled), so a crash during
// reconcile() leaves the timestamp from which it reads.
future<> object_storage_page_cache_table::flush_if_needed(bool now) {
    if (!now && lowres_clock::now() - _last_flush < flush_period) {
        co_return;
    }
    _last_flush = lowres_clock::now();
    auto switches = _db.find_column_family(SYSTEM_CACHE, PAGECACHE).get_stats().memtable_switch_count;
    if (!_pages_written || switches == _pages_memtable_switches) {
        co_return;
    }
    _pages_written = false;
    auto flushed_before = next_timestamp();
    co_await _db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS).flush();
    // Lets tests keep the timestamp, as if the table weren't flushed since.
    if (_reconciled && !utils::get_local_injector().enter("object_storage_page_cache_keep_flushed_before")) {
        co_await record_flushed_before(rows_flushed_before_key(), flushed_before);
    }
}

void object_storage_page_cache_table::note_page_written() {
    // Before the write, so that a seal which may come before the write ends
    // is counted after the page.
    if (!std::exchange(_pages_written, true)) {
        _pages_memtable_switches = _db.find_column_family(SYSTEM_CACHE, PAGECACHE).get_stats().memtable_switch_count;
    }
}

// Compacting all of pagecache: the pages of a deleted sstable are deleted by
// tombstones (see evict_sstable()), but the pages' disk space is freed only
// when a compaction merges the tombstone with the page. Incremental compaction
// doesn't find such pages: it chooses what to compact by the sizes of the
// sstables, and a tombstone is tiny - one partition tombstone deletes all the
// cached pages of a component, which may take gigabytes - so it may stay in a
// small sstable, while the pages which it deletes are compacted into the
// largest one. The pages which a compaction or a memtable flush copies to the
// cache are written to sstables of their own (see make_copied_pages_writer()),
// so their tombstones, which are applied to the memtable, meet them only in
// compaction - while a page in the memtable is deleted by a tombstone applied
// there at once. (Neither would a space amplification goal find the deleted
// pages: see schema().)
//
// So when this shard's pagecache sstables take more than
// _space_amplification_limit times the disk space which its pages need, the
// cache compacts them all. The disk space which the pages need is the bytes
// which the cache counts, times the disk space per byte of pages which the
// sstables took after the last such compaction (_disk_overhead) - the
// overhead of the pages' rows, which is larger for smaller pages. That
// overhead is the size of the sstable run which the compaction wrote, over
// the bytes counted when it started: the pages cached during the compaction
// are in neither, and the pages evicted during it are in both. The cache
// doesn't compact for less than min_garbage (per shard) of garbage, which in
// a small cache could be just the fixed sizes of its sstables' components -
// nor does a compaction which started with fewer bytes of pages than that
// change the overhead, which those fixed sizes would inflate.
//
// The limit is the object_storage_page_cache_space_amplification_limit
// option. In a cache whose sstables are deleted as fast as new pages are
// cached, each such compaction rewrites all of the pages after (limit - 1)
// times their bytes were added, so the limit trades disk space for writes,
// and which is better depends on the workload. One limit applies to the
// pages of all the tables cached on the node, which are in the same
// sstables.
//
// After such a compaction, the pages are also in one sstable run, so a lookup
// reads one sstable of pagecache, instead of one in each tier which holds
// pages of the component. So the cache compacts all of its sstables also when
// it changed little - less than quiet_fraction of its bytes were added in
// quiet_period() - and at least spread_fraction of its sstables' disk space
// is outside their largest run: for example, after the cache was filled, and
// is read without misses.
//
// Either compaction starts only when no other compaction of pagecache runs
// on this shard: while one does, its input and output both take disk space,
// and the cache's compactions would run back to back with those of a cache
// which changes a lot. It is a major compaction, which runs in the
// maintenance scheduling group, and drain() stops it.
static constexpr uint64_t min_garbage = 1024 * 1024;
static constexpr double quiet_fraction = 0.01;
static constexpr double spread_fraction = 0.1;

// The period after which a cache which changed little compacts its pages,
// and how often the background fiber checks whether to compact them - which
// tests shorten.
static std::chrono::milliseconds quiet_period() {
    if (auto ms = utils::get_local_injector().inject_parameter<int64_t>("object_storage_page_cache_compaction_timing", "quiet_ms")) {
        return std::chrono::milliseconds(*ms);
    }
    return std::chrono::minutes(10);
}

static std::chrono::milliseconds compaction_check_period() {
    if (auto ms = utils::get_local_injector().inject_parameter<int64_t>("object_storage_page_cache_compaction_timing", "check_ms")) {
        return std::chrono::milliseconds(*ms);
    }
    return std::chrono::seconds(10);
}

// The disk space of the table's sstables, and of each of their runs.
static std::pair<uint64_t, std::unordered_map<sstables::run_id, uint64_t>> disk_space_by_run(replica::table& table) {
    uint64_t disk = 0;
    std::unordered_map<sstables::run_id, uint64_t> runs;
    for (const auto& sst : *table.get_sstables()) {
        auto size = sst->bytes_on_disk();
        disk += size;
        runs[sst->run_identifier()] += size;
    }
    return {disk, std::move(runs)};
}

bool object_storage_page_cache_table::maybe_compact_pages() {
    auto now = lowres_clock::now();
    if (_bytes_added - _quiet_since_bytes_added > _bytes * quiet_fraction) {
        _quiet_since = now;
        _quiet_since_bytes_added = _bytes_added;
    }
    if (_stopping || _compacting_pages || !_bytes_counted) {
        return _compacting_pages;
    }
    auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE);
    auto [disk, runs] = disk_space_by_run(table);
    if (runs.empty()) {
        return false;
    }
    auto largest_run = std::ranges::max(runs | std::views::values);
    auto needed = _bytes * _disk_overhead;
    bool too_large = disk > needed * _space_amplification_limit && disk - needed >= min_garbage;
    bool spread = now - _quiet_since >= quiet_period() && disk - largest_run >= disk * spread_fraction;
    if (!too_large && !spread) {
        return false;
    }
    auto id = table.schema()->id();
    auto compacting = table.get_compaction_manager().get_compactions([id] (const compaction::compaction_group_view* v) {
        return v->schema()->id() == id;
    });
    if (!compacting.empty()) {
        return false;
    }
    auto operation = _operations.try_hold();
    if (!operation) {
        return false;
    }
    if (too_large) {
        pclogger.info("The object storage page cache's sstables take {} bytes on disk, for {} bytes of pages: compacting them",
                disk, _bytes);
    } else {
        pclogger.info("The object storage page cache changed little, and {} of the {} bytes of its sstables are outside their "
                "largest run: compacting them", disk - largest_run, disk);
    }
    _compacting_pages = true;
    (void)[] (object_storage_page_cache_table& cache, gate::holder) -> future<> {
        try {
            co_await cache.compact_pages();
        } catch (...) {
            if (cache._stopping) {
                pclogger.debug("Compacting the object storage page cache's sstables stopped: {}", std::current_exception());
            } else {
                cache._stats.eviction_errors++;
                pclogger.warn("Failed to compact the object storage page cache's sstables: {}", std::current_exception());
            }
        }
        cache._compacting_pages = false;
    }(*this, std::move(*operation));
    return true;
}

future<> object_storage_page_cache_table::compact_pages() {
    auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE);
    // Flush pagecache: the compaction must compact the deletions in its
    // memtable with the pages which they delete, and its output must hold
    // the pages in it, which the cache counts.
    co_await table.flush();
    if (_stopping) {
        co_return;
    }
    auto counted = _bytes;
    // These compactions may run often, and merge many sstables: unlike a
    // user's major compaction, they shouldn't postpone the regular
    // compactions of the user's tables which merge fewer sstables.
    co_await table.compact_all_sstables(tasks::make_empty_task_info(), replica::table::do_flush::no, false, {
        .postpone = compaction::postpone_smaller_compactions::no,
    });
    auto [disk, runs] = disk_space_by_run(table);
    if (counted >= min_garbage && !runs.empty()) {
        // The pages take at least their own size.
        _disk_overhead = std::max(1.0, double(std::ranges::max(runs | std::views::values)) / counted);
    }
}

} // namespace db
