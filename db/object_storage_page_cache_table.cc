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
#include <array>
#include <cmath>
#include <map>
#include <set>
#include <boost/lexical_cast.hpp>
#include <ranges>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/smp.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/util/defer.hh>
#include <seastar/core/metrics.hh>
#include "db/object_storage_page_cache_table.hh"
#include "db/cluster_config_registry.hh"
#include "db/config.hh"
#include "db/system_keyspace.hh"
#include "compaction/compaction_group_view.hh"
#include "compaction/compaction_manager.hh"
#include "compaction/exceptions.hh"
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
#include "utils/hash.hh"
#include "utils/log.hh"
#include "utils/murmur_hash.hh"
#include "utils/stall_free.hh"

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
    static thread_local auto schema = [] {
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
            .with_column("component", utf8_type, column_kind::partition_key)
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
    }();
    return schema;
}

// When each cached page was last hit - read from the cache by a read which
// may populate it - and its size, for choosing which pages to evict when
// the cache is full. Caching a page writes its row here without last_hit: so every
// cached page has a row here - choosing which pages to evict scans only
// this table - but a page which was read only once, when it was cached,
// has no hit, and so looks older than any page which was read again.
//
// This is a separate table from the pages, although its key has the same
// columns, because they are written very differently: a page is written
// once, and is large, while its row here is small, and is rewritten on
// every hit.
// Mixing them would make compaction rewrite the large pages again and
// again, because of the frequently rewritten hits. Also, choosing which
// pages to evict needs to scan only this small table.
schema_ptr object_storage_page_cache_table::hits_schema() {
    static thread_local auto schema = [] {
        auto id = generate_legacy_id(SYSTEM_CACHE, PAGECACHE_HITS);
        return schema_builder(this_smp_shard_count(), SYSTEM_CACHE, PAGECACHE_HITS, id)
            // The columns of the pagecache table's key, but all the rows of an
            // sstable are in one partition, so that the operations on all of
            // an sstable's cached pages - such as dropping them - read or
            // delete one partition. The shard places the partitions as in
            // the pagecache table.
            .with_column("shard", short_type, column_kind::partition_key)
            .with_column("sstable", uuid_type, column_kind::partition_key)
            .with_column("component", utf8_type, column_kind::clustering_key)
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
            // disk space, and it is only read by scans of a shard's whole
            // table, on each pass of the hand which evicts pages - so its
            // space amplification costs only the reading of the garbage in
            // each scan. Reducing it would cost compaction, which reads the
            // garbage too, and writes the live rows again - and much of the
            // table changes in each pass, so compacting more, to scan less,
            // would cost at least as much as it saves. So the table uses the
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
    }();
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

static clustering_key cache_clustering_key(const schema& s, const sstring& component, int64_t offset) {
    return clustering_key::from_exploded(s, {data_value(component).serialize_nonnull(), data_value(offset).serialize_nonnull()});
}

// The keys of pagecache: ((shard, sstable, component), offset).
static partition_key page_partition_key(const schema& s, int16_t shard, utils::UUID sstable, const sstring& component) {
    return partition_key::from_exploded(s, {data_value(shard).serialize_nonnull(), data_value(sstable).serialize_nonnull(),
            data_value(component).serialize_nonnull()});
}

static clustering_key page_clustering_key(const schema& s, int64_t offset) {
    return clustering_key::from_exploded(s, {data_value(offset).serialize_nonnull()});
}

// The names of the components whose pages the cache holds (see
// object_storage_base::file_page_cache() and maybe_make_page_cached_source()
// in sstables/storage.cc), in the order in which pagecache_hits sorts them.
static const std::vector<sstring>& cached_component_names() {
    static thread_local const std::vector<sstring> names = [] {
        std::vector<sstring> names;
        for (auto c : {sstables::component_type::Data, sstables::component_type::Index,
                sstables::component_type::Partitions, sstables::component_type::Rows}) {
            names.push_back(fmt::to_string(c));
        }
        std::ranges::sort(names);
        return names;
    }();
    return names;
}

// The last timestamp which next_timestamp() returned on this shard.
static thread_local api::timestamp_type last_timestamp = api::min_timestamp;

api::timestamp_type object_storage_page_cache_table::next_timestamp() noexcept {
    last_timestamp = std::max(api::new_timestamp(), last_timestamp + 1);
    return last_timestamp;
}

object_storage_page_cache_table::hits_write_hold::hits_write_hold(object_storage_page_cache_table& cache)
    : _cache(&cache)
    , _it(cache._hits_writes_in_flight.insert(next_timestamp()))
{
}

void object_storage_page_cache_table::hits_write_hold::release() noexcept {
    if (_cache) {
        _cache->_hits_writes_in_flight.erase(_it);
        _cache = nullptr;
    }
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
static mutation page_mutation(int16_t shard, utils::UUID sstable, const sstring& component, int64_t offset, bytes page) {
    auto s = object_storage_page_cache_table::schema();
    auto ts = object_storage_page_cache_table::next_timestamp();
    auto ck = page_clustering_key(*s, offset);
    mutation m(s, page_partition_key(*s, shard, sstable, component));
    m.partition().clustered_row(*s, ck).apply(row_marker(ts));
    m.set_clustered_cell(ck, "page", data_value(std::move(page)), ts);
    return m;
}

// A mutation which writes a page's row in the hits table, like an INSERT
// of the given columns: a column which isn't given keeps its value.
static mutation hits_mutation(int16_t shard, utils::UUID sstable, const sstring& component, int64_t offset,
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
static mutation component_deletion(int16_t shard, utils::UUID sstable, const sstring& component) {
    auto s = object_storage_page_cache_table::schema();
    mutation m(s, page_partition_key(*s, shard, sstable, component));
    m.partition().apply(tombstone(object_storage_page_cache_table::next_timestamp(), gc_clock::now()));
    return m;
}

// A mutation which deletes the row of a page in pagecache_hits.
static mutation hits_row_deletion(int16_t shard, utils::UUID sstable, const sstring& component, int64_t offset,
        std::optional<api::timestamp_type> ts = std::nullopt) {
    auto s = object_storage_page_cache_table::hits_schema();
    mutation m(s, cache_partition_key(*s, shard, sstable));
    m.partition().apply_delete(*s, cache_clustering_key(*s, component, offset),
            tombstone(ts.value_or(object_storage_page_cache_table::next_timestamp()), gc_clock::now()));
    return m;
}

// A mutation which deletes the rows of a component of an sstable in
// pagecache_hits which were written until the given timestamp.
static mutation hits_component_deletion(int16_t shard, utils::UUID sstable, const sstring& component, api::timestamp_type ts) {
    auto s = object_storage_page_cache_table::hits_schema();
    mutation m(s, cache_partition_key(*s, shard, sstable));
    m.partition().apply_delete(*s, clustering_key_prefix::from_exploded(*s, {data_value(component).serialize_nonnull()}),
            tombstone(ts, gc_clock::now()));
    return m;
}

// A mutation which deletes a page.
static mutation page_deletion(int16_t shard, utils::UUID sstable, const sstring& component, int64_t offset) {
    auto s = object_storage_page_cache_table::schema();
    mutation m(s, page_partition_key(*s, shard, sstable, component));
    m.partition().apply_delete(*s, page_clustering_key(*s, offset),
            tombstone(object_storage_page_cache_table::next_timestamp(), gc_clock::now()));
    return m;
}

// A mutation which deletes the size of a page's row in pagecache_hits, but
// keeps the row (see evict_page()).
static mutation size_deletion(int16_t shard, utils::UUID sstable, const sstring& component, int64_t offset) {
    auto s = object_storage_page_cache_table::hits_schema();
    mutation m(s, cache_partition_key(*s, shard, sstable));
    m.set_clustered_cell(cache_clustering_key(*s, component, offset), *s->get_column_definition("size"),
            atomic_cell::make_dead(object_storage_page_cache_table::next_timestamp(), gc_clock::now()));
    return m;
}

// The default value of a cache setting, which is an integer cluster config
// option.
static uint64_t default_setting(std::string_view name) {
    return cluster_config_registry::to_integer(*cluster_config_registry::find(name), std::nullopt);
}

object_storage_page_cache_table::object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp)
    : object_storage_page_cache_table(db, qp,
            default_setting(cluster_config_registry::option_name::object_storage_page_cache_size_in_mb),
            default_setting(cluster_config_registry::option_name::object_storage_page_cache_max_remembered_hits))
{
    _size_known = false;
}

object_storage_page_cache_table::object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp,
        uint64_t size_in_mb, uint64_t max_remembered_hits)
    : _db(db)
    , _qp(qp)
    , _size_in_mb(size_in_mb)
    , _size_known(true)
    , _space_amplification_limit(cluster_config_registry::to_floating_point(*cluster_config_registry::find(
            cluster_config_registry::option_name::object_storage_page_cache_space_amplification_limit), std::nullopt))
    , _max_remembered_hits(max_remembered_hits)
    // A query of get_page_hits() returns at most a few hundred small rows, so
    // this is enough for hundreds of concurrent queries.
    , _page_hits_result_memory(std::make_unique<query::result_memory_limiter>(16 * 1024 * 1024))
    , _size_observer(_size_in_mb.observe([this] (uint64_t) { _eviction_needed.signal(); }))
{
}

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
    // The manager delivers the values of the options which are the cache's
    // settings when it starts - or no value, if they aren't set, for their
    // defaults - and then whenever they change. Shard 0 sets them on every
    // shard, and then logs them, once.
    if (this_shard_id() == 0) {
        const auto* size_opt = cluster_config_registry::find(cluster_config_registry::option_name::object_storage_page_cache_size_in_mb);
        _size_in_mb_registration = ccm.register_config_callback(sstring(size_opt->name),
                [this] (const cluster_config_registry::option& opt, const cluster_config_manager::lookup_context&, std::optional<sstring> value) -> future<> {
            auto size_in_mb = uint64_t(cluster_config_registry::to_integer(opt, value));
            co_await set_size_in_mb(size_in_mb);
            pclogger.info("The object storage page cache's {} is {}", opt.name, size_in_mb);
        });
        const auto* hits_opt = cluster_config_registry::find(cluster_config_registry::option_name::object_storage_page_cache_max_remembered_hits);
        _max_remembered_hits_registration = ccm.register_config_callback(sstring(hits_opt->name),
                [this] (const cluster_config_registry::option& opt, const cluster_config_manager::lookup_context&, std::optional<sstring> value) -> future<> {
            auto max_remembered_hits = uint64_t(cluster_config_registry::to_integer(opt, value));
            co_await set_max_remembered_hits(max_remembered_hits);
            pclogger.info("The object storage page cache's {} is {}", opt.name, max_remembered_hits);
        });
        const auto* limit_opt = cluster_config_registry::find(cluster_config_registry::option_name::object_storage_page_cache_space_amplification_limit);
        _space_amplification_limit_registration = ccm.register_config_callback(sstring(limit_opt->name),
                [this] (const cluster_config_registry::option& opt, const cluster_config_manager::lookup_context&, std::optional<sstring> value) -> future<> {
            auto space_amplification_limit = cluster_config_registry::to_floating_point(opt, value);
            co_await set_space_amplification_limit(space_amplification_limit);
            pclogger.info("The object storage page cache's {} is {}", opt.name, space_amplification_limit);
        });
    }
    // The manager delivers each table's value of the option when it starts,
    // and then whenever it changes - after it installed the new value, which
    // caches_flushes() then reads. Logged on one shard, but each shard gets
    // its own delivery.
    if (this_shard_id() == 0) {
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
    for (auto* registration : {&_size_in_mb_registration, &_max_remembered_hits_registration, &_space_amplification_limit_registration}) {
        if (*registration) {
            co_await (*registration)->stop();
            registration->reset();
        }
    }
    if (_populate_on_flush_logger) {
        co_await _populate_on_flush_logger->stop();
        _populate_on_flush_logger.reset();
        _tables_caching_flushes.clear();
    }
    _cluster_config = nullptr;
}

size_t object_storage_page_cache_table::hand_position_hash::operator()(const hand_position& k) const noexcept {
    return utils::hash_combine(std::hash<utils::UUID>()(k.sstable),
            utils::hash_combine(std::hash<std::string_view>()(k.component), std::hash<int64_t>()(k.offset)));
}

// The cache writes its tables by applying mutations to them directly,
// not with internal CQL statements: a statement adds the cost of its
// execution, and of the coordinator's write path - in a benchmark, writing
// directly cut a write's instructions by a third - and the cache writes
// often: a page for each page which a read misses, a hit for each page
// which is hit (at most once in each pass of the hand), and a deletion for
// each evicted page. The mutations are of this shard's partitions (or of
// shards which no longer exist, which are stored on the last shard - see
// this_shard_token_range()), so they are applied on this shard.
future<> object_storage_page_cache_table::apply(mutation m, db::timeout_clock::time_point timeout) {
    auto s = m.schema();
    co_await _db.apply(std::move(s), freeze(m), {}, db::commitlog_force_sync::no, timeout);
}

// The hand passes the partitions in the order of their tokens (the order of
// the queries in sweep()), and the pages of a partition in the order of
// their clustering keys: by component, as UTF-8 text, and then by offset.
std::strong_ordering object_storage_page_cache_table::compare_partitions(int16_t shard, utils::UUID sstable, const hand_position& pos) {
    auto s = hits_schema();
    return dht::decorate_key(*s, cache_partition_key(*s, shard, sstable)).tri_compare(*s,
            dht::decorate_key(*s, cache_partition_key(*s, pos.shard, pos.sstable)));
}

bool object_storage_page_cache_table::at_or_before(const hand_position& pos, std::strong_ordering partitions,
        std::string_view component, int64_t offset) {
    if (partitions != 0) {
        return partitions < 0;
    }
    // UTF-8 text is ordered by its bytes, as std::string_view orders it.
    return std::pair(component, offset) <= std::pair(std::string_view(pos.component), pos.offset);
}

bool object_storage_page_cache_table::at_or_before(const hand_position& pos, int16_t shard, utils::UUID sstable,
        std::string_view component, int64_t offset) {
    return at_or_before(pos, compare_partitions(shard, sstable, pos), component, offset);
}

std::optional<object_storage_page_cache_table::hand_position> object_storage_page_cache_table::fetched_end() const {
    return _batch.empty() ? _hand : std::optional<hand_position>(_batch.back().key);
}

void object_storage_page_cache_table::count_written_page(int16_t shard, utils::UUID sstable, std::string_view component,
        int64_t offset, int32_t size, std::optional<db_clock::time_point> last_hit) {
    if (_fetching && (!_hand || !at_or_before(*_hand, shard, sstable, component, offset))) {
        // The batch which the hand is fetching may have the page, or not.
        _written_during_fetch.push_back(written_page{hand_position{shard, sstable, sstring(component), offset}, size, last_hit});
        return;
    }
    auto end = fetched_end();
    if (!end || !at_or_before(*end, shard, sstable, component, offset)) {
        // The hand will see the page on this pass, or no pass is ongoing.
        return;
    }
    _pass_bytes += size;
    add_to_histogram(_pass_ages, last_hit, size);
    if (!_hand || !at_or_before(*_hand, shard, sstable, component, offset)) {
        // The page is after the hand, within its batch.
        _window.push_back(written_page{hand_position{shard, sstable, sstring(component), offset}, size, last_hit});
    }
}

void object_storage_page_cache_table::count_pages_written_during_fetch() {
    // The pages whose rows the hand will count. A row without a size, of a
    // page which the hand evicted, may have been read before the page was
    // cached again - then the page is counted here.
    std::unordered_set<hand_position, hand_position_hash> in_batch;
    for (const auto& row : _batch) {
        if (row.size) {
            in_batch.insert(row.key);
        }
    }
    // If the batch is empty, the hand reached the end of the cache, so all
    // the pages after it are counted.
    auto end = fetched_end();
    for (auto& page : std::exchange(_written_during_fetch, {})) {
        if (in_batch.contains(page.key)) {
            // The hand will see the page.
            continue;
        }
        if (!_batch.empty() && !at_or_before(*end, page.key.shard, page.key.sstable, page.key.component, page.key.offset)) {
            // The hand will fetch the page with a later batch.
            continue;
        }
        _pass_bytes += page.size;
        add_to_histogram(_pass_ages, page.last_hit, page.size);
        if (!_batch.empty()) {
            _window.push_back(std::move(page));
        }
    }
}

void object_storage_page_cache_table::drop_batch() {
    _batch.clear();
    _evicted_in_batch.clear();
    // The pages cached within the batch which are still after the hand are
    // fetched again; those which the hand already passed aren't.
    for (const auto& page : _window) {
        if (!_hand || !at_or_before(*_hand, page.key.shard, page.key.sstable, page.key.component, page.key.offset)) {
            _pass_bytes -= std::min<uint64_t>(_pass_bytes, page.size);
            add_to_histogram(_pass_ages, page.last_hit, -int64_t(page.size));
        }
    }
    _window.clear();
}

future<> object_storage_page_cache_table::set_size_in_mb(uint64_t size_in_mb) {
    co_await _db.container().invoke_on_all([size_in_mb] (replica::database& db) {
        auto* cache = db.get_object_storage_page_cache();
        if (!cache) {
            return make_ready_future<>();
        }
        cache->_size_in_mb.set(size_in_mb);
        cache->_size_known = true;
        cache->_eviction_needed.signal();
        return cache->resize_hit_filter();
    });
}

future<> object_storage_page_cache_table::set_max_remembered_hits(uint64_t max_remembered_hits) {
    co_await _db.container().invoke_on_all([max_remembered_hits] (replica::database& db) {
        auto* cache = db.get_object_storage_page_cache();
        if (!cache) {
            return make_ready_future<>();
        }
        cache->_max_remembered_hits.set(max_remembered_hits);
        return cache->resize_hit_filter();
    });
}

future<> object_storage_page_cache_table::set_space_amplification_limit(double space_amplification_limit) {
    co_await _db.container().invoke_on_all([space_amplification_limit] (replica::database& db) {
        if (auto* cache = db.get_object_storage_page_cache()) {
            cache->_space_amplification_limit = space_amplification_limit;
        }
    });
}

uint64_t object_storage_page_cache_table::configured_limit() const noexcept {
    return _size_in_mb() * 1024 * 1024 / this_smp_shard_count();
}

uint64_t object_storage_page_cache_table::limit() const noexcept {
    auto configured = configured_limit();
    if (_disk_limit && (!configured || *_disk_limit < configured)) {
        return *_disk_limit;
    }
    return configured;
}

bool object_storage_page_cache_table::over_limit() const noexcept {
    // A limit because the disk is almost full applies even before the
    // configured size is known.
    return (_size_known || _disk_limit) && limit() && _bytes > limit();
}

bool object_storage_page_cache_table::far_over_limit() const noexcept {
    return over_limit() && _bytes - limit() > limit() / 10;
}

void object_storage_page_cache_table::plug_disk_space_monitor(utils::disk_space_monitor& dsm) {
    _disk_space_listener = dsm.listen([this] (const utils::disk_space_monitor& dsm) -> future<> {
        // drain() disconnects the listener, and waits for this.
        auto operation = _operations.try_hold();
        if (!operation) {
            co_return;
        }
        co_await _db.container().invoke_on_all([space = dsm.space()] (replica::database& db) {
            if (auto* cache = db.get_object_storage_page_cache()) {
                cache->apply_disk_space(space);
            }
        });
    });
}

// The cache is usually the largest user of the local disk of a node whose
// data is in object storage, and it may take about
// object_storage_page_cache_space_amplification_limit times its size on
// disk, and more for short periods (see maybe_compact_pages()). If it is
// configured too large for the disk, or the disk is shared with other data,
// the disk may reach critical_disk_utilization_level - at which the node
// rejects user writes, and stops all compaction. Evicting pages then frees no space: eviction
// writes tombstones, and only compaction drops them with the pages. So the
// cache acts before that, when the disk's utilization is within
// disk_full_margin of that level: it stops adding pages, and lowers its
// limit below what it holds - by its share of the space used beyond that
// point - so that the hand evicts pages, and compaction frees their space.
// But compaction frees it only some time later, so the limit is lowered
// again, if the disk is still that full, only after
// disk_limit_lowering_period - not on every poll of the disk, which would
// evict the whole cache before the space of the first evictions is freed.
// When the utilization falls disk_full_hysteresis lower, the cache adds
// pages again, up to the lowered limit; and when it falls as much lower
// again, the configured size applies again. Before the cache's bytes are
// counted, when the node starts, it doesn't know how much it holds, so it
// only stops adding pages, and lowers its limit after the count.
static constexpr float disk_full_margin = 0.05;
static constexpr float disk_full_hysteresis = 0.02;
static constexpr auto disk_limit_lowering_period = std::chrono::minutes(1);

void object_storage_page_cache_table::apply_disk_space(const std::filesystem::space_info& space) noexcept {
    if (!space.capacity) {
        return;
    }
    float utilization = float(space.capacity - space.available) / space.capacity;
    float full = _db.get_config().critical_disk_utilization_level() - disk_full_margin;
    if (utilization >= full) {
        if (!_disk_full && this_shard_id() == 0) {
            pclogger.warn("The local disk is {:.1f}% full: the object storage page cache stops adding pages, and shrinks",
                    utilization * 100);
        }
        _disk_full = true;
        auto now = lowres_clock::now();
        if (_bytes_counted && (!_disk_limit || now >= _disk_limit_lowered_at + disk_limit_lowering_period)) {
            auto excess = uint64_t((utilization - full) * space.capacity) / this_smp_shard_count();
            auto held = std::min(_bytes, _disk_limit.value_or(_bytes));
            // At least 1: a limit of 0 means no limit.
            _disk_limit = std::max<uint64_t>(held - std::min(held, excess), 1);
            _disk_limit_lowered_at = now;
            _eviction_needed.signal();
        }
    } else if (utilization < full - 2 * disk_full_hysteresis) {
        _disk_full = false;
        if (_disk_limit) {
            if (this_shard_id() == 0) {
                pclogger.info("The local disk is {:.1f}% full: the object storage page cache's configured size applies again",
                        utilization * 100);
            }
            _disk_limit.reset();
        }
    } else if (utilization < full - disk_full_hysteresis) {
        _disk_full = false;
    }
}

future<> object_storage_page_cache_table::put_page(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, temporary_buffer<char> data, db::timeout_clock::time_point timeout) {
    // A read which may populate the cache missed the page.
    note_reference(sst, component, offset, data.size());
    return do_put_page(sst, component, offset, std::move(data), timeout).discard_result();
}

bool object_storage_page_cache_table::put_page_would_wait() const noexcept {
    // Both of the cache's tables are written in the memory of the user's
    // writes (see do_put_page()), which is the database's region group.
    return _db.dirty_memory_region_group().would_block();
}

void object_storage_page_cache_table::note_cached_page_read(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, uint64_t size) noexcept {
    note_reference(sst, component, offset, size);
}

uint64_t object_storage_page_cache_table::estimator_group(sstables::sstable_id sst) noexcept {
    auto uuid = sst.uuid();
    return utils::miss_ratio_estimator::hash({uint64_t(uuid.get_most_significant_bits()), uint64_t(uuid.get_least_significant_bits())});
}

// The estimator's key of a page: its sstable's group, and its component and
// offset - offsets are far below 2^56.
static utils::miss_ratio_estimator::key estimator_key(uint64_t group, sstables::component_type component, uint64_t offset) {
    return {group, (uint64_t(component) << 56) ^ offset};
}

static int64_t estimator_time(db_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(t.time_since_epoch()).count();
}

uint64_t object_storage_page_cache_table::estimated_size() const noexcept {
    // Whenever the cache is larger than its limit, the hand evicts it to 90%
    // of the limit (see evict_if_needed()), so a full cache holds 90% to 100%
    // of its limit - 95% on average. If it evicts by compaction, it evicts to
    // 85% of the limit (see eviction_target()) - 92.5% on average.
    return _evicts_by_compaction ? limit() / 40 * 37 : limit() / 20 * 19;
}

void object_storage_page_cache_table::note_reference(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, uint64_t size) noexcept {
    // An unlimited cache never misses a page which it cached, at any size.
    auto cache_size = estimated_size();
    auto key = estimator_key(estimator_group(sst), component, offset);
    if (cache_size && _miss_ratio_estimator.is_sampled(key)) {
        _miss_ratio_estimator.reference(key, size, estimator_time(db_clock::now()), cache_size);
    }
}

void object_storage_page_cache_table::note_copy(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, uint64_t size, std::optional<db_clock::time_point> last_hit) noexcept {
    if (auto cache_size = estimated_size()) {
        // A page which is cached as never hit is evicted first, as if it had
        // been hit before all the others - so it is placed before them. It
        // must still be placed: if it weren't, its first read would count
        // as a miss of every size, although the cache, unless it evicted the
        // page, hits it.
        auto time = last_hit ? estimator_time(*last_hit) : std::numeric_limits<int64_t>::min();
        _miss_ratio_estimator.insert(estimator_key(estimator_group(sst), component, offset), size, time, cache_size);
    }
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
        // See apply_disk_space() and check_clean_shutdown().
        _stats.unwritten_pages++;
        co_return false;
    }
    auto component_name = fmt::to_string(component);
    hand_position key{this_shard(), sst.uuid(), component_name, int64_t(offset)};
    if (_page_being_evicted == key) {
        // See _pages_being_put. Not caching a page is harmless.
        co_return false;
    }
    ++_pages_being_put[key];
    auto put_done = defer([this, &key] () noexcept {
        auto it = _pages_being_put.find(key);
        if (--it->second == 0) {
            _pages_being_put.erase(it);
        }
    });
    std::optional<db_clock::time_point> last_hit;
    if (hit_in_pass(page_key{sst.uuid(), component, offset})) {
        // The page's hit was recorded in this pass, but the page may have
        // been evicted, with its hit, since - and the filter of pages hit in
        // the pass can't forget it, so its next hit in the pass wouldn't be
        // recorded. So the page is written with a hit now (see _hit_filter).
        last_hit = db_clock::now();
    }
    if (!last_hit && far_over_limit()) {
        // Pages are cached faster than the hand evicts them - say, by a scan
        // which doesn't use BYPASS CACHE - so the cache grew far beyond its
        // limit. Caching more pages which were never hit would only make it
        // grow further. Not caching a page is harmless, and a page which
        // isn't cached now is cached when it is read again - once the hand
        // catches up. (The count may also be too high, because a page which
        // is cached again, while it is cached, is counted twice until the
        // hand's next pass recounts the cache. But that is rare, and its
        // only harm is that a few pages aren't cached until then.)
        _stats.overflow_unwritten_pages++;
        co_return false;
    }
    // The hits row is written first: eviction and the count of the cache's
    // bytes find pages only through their hits rows, so if the page's write
    // fails, a hits row without a page is evicted and counted harmlessly,
    // while a page without a hits row would stay until its sstable is
    // deleted. Not writing last_hit means that a page which is cached again
    // keeps its last hit.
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
    {
        hits_write_hold hold(*this);
        auto m = hits_mutation(this_shard(), sst.uuid(), component_name, int64_t(offset),
                int32_t(data.size()), last_hit);
        // Lets tests pause the write after it took its timestamp, as when it
        // waits for memory.
        co_await utils::get_local_injector().inject("object_storage_page_cache_put_page_applying_hits",
                utils::wait_for_message(std::chrono::minutes(5)), false);
        co_await apply(std::move(m), timeout);
    }
    co_await utils::get_local_injector().inject("object_storage_page_cache_put_page_between_writes",
            utils::wait_for_message(std::chrono::minutes(5)), false);
    // If the page's write fails, the failure is passed on only after the
    // hits row is counted (see below).
    std::exception_ptr error;
    try {
        utils::get_local_injector().inject("object_storage_page_cache_put_page_write_error", [] {
            throw std::runtime_error("object_storage_page_cache_put_page_write_error: injected error");
        });
        co_await apply(page_mutation(this_shard(), sst.uuid(), component_name, int64_t(offset),
                bytes(reinterpret_cast<const int8_t*>(data.get()), data.size())), timeout);
    } catch (...) {
        error = std::current_exception();
    }
    // A hits row without its page is counted like a page, because the hand
    // subtracts its size when it evicts it (see above).
    _pages_written = true;
    count_cached_page(sst, component_name, offset, data.size(), last_hit);
    if (error) {
        std::rethrow_exception(std::move(error));
    }
    co_return true;
}

void object_storage_page_cache_table::count_cached_page(sstables::sstable_id sst, const sstring& component_name, uint64_t offset,
        uint64_t size, std::optional<db_clock::time_point> last_hit) {
    count_written_page(this_shard(), sst.uuid(), component_name, int64_t(offset), int32_t(size), last_hit);
    // A page which was already cached is counted twice, until the bytes are
    // recounted.
    add_page_bytes(sst.uuid(), size, !last_hit);
    if (over_limit()) {
        _eviction_needed.signal();
    }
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
// (see do_put_page()). The hand doesn't see the pages before then, so it
// doesn't evict them while they are being cached. But they are counted in
// the cache's bytes as they are written: if the hand passes their
// position in the meantime, its pass doesn't count them, and the bytes are
// too low until its next pass. If the pages aren't cached after all,
// close() subtracts them - which makes the bytes too low until the next pass
// if a pass which didn't count them completed in the meantime. Counting the
// pages only once their rows are visible would need to remember each page,
// whatever the component's size; these errors are temporary, and at most
// the bytes of the copies in progress.
class object_storage_page_cache_table::copied_pages_writer_impl : public sstables::object_storage_page_cache::copied_pages_writer {
    object_storage_page_cache_table& _cache;
    // drain() waits until the writer is closed.
    gate::holder _operation;
    sstables::sstable_id _sst;
    sstables::component_type _component;
    sstring _component_name;
    // Held in a unique_ptr, so that if the writer is destroyed before it is
    // closed, its sstables are deleted in the background.
    struct sstables_writers {
        direct_sstable_writer hits;
        direct_sstable_writer pages;
    };
    std::unique_ptr<sstables_writers> _writers;
    // Until the hits sstable is added, its rows with a size aren't visible to
    // the hand (see _hits_writes_in_flight).
    hits_write_hold _hits_hold;
    // Between adding the two sstables, the rows have no pages. So until the
    // writer is closed, the component is in _pages_being_put (see
    // whole_component).
    std::optional<hand_position> _being_put;
    // The bytes of the pages written, which are counted in the cache's
    // bytes, but not cached unless finish() succeeds.
    uint64_t _bytes = 0;
    uint64_t _pages = 0;
    bool _finished = false;
public:
    copied_pages_writer_impl(object_storage_page_cache_table& cache, gate::holder operation,
            sstables::sstable_id sst, sstables::component_type component)
        : _cache(cache)
        , _operation(std::move(operation))
        , _sst(sst)
        , _component(component)
        , _component_name(fmt::to_string(component))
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
            // See apply_disk_space() and check_clean_shutdown().
            _cache.get_stats().unwritten_pages++;
            co_return false;
        }
        if (!last_hit && _cache.far_over_limit()) {
            // See do_put_page().
            _cache.get_stats().overflow_unwritten_pages++;
            co_return false;
        }
        auto shard = this_shard();
        if (!_writers->pages.started()) {
            _hits_hold = hits_write_hold(_cache);
            if (!_being_put) {
                hand_position key{shard, _sst.uuid(), _component_name, whole_component};
                ++_cache._pages_being_put[key];
                _being_put = std::move(key);
            }
            co_await _writers->hits.start(cache_partition_key(*hits_schema(), shard, _sst.uuid()));
            co_await _writers->pages.start(page_partition_key(*schema(), shard, _sst.uuid(), _component_name));
        }
        auto size = data.size();
        co_await _writers->hits.push(hits_mutation(shard, _sst.uuid(), _component_name, int64_t(offset), int32_t(size), last_hit));
        co_await _writers->pages.push(page_mutation(shard, _sst.uuid(), _component_name, int64_t(offset),
                bytes(reinterpret_cast<const int8_t*>(data.get()), size)));
        _cache.note_copy(_sst, _component, offset, size, last_hit);
        _cache.count_cached_page(_sst, _component_name, offset, size, last_hit);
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
        _hits_hold.release();
        // From here on, the pages are counted rightly even if adding their
        // sstable fails: their rows are counted until the hand evicts them
        // (see do_put_page()).
        _finished = true;
        co_await _writers->pages.add();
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

    void uncount() noexcept {
        if (!_finished) {
            _cache._bytes -= std::min(_cache._bytes, _bytes);
            for (auto* counts : {&_cache._counts, _cache._counts_added ? &*_cache._counts_added : nullptr}) {
                if (counts) {
                    if (auto it = counts->find(_sst.uuid()); it != counts->end()) {
                        it->second.subtract({_bytes, _pages});
                    }
                }
            }
        }
        _hits_hold.release();
        if (_being_put) {
            auto it = _cache._pages_being_put.find(*_being_put);
            if (--it->second == 0) {
                _cache._pages_being_put.erase(it);
            }
            _being_put.reset();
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
        const sstring& component_name, uint64_t from, uint64_t to, size_t max_rows, const char* op_name) {
    auto& table = db.find_column_family(object_storage_page_cache_table::SYSTEM_CACHE, table_name);
    auto s = table.schema();
    auto key = dht::decorate_key(*s, cache_partition_key(*s, this_shard(), sst.uuid()));
    auto cmd = query::read_command(s->id(), s->version(),
            partition_slice_builder(*s).with_range(query::clustering_range::make(
                    {cache_clustering_key(*s, component_name, int64_t(from)), true},
                    {cache_clustering_key(*s, component_name, int64_t(to)), false})).build(),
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
// out. Instead, the reader has a tracking-only permit, which isn't admitted:
// it is part of a read which was already admitted.
//
// But skipping admission isn't enough: while a read runs, it requests memory
// from its permit's semaphore (through tracked files), which, when its reads
// use too much memory, lets only one of them proceed, and makes the others
// wait. If the read which proceeds were the one waiting for this reader, a
// permit of the same semaphore would wait behind it, and so would all the
// reads. So the permit is of a semaphore without limits, which never makes a
// read wait - for admission, or for memory
// (database::object_storage_page_cache_semaphore()). The reader's memory,
// which its permit tracks, is bounded anyway, by the size of its buffers.
//
// But the read's semaphore should count this memory too, when it decides
// whether to admit other reads, or to make them wait for memory: it grows
// with the reads, and with the sstables which each of them reads. So the
// cursors charge the read's permit for it, without waiting for memory (see
// read_memory below) - which can't stall the reads, as waiting would.
//
// The table's mutation reader returns the rows as they are stored, with the
// tombstones which delete them - the hand evicts a page with a row
// tombstone, and evict_sstable() evicts all of an sstable's pages with a
// partition tombstone - so the reader skips the pages which a tombstone
// deletes, as a query would. A page which is cached again after it was
// evicted is written with a later timestamp, so the tombstone doesn't delete
// it.
//
// A reversed reader reads the pages in decreasing offset order, with the
// table's reversed schema and a slice in the reversed order (see
// docs/dev/reverse-reads.md), in which the range tombstones still apply to
// the rows which follow them.
namespace {

class cached_pages_reader {
    replica::table& _table;
    schema_ptr _schema;
    const column_definition& _page_column;
    // The ranges which the mutation reader reads, which must live as long as
    // it does.
    dht::partition_range _range;
    query::partition_slice _slice;
    reader_permit _permit;
    mutation_reader _reader;
    tombstone _partition_tombstone;
    tombstone _range_tombstone;
public:
    cached_pages_reader(replica::database& db, sstables::sstable_id sst, const sstring& component_name,
            uint64_t from, uint64_t to, const char* op_name, bool reversed = false)
        : _table(db.find_column_family(object_storage_page_cache_table::SYSTEM_CACHE, object_storage_page_cache_table::PAGECACHE))
        , _schema(reversed ? _table.schema()->make_reversed() : _table.schema())
        , _page_column(*_schema->get_column_definition("page"))
        , _range(dht::partition_range::make_singular(dht::decorate_key(*_schema,
                page_partition_key(*_schema, this_shard(), sst.uuid(), component_name))))
        , _slice(make_slice(*_table.schema(), from, to, reversed))
        , _permit(db.object_storage_page_cache_semaphore().make_tracking_only_permit(_schema, op_name, db::no_timeout, {}))
        , _reader(_table.make_mutation_reader(_schema, _permit, _range, _slice, nullptr,
                streamed_mutation::forwarding::no, mutation_reader::forwarding::no))
    {}
    // The mutation reader refers to _range and _slice.
    cached_pages_reader(cached_pages_reader&&) = delete;

    // Returns the next page which no tombstone deletes, or nothing after the
    // last one.
    future<std::optional<sstables::object_storage_page_cache::page>> next() {
        while (auto mf = co_await _reader()) {
            if (mf->is_partition_start()) {
                _partition_tombstone = mf->as_partition_start().partition_tombstone();
            } else if (mf->is_range_tombstone_change()) {
                _range_tombstone = mf->as_range_tombstone_change().tombstone();
            } else if (mf->is_clustering_row()) {
                if (auto page = live_page(mf->as_clustering_row())) {
                    co_return page;
                }
            }
        }
        co_return std::nullopt;
    }

    future<> close() noexcept {
        return _reader.close();
    }

    // The memory which the reader holds, which its permit tracks.
    ssize_t memory() const {
        return _permit.consumed_resources().memory;
    }
private:
    // The slice of the pages whose offsets are in [from, to), of the table's
    // schema - or reversed, for its reversed schema.
    static query::partition_slice make_slice(const schema& s, uint64_t from, uint64_t to, bool reversed) {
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

// Charges the permit of the read which a cursor serves, if it has one, for
// the most memory which the cursor's cached_pages_reader held since it was
// opened, until it is closed - without waiting for memory, so with
// reader_permit::consume_memory(), which throws utils::memory_limit_reached
// if the read uses more memory than its semaphore allows. It is charged for
// the reader's peak, rather than for what the reader holds after each step,
// which may be less: units can't be released in part. The reader's memory is
// bounded by the size of its buffers anyway.
class read_memory {
    std::optional<reader_permit> _permit;
    std::optional<reader_permit::resource_units> _units;
public:
    explicit read_memory(reader_permit* permit) {
        if (permit) {
            _permit.emplace(*permit);
        }
    }
    // Called after each step of the reader.
    void update(const cached_pages_reader& reader) {
        if (!_permit) {
            return;
        }
        auto held = _units ? _units->resources().memory : 0;
        auto memory = reader.memory();
        if (memory > held) {
            auto units = _permit->consume_memory(memory - held);
            if (_units) {
                _units->add(std::move(units));
            } else {
                _units.emplace(std::move(units));
            }
        }
    }
    // Called when the reader is closed.
    void release() noexcept {
        _units.reset();
    }
};

} // anonymous namespace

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
    sstables::component_type _component;
    sstring _component_name;
    uint64_t _from;
    uint64_t _to;
    sstables::populate_disk_cache _populate;
    std::unique_ptr<cached_pages_reader> _reader;
    read_memory _reader_memory;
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
        , _component(component)
        , _component_name(fmt::to_string(component))
        , _from(from)
        , _to(to)
        , _populate(populate)
        , _reader_memory(read_permit)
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
                    _reader = std::make_unique<cached_pages_reader>(_cache._db, _sst, _component_name,
                            offset, _to, "object_storage_page_cache_read_pages");
                    _reader_pos = offset;
                }
                while (auto p = co_await _reader->next()) {
                    _reader_memory.update(*_reader);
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
            _cache.note_reference(_sst, _component, offset, data.size());
            co_await _cache.record_hits(_sst, _component, _component_name, {int64_t(offset)});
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
            _reader_memory.release();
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
    sstables::component_type _component;
    sstring _component_name;
    uint64_t _from;
    uint64_t _to;
    sstables::populate_disk_cache _populate;
    std::unique_ptr<cached_pages_reader> _reader;
    read_memory _reader_memory;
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
        , _component(component)
        , _component_name(fmt::to_string(component))
        , _from(from)
        , _to(to)
        , _populate(populate)
        , _reader_memory(read_permit)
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
                    _reader = std::make_unique<cached_pages_reader>(_cache._db, _sst, _component_name,
                            _from, end, "object_storage_page_cache_read_pages_backwards", true);
                    _reader_pos = end;
                }
                while (auto p = co_await _reader->next()) {
                    _reader_memory.update(*_reader);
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
            _cache.note_reference(_sst, _component, p.offset, p.data.size());
            co_await _cache.record_hits(_sst, _component, _component_name, {int64_t(p.offset)});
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
            _reader_memory.release();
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
    auto component_name = fmt::to_string(component);
    cached_pages_reader reader(_db, sst, component_name, from, to, "object_storage_page_cache_get_pages");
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
            note_reference(sst, component, p.offset, p.data.size());
            offsets.push_back(int64_t(p.offset));
        }
        co_await record_hits(sst, component, component_name, std::move(offsets));
    }
    co_return pages;
}

future<> object_storage_page_cache_table::record_hits(sstables::sstable_id sst, sstables::component_type component,
        const sstring& component_name, std::vector<int64_t> offsets) {
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). Not recording a hit only
        // makes the choice of pages to evict less accurate.
        co_return;
    }
    // If the hand evicts a page after it was read, recording its hit leaves
    // a row without a page and without a size, which the hand deletes on its
    // next pass (see evict_page()).
    auto now = db_clock::now();
    // All the pages are looked up in the filter before any of them is added
    // to it, so none of them seems to be in it because of the others.
    std::erase_if(offsets, [&] (int64_t offset) {
        return hit_in_pass(page_key{sst.uuid(), component, uint64_t(offset)});
    });
    if (_record_hits_in_background && (_hit_writes_in_progress + offsets.size() > max_hit_writes_in_progress
            || _hit_writes.is_closed())) {
        // Too many hits are being recorded: skip these, which only makes
        // the choice of pages to evict less accurate. They aren't
        // remembered as recorded, so their next hits are recorded.
        _stats.unrecorded_hits += offsets.size();
        offsets.clear();
    }
    for (auto offset : offsets) {
        remember_hit(page_key{sst.uuid(), component, uint64_t(offset)});
    }
    if (offsets.empty()) {
        // Nothing to record.
    } else if (_record_hits_in_background) {
        _hit_writes_in_progress += offsets.size();
        auto n = offsets.size();
        // The count is decremented inside the gate, because stop() may
        // destroy the cache as soon as the gate is closed.
        (void)with_gate(_hit_writes, [this, sst, component_name, offsets = std::move(offsets), now, n] () mutable {
            return write_hits(sst.uuid(), std::move(component_name), std::move(offsets), now).finally([this, n] {
                _hit_writes_in_progress -= n;
            });
        });
    } else {
        co_await write_hits(sst.uuid(), component_name, std::move(offsets), now);
    }
}

future<> object_storage_page_cache_table::write_hits(utils::UUID sstable, sstring component, std::vector<int64_t> offsets,
        db_clock::time_point now) noexcept {
    // Recording the hits is only for choosing which pages to evict, so a
    // failure to record them doesn't fail anything.
    try {
        co_await utils::get_local_injector().inject("object_storage_page_cache_write_hits",
                utils::wait_for_message(std::chrono::minutes(5)), false);
        co_await coroutine::parallel_for_each(offsets, [&] (int64_t offset) -> future<> {
            co_await apply(hits_mutation(this_shard(), sstable, component, offset, std::nullopt, now));
        });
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
    auto rs = co_await query_component(_db, *_page_hits_result_memory, PAGECACHE_HITS, sst, fmt::to_string(component),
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

// The filter of pages hit in a pass (see _hit_filter) has 10 bits per page,
// and 7 hash functions, the best number for 10 bits per page: about 0.8% of
// the pages which it doesn't hold seem to be in it, when it holds as many
// pages as it was sized for.
static constexpr uint64_t hit_filter_bits_per_page = 10;
static constexpr unsigned hit_filter_hashes = 7;

static size_t hit_filter_words(uint64_t pages) {
    return (pages * hit_filter_bits_per_page + 63) / 64;
}

uint64_t object_storage_page_cache_table::hit_filter_pages() const noexcept {
    if (!_hit_filter_needed) {
        // No page was hit yet (see _hit_filter_needed).
        return 0;
    }
    // A page is usually at most 4 KiB: a compressed chunk, 4 KiB by default
    // before compression, or a 4 KiB page of an uncompressed component. This
    // assumes that pages are 2 KiB on average - if they are smaller, the
    // filter fills before the cache does, and the hits of the pages beyond
    // it are recorded every time. A cache without a limit is sized only by
    // object_storage_page_cache_max_remembered_hits.
    //
    // It is sized for at least 64K pages: a smaller filter would save little
    // memory (64K pages take 80 KB), and a small cache, which would fill a
    // filter sized for it, hardly fills this one, which then misjudges almost
    // none of its pages.
    constexpr uint64_t average_page_size = 2048;
    constexpr uint64_t min_pages = 64 * 1024;
    auto pages = configured_limit() ? std::max(configured_limit() / average_page_size + 1, min_pages) : std::numeric_limits<uint64_t>::max();
    return std::min(pages, _max_remembered_hits());
}

void object_storage_page_cache_table::reset_hit_filter_now() {
    auto pages = hit_filter_pages();
    _hit_filter.clear();
    _hit_filter.resize(hit_filter_words(pages));
    _hit_filter_pages = pages;
    _hit_filter_size = 0;
    ++_hit_filter_seed;
    _hit_filter_reset_at = db_clock::now();
}

future<> object_storage_page_cache_table::reset_hit_filter(db_clock::time_point now) {
    // The filter is emptied first: while the new one is filled, hits are
    // recorded, and the pages aren't remembered.
    _hit_filter.clear();
    _hit_filter_pages = 0;
    _hit_filter_size = 0;
    auto seed = ++_hit_filter_seed;
    _hit_filter_reset_at = now;
    auto pages = hit_filter_pages();
    auto words = hit_filter_words(pages);
    // Lets tests fail the filter's allocation.
    utils::get_local_injector().inject("object_storage_page_cache_hit_filter_allocation", [] { throw std::bad_alloc(); });
    utils::chunked_vector<uint64_t> filter;
    co_await utils::reserve_gently(filter, words);
    while (filter.size() < words) {
        filter.resize(std::min(words, filter.size() + filter.max_chunk_capacity()));
        co_await coroutine::maybe_yield();
    }
    if (_hit_filter_seed != seed || hit_filter_pages() != pages) {
        // Another reset started while this one filled its filter - sized
        // for the settings then, which may have changed since - and
        // replaces it. Or the settings changed without starting one,
        // because the filter, emptied above, already had their size - 0,
        // when object_storage_page_cache_max_remembered_hits was set to 0
        // (see resize_hit_filter()) - so the filter stays empty.
        co_return;
    }
    _hit_filter = std::move(filter);
    _hit_filter_pages = pages;
}

future<> object_storage_page_cache_table::resize_hit_filter() {
    // Not left for the hand's next pass, which a cache that isn't full never
    // starts: a cache whose size was raised would remember only as many
    // pages as its old size held, and record the hits of the others every
    // time.
    if (hit_filter_pages() != _hit_filter_pages) {
        co_await reset_hit_filter();
    }
}

db_clock::duration object_storage_page_cache_table::hit_filter_lifetime(db_clock::time_point now) const noexcept {
    // At most once per flush_period, when the background fiber checks it,
    // anyway - which bounds the writes of hits when the span is short.
    constexpr db_clock::duration min_lifetime = std::chrono::minutes(1);
    // The age of the hand's cutoff, if it keeps pages by their hits.
    auto span = _cutoff != db_clock::time_point::min() && _cutoff != db_clock::time_point::max()
            ? now - _cutoff
            : now - _started_at;
    return std::max(span / 8, min_lifetime);
}

future<> object_storage_page_cache_table::maybe_reset_hit_filter(db_clock::time_point now) {
    if (now - _hit_filter_reset_at >= hit_filter_lifetime(now)) {
        co_await reset_hit_filter(now);
    }
}

// Calls func with each of the page's bits in a filter of the given number of
// bits, by double hashing - the i-th hash function is h1 + i * h2 - until
// func returns false. Returns whether it never did.
template <typename Func>
static bool for_each_hit_filter_bit(utils::UUID sstable, sstables::component_type component, uint64_t offset,
        uint64_t seed, size_t bits, Func func) {
    std::array<uint64_t, 4> key{uint64_t(sstable.get_most_significant_bits()), uint64_t(sstable.get_least_significant_bits()),
            uint64_t(component), offset};
    std::array<uint64_t, 2> h;
    utils::murmur_hash::hash3_x64_128(bytes_view(reinterpret_cast<const int8_t*>(key.data()), sizeof(key)), seed, h);
    // The number of bits is a multiple of 64, so an even h2 would reach
    // fewer of them.
    h[1] |= 1;
    for (unsigned i = 0; i < hit_filter_hashes; i++) {
        if (!func((h[0] + i * h[1]) % bits)) {
            return false;
        }
    }
    return true;
}

bool object_storage_page_cache_table::hit_in_pass(const page_key& key) const noexcept {
    if (!_hit_filter_size || !_max_remembered_hits()) {
        return false;
    }
    return for_each_hit_filter_bit(key.sstable, key.component, key.offset, _hit_filter_seed, _hit_filter.size() * 64,
            [this] (size_t bit) { return bool((_hit_filter[bit / 64] >> (bit % 64)) & 1); });
}

void object_storage_page_cache_table::remember_hit(const page_key& key) noexcept {
    if (!_hit_filter_needed) {
        // The first hit: the filter is sized now (see _hit_filter_needed) -
        // at once if it fits in one chunk of 128 KiB (about 100,000 pages),
        // so that the next hits find it. A larger filter - of a cache of
        // more than about 200 MB - is allocated and zeroed in the background,
        // with preemption points, rather than in this read; until then the
        // filter is empty, and the hits are recorded every time.
        _hit_filter_needed = true;
        try {
            if (hit_filter_words(hit_filter_pages()) <= _hit_filter.max_chunk_capacity()) {
                reset_hit_filter_now();
            } else if (auto operation = _operations.try_hold()) {
                (void)reset_hit_filter().handle_exception([] (std::exception_ptr) {
                    // As below.
                }).finally([operation = std::move(operation)] {});
            }
        } catch (...) {
            // The filter remembers no page until it is next emptied (see
            // maybe_reset_hit_filter()): their hits are recorded every time.
        }
    }
    if (_hit_filter_size >= _hit_filter_pages) {
        return;
    }
    for_each_hit_filter_bit(key.sstable, key.component, key.offset, _hit_filter_seed, _hit_filter.size() * 64,
            [this] (size_t bit) { _hit_filter[bit / 64] |= uint64_t(1) << (bit % 64); return true; });
    ++_hit_filter_size;
}

future<> object_storage_page_cache_table::evict_sstable(sstables::sstable_id sst) {
    _miss_ratio_estimator.forget_group(estimator_group(sst));
    static const auto rows_query = fmt::format("SELECT component, offset, size, last_hit FROM {}.{} WHERE shard = ? AND sstable = ?",
            SYSTEM_CACHE, PAGECACHE_HITS);
    // The rows of the sstable's pages in pagecache_hits, in their order. An
    // sstable may have very many cached pages, so the rows are held compact -
    // their component is the index of its name among the few names they
    // have, in their order - in a chunked_vector, which doesn't need one large
    // contiguous allocation.
    struct evicted_row {
        int64_t offset;
        int32_t size;
        uint8_t component;
        std::optional<db_clock::time_point> last_hit;
    };
    utils::chunked_vector<evicted_row> rows;
    std::vector<sstring> components;
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). The sstable's pages are
        // evicted on the next startup, with the other orphans (see
        // evict_other_sstables()).
        co_return;
    }
    auto count_lock = co_await get_shared_lock(_count_lock);
    if (_evicts_by_compaction) {
        // If a deletion fails, the pages which it didn't delete need to be
        // counted again.
        auto recount = defer([this] () noexcept {
            _recount_needed = true;
            _eviction_needed.signal();
        });
        // Pages which are cached meanwhile are counted, although they may be
        // deleted here, until the next pass counts the pages.
        _stats.sstable_evictions += forget_sstable(sst.uuid()).pages;
        for (const auto& component : cached_component_names()) {
            co_await apply(component_deletion(this_shard(), sst.uuid(), component));
        }
        _pages_evicted = true;
        co_await apply(hits_sstable_deletion(this_shard(), sst.uuid()));
        recount.cancel();
        co_return;
    }
    // Another eviction of the sstable may be running - say, when ALTER
    // KEYSPACE removed the 'disk_cache' option of its keyspace, added it, and
    // removed it again (see sstables_manager::evict_table_from_page_cache()).
    // Running both at once would subtract the pages' sizes twice, and the
    // first to end would erase the entry of _sstables_being_evicted, which
    // the other still uses. So this one waits until the other ends.
    while (_sstables_being_evicted.contains(sst.uuid())) {
        co_await _sstable_eviction_ended.wait();
    }
    _sstables_being_evicted[sst.uuid()];
    auto eviction_done = defer([this, sst] () noexcept {
        _sstables_being_evicted.erase(sst.uuid());
        _sstable_eviction_ended.broadcast();
    });
    co_await _qp.query_internal(rows_query, db::consistency_level::ONE, {this_shard(), sst.uuid()},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) {
        auto component = row.get_as<sstring>("component");
        if (components.empty() || components.back() != component) {
            components.push_back(std::move(component));
        }
        rows.push_back(evicted_row{
            .offset = row.get_as<int64_t>("offset"),
            .size = row.get_or<int32_t>("size", 0),
            .component = uint8_t(components.size() - 1),
            .last_hit = row.get_opt<db_clock::time_point>("last_hit"),
        });
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    for (const auto& component : cached_component_names()) {
        co_await apply(component_deletion(this_shard(), sst.uuid(), component));
    }
    // While the local disk is almost full, the deletions are flushed soon,
    // so they free space (see flush_if_needed()).
    _pages_evicted = true;
    co_await apply(hits_sstable_deletion(this_shard(), sst.uuid()));

    // Stop counting the evicted pages, in _bytes, and in _pass_bytes if the
    // hand counted them on its current pass: those which it passed, and those
    // cached within its batch, after it. The hand skips the pages which are
    // in its batch, so it never counts them.
    std::set<std::pair<sstring, int64_t>> in_batch;
    for (const auto& row : _batch) {
        if (row.key.sstable == sst.uuid() && row.key.shard == this_shard()) {
            in_batch.emplace(row.key.component, row.key.offset);
        }
    }
    // While the hand fetches a batch, its query may have read the sstable's
    // rows, which aren't in the batch yet - so the hand skips them too.
    if (!in_batch.empty() || _fetching) {
        _evicted_in_batch.insert(sst.uuid());
    }
    // All the rows are of the same partition, so it is compared with the
    // hand's once, rather than for every row.
    auto end = fetched_end();
    auto end_partitions = end ? compare_partitions(this_shard(), sst.uuid(), *end) : std::strong_ordering::equal;
    // The pages which the hand evicted since the rows were read, and the
    // page which it is evicting, are subtracted by the hand - and it never
    // counted them on its current pass.
    const auto& evicted_by_hand = _sstables_being_evicted[sst.uuid()];
    size_t evicted_here = 0;
    // A copy: the hand may finish evicting the page while the loop yields.
    auto page_being_evicted = _page_being_evicted;
    if (page_being_evicted && (page_being_evicted->shard != this_shard() || page_being_evicted->sstable != sst.uuid())) {
        page_being_evicted.reset();
    }
    // An sstable may have millions of cached pages, so the loop yields. What
    // it found before then stays true: the hand doesn't count, nor evict,
    // the sstable's pages after their rows were deleted - it doesn't fetch
    // them anymore, and skips those of its batch (see _evicted_in_batch) -
    // except the page it is evicting, which is skipped here. But if the hand
    // starts a new pass meanwhile, that pass never counted the pages. And if
    // the hand completes its pass meanwhile, replacing _bytes by _pass_bytes,
    // _bytes counts only the pages which that pass counted, and which weren't
    // subtracted from _pass_bytes yet - so each page is subtracted from both
    // at once.
    const auto pass = _pass;
    const auto completed_passes = _completed_passes;
    for (const auto& row : rows) {
        co_await coroutine::maybe_yield();
        const auto& component = components[row.component];
        if ((!evicted_by_hand.empty() && evicted_by_hand.contains({component, row.offset}))
                || (page_being_evicted && page_being_evicted->component == component && page_being_evicted->offset == row.offset)) {
            continue;
        }
        evicted_here++;
        bool counted_by_pass = end && at_or_before(*end, end_partitions, component, row.offset)
                && (in_batch.empty() || !in_batch.contains({component, row.offset}));
        if (_completed_passes == completed_passes || (counted_by_pass && _completed_passes == completed_passes + 1)) {
            _bytes -= std::min<uint64_t>(_bytes, row.size);
        }
        if (_pass == pass && counted_by_pass) {
            _pass_bytes -= std::min<uint64_t>(_pass_bytes, row.size);
            add_to_histogram(_pass_ages, row.last_hit, -int64_t(row.size));
        }
    }
    // The evicted pages are no longer in the window, nor written during the
    // fetch of a batch.
    auto evicted = [&] (const written_page& page) {
        return page.key.sstable == sst.uuid() && page.key.shard == this_shard();
    };
    _window.erase(std::remove_if(_window.begin(), _window.end(), evicted), _window.end());
    _written_during_fetch.erase(std::remove_if(_written_during_fetch.begin(), _written_during_fetch.end(), evicted),
            _written_during_fetch.end());
    _stats.sstable_evictions += evicted_here;
}

future<> object_storage_page_cache_table::evict_other_sstables(const std::unordered_set<sstables::sstable_id>& live) {
    std::unordered_set<uint64_t> live_groups;
    for (auto sst : live) {
        live_groups.insert(estimator_group(sst));
    }
    _miss_ratio_estimator.forget_groups_if([&] (uint64_t group) { return !live_groups.contains(group); });
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). The orphans are evicted on
        // the next startup.
        co_return;
    }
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
    std::vector<std::tuple<int16_t, utils::UUID, sstring>> orphan_components;
    co_await _qp.query_internal(select_pages, db::consistency_level::ONE, {first, last},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) {
        if (orphan(row)) {
            orphan_components.emplace_back(row.get_as<int16_t>("shard"), row.get_as<utils::UUID>("sstable"), row.get_as<sstring>("component"));
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    for (auto& [shard, sst, component] : orphan_components) {
        co_await apply(component_deletion(shard, sst, component));
        // While the local disk is almost full, the deletions are flushed
        // soon, so they free space (see flush_if_needed()). Set after each
        // deletion: a flush while the deletion was applied may have cleared
        // it, without flushing the deletion.
        _pages_evicted = true;
    }
    static const auto select_hits = fmt::format("SELECT DISTINCT shard, sstable FROM {}.{} "
            "WHERE token(shard, sstable) >= ? AND token(shard, sstable) <= ?", SYSTEM_CACHE, PAGECACHE_HITS);
    std::vector<std::pair<int16_t, utils::UUID>> orphans;
    co_await _qp.query_internal(select_hits, db::consistency_level::ONE, {first, last},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) {
        if (orphan(row)) {
            orphans.emplace_back(row.get_as<int16_t>("shard"), row.get_as<utils::UUID>("sstable"));
        }
        return make_ready_future<stop_iteration>(stop_iteration::no);
    });
    for (auto& [shard, sst] : orphans) {
        co_await apply(hits_sstable_deletion(shard, sst));
    }
    // The deletions don't subtract the orphans' pages from _bytes, so they
    // don't wait for a count which may be in progress (see _count_lock): the
    // background fiber recounts the cache after them, and its count replaces
    // any earlier one. It does so in the background because a count scans
    // all of the shard's pagecache_hits, and this function runs while the
    // node starts.
    _recount_needed = true;
    _eviction_needed.signal();
}

// The component whose name - as the cache's tables store it - is given.
static std::optional<sstables::component_type> component_type_of(std::string_view name) {
    for (size_t i = 0; i < sstables::num_component_types; i++) {
        auto type = sstables::component_type(i);
        if (fmt::to_string(type) == name) {
            return type;
        }
    }
    return std::nullopt;
}

future<> object_storage_page_cache_table::copy_sstable_from_shard(sstables::sstable_id sst, shard_id from) {
    auto operation = _operations.try_hold();
    if (!operation || !adds_pages()) {
        // The cache was drained (see drain()), or adds no pages now (see
        // adds_pages()). The pages which aren't copied will be read again
        // from the object store.
        co_return;
    }
    // See _sstables_being_copied. Only a page whose eviction already started
    // can be evicted during the copy, so it isn't copied - which is harmless.
    _sstables_being_copied.insert(sst.uuid());
    auto copy_done = defer([this, sst] () noexcept { _sstables_being_copied.erase(sst.uuid()); });
    auto evicting = _page_being_evicted;
    auto being_evicted = [&] (const sstring& component, int64_t offset) {
        return evicting && *evicting == hand_position{this_shard(), sst.uuid(), component, offset};
    };
    // Unlike the other queries, these read the partitions of another shard,
    // so they are executed on that shard.
    // Each page's hits row is written before the page, as put_page() writes
    // them: if the copy fails in the middle, a hits row without a page is
    // harmless, but a page without a hits row would stay, uncounted, until
    // its sstable is deleted. The hits rows also have when the pages were
    // last hit, so the new shard evicts them in the same order as the old one
    // would. The rows are read first, but a row with a size is written, and
    // counted, only with its page - the old shard may evict the page before
    // it is read.
    static const auto select_hits = fmt::format("SELECT component, offset, last_hit, size FROM {}.{} WHERE shard = ? AND sstable = ?",
            SYSTEM_CACHE, PAGECACHE_HITS);
    // A crash may leave pages of the old shard without their rows, or with
    // rows without a size, until its reconcile() adds them - which doesn't
    // see their copies. So the rows with a size are remembered, with the index
    // of their component in components - in the order in which the query
    // returns them, as the query of the pages returns those - and the copy of
    // a page without one counts it, as reconcile() does.
    struct sized_row {
        int64_t offset;
        int32_t size;
        uint8_t component;
        std::optional<db_clock::time_point> last_hit;
    };
    std::vector<sstring> components;
    utils::chunked_vector<sized_row> sized;
    std::map<std::pair<sstring, int64_t>, std::optional<db_clock::time_point>> hit_without_size;
    co_await _qp.query_internal(select_hits, db::consistency_level::ONE, {int16_t(from), sst.uuid()},
            cql3::query_processor::default_internal_page_size,
            [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
        auto component = row.get_as<sstring>("component");
        auto offset = row.get_as<int64_t>("offset");
        auto size = row.get_opt<int32_t>("size");
        auto last_hit = row.get_opt<db_clock::time_point>("last_hit");
        if (being_evicted(component, offset)) {
            co_return stop_iteration::no;
        }
        if (!adds_pages()) {
            // The cache stopped adding pages during the copy (see
            // adds_pages()).
            co_return stop_iteration::yes;
        }
        if (size && !last_hit && far_over_limit()) {
            // As put_page() doesn't cache a page which was never hit while
            // the cache is far over its limit (see do_put_page()), the page
            // isn't copied - neither its row, nor, below, the page.
            co_return stop_iteration::no;
        }
        if (!size) {
            co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, std::nullopt, last_hit));
            hit_without_size.emplace(std::pair(std::move(component), offset), last_hit);
            co_return stop_iteration::no;
        }
        if (components.empty() || components.back() != component) {
            components.push_back(component);
        }
        sized.push_back(sized_row{.offset = offset, .size = *size, .component = uint8_t(components.size() - 1), .last_hit = last_hit});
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
    uint64_t copied_pages = 0;
    uint64_t copied_bytes = 0;
    for (const auto& component_name : cached_component_names()) {
        if (!adds_pages()) {
            break;
        }
        co_await _qp.query_internal(select, db::consistency_level::ONE, {int16_t(from), sst.uuid(), component_name},
                cql3::query_processor::default_internal_page_size,
                [&] (const cql3::untyped_result_set_row& row) -> future<stop_iteration> {
            auto component = row.get_as<sstring>("component");
            auto offset = row.get_as<int64_t>("offset");
            if (being_evicted(component, offset)) {
                co_return stop_iteration::no;
            }
            if (!adds_pages()) {
                // As above. The pages copied so far have rows in pagecache_hits,
                // and the rows without a page are harmless (see put_page()).
                co_return stop_iteration::yes;
            }
            auto page = row.get_blob_unfragmented("page");
            // The rows with a size before the page lost their pages since they
            // were read, so they aren't copied.
            while (next_sized < sized.size()
                    && std::pair(std::string_view(components[sized[next_sized].component]), sized[next_sized].offset)
                            < std::pair(std::string_view(component), offset)) {
                next_sized++;
            }
            if (next_sized < sized.size() && components[sized[next_sized].component] == component && sized[next_sized].offset == offset) {
                const auto& r = sized[next_sized];
                if (!r.last_hit && far_over_limit()) {
                    // As above - here because the copy itself may take the
                    // cache far over its limit, after the rows were read.
                    _stats.overflow_unwritten_pages++;
                    co_return stop_iteration::no;
                }
                {
                    hits_write_hold hold(*this);
                    co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, r.size, r.last_hit));
                }
                add_page_bytes(sst.uuid(), r.size, !r.last_hit);
                count_written_page(this_shard(), sst.uuid(), component, offset, r.size, r.last_hit);
                // The estimate of the old shard has the page, so this shard's
                // does too - or else its first read here would count as a miss
                // of every size, although the cache hits it.
                if (auto c = component_type_of(component)) {
                    note_copy(sst, *c, offset, r.size, r.last_hit);
                }
            } else {
                // Without a hit, unless it was hit since the old shard restarted,
                // as reconcile() does.
                auto size = int32_t(page.size());
                auto hit = hit_without_size.find({component, offset});
                auto last_hit = hit != hit_without_size.end() ? hit->second : std::nullopt;
                if (!last_hit && far_over_limit()) {
                    // As above.
                    _stats.overflow_unwritten_pages++;
                    co_return stop_iteration::no;
                }
                {
                    hits_write_hold hold(*this);
                    co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, size, std::nullopt));
                }
                add_page_bytes(sst.uuid(), size, !last_hit);
                count_written_page(this_shard(), sst.uuid(), component, offset, size, last_hit);
                if (auto c = component_type_of(component)) {
                    note_copy(sst, *c, offset, size, last_hit);
                }
            }
            // Lets tests pause between a page's row and the page.
            co_await utils::get_local_injector().inject("object_storage_page_cache_copy_page",
                    utils::wait_for_message(std::chrono::minutes(5)), false);
            copied_bytes += page.size();
            co_await apply(page_mutation(this_shard(), sst.uuid(), component, offset, std::move(page)));
            _pages_written = true;
            copied_pages++;
            co_return stop_iteration::no;
        });
    }
    pclogger.debug("Copied {} pages ({} bytes) of sstable {} from shard {}", copied_pages, copied_bytes, sst, from);
    if (over_limit()) {
        _eviction_needed.signal();
    }
}

// Bucket 0 of an age_histogram holds the ages below 1 ms. The following
// buckets start at every millisecond, until there are 4 buckets for each
// doubling of the age - so the ages in a bucket differ by at most 19% - up
// to 2^48 ms (almost 9000 years). The last bucket holds the older ages too.
static const auto age_bucket_starts = [] {
    constexpr auto age_buckets = object_storage_page_cache_table::age_buckets;
    std::array<int64_t, age_buckets> starts{};
    for (size_t i = 1; i < age_buckets; i++) {
        starts[i] = std::max<int64_t>(starts[i - 1] + 1, std::llround(std::exp2((i - 1) / 4.0)));
    }
    return starts;
}();

int64_t object_storage_page_cache_table::age_bucket_start(size_t i) {
    return age_bucket_starts[i];
}

size_t object_storage_page_cache_table::age_bucket(int64_t age_ms) {
    // A page hit after the histogram was started has a negative age.
    auto it = std::upper_bound(age_bucket_starts.begin(), age_bucket_starts.end(), std::max<int64_t>(age_ms, 0));
    return it - age_bucket_starts.begin() - 1;
}

uint64_t object_storage_page_cache_table::hit_bytes(const age_histogram& h) noexcept {
    uint64_t bytes = 0;
    for (auto b : h.buckets) {
        bytes += b;
    }
    return bytes;
}

void object_storage_page_cache_table::add_to_histogram(age_histogram& h, std::optional<db_clock::time_point> last_hit, int64_t size) {
    if (h.buckets.empty()) {
        // The histogram wasn't started.
        return;
    }
    auto& counter = last_hit
            ? h.buckets[age_bucket(std::chrono::duration_cast<std::chrono::milliseconds>(h.counted_at - *last_hit).count())]
            : h.never_hit;
    counter = size >= 0 ? counter + size : counter - std::min<uint64_t>(counter, -size);
}

void object_storage_page_cache_table::add_never_hit_to_histogram(age_histogram& h, db_clock::time_point cached_at, int64_t size) {
    auto add = [size] (uint64_t& counter) {
        counter = size >= 0 ? counter + size : counter - std::min<uint64_t>(counter, -size);
    };
    add(h.never_hit);
    if (!h.never_hit_buckets.empty()) {
        add(h.never_hit_buckets[age_bucket(std::chrono::duration_cast<std::chrono::milliseconds>(h.counted_at - cached_at).count())]);
    }
}

void object_storage_page_cache_table::add_page_bytes(utils::UUID sstable, uint64_t size, bool never_hit) {
    _bytes += size;
    _bytes_added += size;
    if (never_hit) {
        _never_hit_bytes_added += size;
    }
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
    if (_eviction_pass) {
        // The pass doesn't read the rest of the sstable's pages.
        auto kept = _eviction_pass->kept[sstable].bytes;
        _eviction_pass->left_bytes -= std::min(_eviction_pass->left_bytes, count.bytes - std::min(count.bytes, kept));
        _eviction_pass->kept.erase(sstable);
        _eviction_pass->evicted_sstables.insert(sstable);
    }
    return count;
}

// The time of a timestamp of next_timestamp().
static db_clock::time_point time_of(api::timestamp_type ts) {
    return db_clock::time_point(std::chrono::duration_cast<db_clock::duration>(std::chrono::microseconds(ts)));
}

bool object_storage_page_cache_table::writes_in_progress::contains(utils::UUID sstable, const sstring& component) const {
    auto it = pages.find(sstable);
    return sstables.contains(sstable) || (it != pages.end() && it->second.contains(component));
}

bool object_storage_page_cache_table::writes_in_progress::contains(utils::UUID sstable, const sstring& component, int64_t offset) const {
    if (sstables.contains(sstable)) {
        return true;
    }
    auto it = pages.find(sstable);
    if (it == pages.end()) {
        return false;
    }
    auto offsets = it->second.find(component);
    return offsets != it->second.end() && (offsets->second.contains(offset) || offsets->second.contains(whole_component));
}

object_storage_page_cache_table::writes_in_progress object_storage_page_cache_table::get_writes_in_progress() const {
    writes_in_progress ret{.sstables = _sstables_being_copied};
    for (const auto& [key, writes] : _pages_being_put) {
        ret.pages[key.sstable][key.component].insert(key.offset);
    }
    return ret;
}

future<> object_storage_page_cache_table::recount_cache() {
    auto range = this_shard_token_range();
    auto first = range.start()->value().raw();
    auto last = range.end()->value().raw();
    static const auto query = fmt::format("SELECT sstable, component, size, last_hit, writetime(size) AS cached_at FROM {}.{} "
            "WHERE token(shard, sstable) >= ? AND token(shard, sstable) <= ?", SYSTEM_CACHE, PAGECACHE_HITS);
    // Pages evicted during the count would be subtracted from _bytes, which
    // the count then replaces - with a count which may include them. So the
    // evictions wait for the count (see _count_lock). Until it has the count,
    // it only reads the cache's tables, so it doesn't wait for them in turn.
    auto count_lock = co_await get_unique_lock(_count_lock);
    auto started = std::chrono::steady_clock::now();
    // A page's row may stay without the page: if the page's write failed, if
    // a crash lost it, or if an eviction pass evicted it when it couldn't
    // write to pagecache_hits without waiting for memory. A pass finds such
    // rows in the components which it reads (see evicting_reader), but it
    // doesn't read a component which has no pages left. So if pages are
    // evicted by compaction, the rows of such components aren't counted - no
    // pass could evict them, and the cache would evict other pages instead -
    // and are deleted below.
    //
    // A row is written before its page, so the rows of a component whose
    // pages are being written now may have no pages yet. The rows of writes
    // which start from now on have later timestamps than count_ts.
    const auto count_ts = next_timestamp();
    const auto being_written = get_writes_in_progress();
    std::unordered_map<utils::UUID, std::unordered_set<sstring>> components_with_pages;
    if (_evicts_by_compaction) {
        static const auto select_components = fmt::format("SELECT DISTINCT shard, sstable, component FROM {}.{} "
                "WHERE token(shard, sstable, component) >= ? AND token(shard, sstable, component) <= ?", SYSTEM_CACHE, PAGECACHE);
        co_await _qp.query_internal(select_components, db::consistency_level::ONE, {first, last},
                cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) {
            components_with_pages[row.get_as<utils::UUID>("sstable")].insert(row.get_as<sstring>("component"));
            return make_ready_future<stop_iteration>(stop_iteration(_stopping));
        });
        if (_stopping) {
            co_return;
        }
    }
    struct component_rows {
        utils::UUID sstable;
        sstring component;
        bool may_have_pages;
    };
    std::optional<component_rows> current;
    std::vector<std::pair<utils::UUID, sstring>> without_pages;
    auto added_before = _bytes_added;
    uint64_t bytes = 0;
    uint64_t rows = 0;
    age_histogram ages{.counted_at = db_clock::now(), .buckets = std::vector<uint64_t>(age_buckets),
            .never_hit_buckets = std::vector<uint64_t>(age_buckets)};
    page_counts counts;
    _counts_added.emplace();
    auto counts_done = defer([this] () noexcept { _counts_added.reset(); });
    co_await _qp.query_internal(query, db::consistency_level::ONE, {first, last},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) {
        auto size = row.get_or<int32_t>("size", 0);
        auto sstable = row.get_as<utils::UUID>("sstable");
        if (_evicts_by_compaction && size) {
            auto component = row.get_as<sstring>("component");
            if (!current || current->sstable != sstable || current->component != component) {
                auto it = components_with_pages.find(sstable);
                bool may_have_pages = being_written.contains(sstable, component)
                        || (it != components_with_pages.end() && it->second.contains(component));
                current.emplace(component_rows{sstable, std::move(component), may_have_pages});
            }
            if (!current->may_have_pages && row.get_as<int64_t>("cached_at") <= count_ts) {
                if (without_pages.empty() || without_pages.back() != std::pair(current->sstable, current->component)) {
                    without_pages.emplace_back(current->sstable, current->component);
                }
                return make_ready_future<stop_iteration>(stop_iteration(_stopping));
            }
        }
        bytes += size;
        rows++;
        if (size) {
            counts[sstable].add({uint64_t(size), 1});
        }
        auto last_hit = row.get_opt<db_clock::time_point>("last_hit");
        if (last_hit || !row.has("cached_at")) {
            add_to_histogram(ages, last_hit, size);
        } else {
            add_never_hit_to_histogram(ages, time_of(row.get_as<int64_t>("cached_at")), size);
        }
        return make_ready_future<stop_iteration>(stop_iteration(_stopping));
    });
    if (_stopping) {
        co_return;
    }
    co_await utils::get_local_injector().inject("object_storage_page_cache_counted",
            utils::wait_for_message(std::chrono::minutes(5)), false);
    // The pages added while the query ran may or may not have been counted
    // by it, so count them again: counting a page twice only makes the cache
    // evict a little earlier, while not counting it at all could let the
    // cache grow beyond its limit. They were cached after the count started,
    // so they weren't hit since.
    replace_counts(std::move(counts));
    if (std::exchange(_rows_missing, false) && !_eviction_pass) {
        // This missed pages which the last eviction pass counted, so the cache
        // may be over its limit although it doesn't seem to be. Only another
        // pass finds these pages.
        _pass_incomplete = true;
    }
    _bytes = bytes + (_bytes_added - added_before);
    _bytes_counted = true;
    add_to_histogram(ages, std::nullopt, _bytes_added - added_before);
    _ages = std::move(ages);
    _never_hit_bytes_added_at_ages = _never_hit_bytes_added;
    // A count scans all of the shard's pagecache_hits, which may take long in
    // a large cache, and nothing is evicted until the first count ends - so
    // say when it ended, and how long it took.
    pclogger.info("Counted {} bytes in {} pages of the object storage page cache, in {:.3f} seconds",
            _bytes, rows, std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count());
    if (without_pages.empty()) {
        co_return;
    }
    pclogger.info("Deleting the rows of {} sstable components in pagecache_hits, which have no pages", without_pages.size());
    try {
        for (const auto& [sstable, component] : without_pages) {
            if (_stopping || put_page_would_wait()) {
                // The next count won't count the rows either, and will delete
                // them.
                break;
            }
            co_await apply(hits_component_deletion(this_shard(), sstable, component, count_ts));
        }
    } catch (...) {
        // As above.
        _stats.eviction_errors++;
        pclogger.warn("Failed to delete rows in pagecache_hits which have no pages: {}", std::current_exception());
    }
}

std::optional<db_clock::time_point> object_storage_page_cache_table::flushed_page_last_hit() const {
    // A quarter of the pages which were counted, which the histogram of their
    // ages describes - not of all the cache's bytes, which include the pages
    // cached since they were counted: if these were many, as when a flush of
    // a cache which was counted empty writes several sstables, the flushed
    // pages would be placed after all the counted pages (see
    // eviction_cutoff()), rather than with the pages which were never hit.
    uint64_t counted = _ages.never_hit;
    for (auto bytes : _ages.buckets) {
        counted += bytes;
    }
    auto cutoff = eviction_cutoff(_ages, counted / 4);
    if (cutoff == db_clock::time_point::min()) {
        return std::nullopt;
    }
    return cutoff;
}

void object_storage_page_cache_table::set_keeps_hits_since() {
    if (_cutoff == db_clock::time_point::max()) {
        // The pass evicts pages regardless of their hits, so it keeps no hit
        // since any time - the eviction age is zero (see eviction_age()).
        _keeps_hits_since = db_clock::time_point::max();
    } else if (_cutoff != db_clock::time_point::min()) {
        _keeps_hits_since = _cutoff;
    } else {
        // The pass evicts only pages which were never hit, so it keeps all
        // the pages which were hit - the oldest of which, in the histogram,
        // was hit before the start of the oldest bucket which isn't empty.
        // If no page has a hit, there is no such age - as before the first
        // pass.
        _keeps_hits_since.reset();
        for (size_t i = _ages.buckets.size(); i-- > 0;) {
            if (_ages.buckets[i]) {
                auto age = i + 1 < _ages.buckets.size() ? age_bucket_start(i + 1) : age_bucket_start(i);
                _keeps_hits_since = _ages.counted_at - std::chrono::milliseconds(age);
                break;
            }
        }
    }
}

db_clock::duration object_storage_page_cache_table::eviction_age() const noexcept {
    if (!_keeps_hits_since || *_keeps_hits_since == db_clock::time_point::max()) {
        return db_clock::duration::zero();
    }
    return std::max(db_clock::now() - *_keeps_hits_since, db_clock::duration::zero());
}

db_clock::time_point object_storage_page_cache_table::eviction_cutoff(const age_histogram& ages, uint64_t to_free) {
    // Evicting only the pages which were never hit is enough - or there is
    // no histogram yet, so evict only them, and the hand builds one.
    if (ages.never_hit >= to_free || ages.buckets.empty()) {
        return db_clock::time_point::min();
    }
    // Add the oldest buckets, until they are enough. The cutoff is at the
    // start of the last bucket added: a page which was hit then, or before,
    // is evicted.
    uint64_t bytes = ages.never_hit;
    for (size_t i = ages.buckets.size(); i-- > 0;) {
        bytes += ages.buckets[i];
        if (bytes >= to_free) {
            return ages.counted_at - std::chrono::milliseconds(age_bucket_start(i)) + std::chrono::milliseconds(1);
        }
    }
    // Not even all the counted pages are enough: more pages were cached since
    // they were counted - for example, when the shard started with an empty
    // cache, counted it, and then filled it. So evict all the counted pages,
    // which were last hit when they were counted or before, and the pages
    // which were never hit - but keep the pages which were hit since. (A page
    // is evicted if its last hit is before the cutoff, and the times have a
    // resolution of a millisecond.) A cutoff which evicted every page would
    // also evict the pages which were hit, until the hand passed all of the
    // cache.
    return ages.counted_at + std::chrono::milliseconds(1);
}

void object_storage_page_cache_table::start(scheduling_group sg) {
    register_metrics();
    record_hits_in_background();
    evict_by_compaction();
    _clearing_clean_shutdown = true;
    _evictor = with_scheduling_group(sg, [this] { return evict_in_background(); });
}

void object_storage_page_cache_table::register_metrics() {
    namespace sm = seastar::metrics;
    auto reads = sm::label("reads");
    auto reason = sm::label("reason");
    auto operation = sm::label("operation");
    auto size = sm::label("size");
    for (size_t i = 0; i < estimated_size_ratios.size(); i++) {
        _metrics.add_group("object_storage", {
            sm::make_counter("page_cache_estimated_misses",
                    [this, i] { return uint64_t(std::llround(_miss_ratio_estimator.estimated_misses(i))); },
                    sm::description("The estimated number of misses which the reads which may populate the object storage page cache "
                            "would have had if the cache were the given multiple of its size (see the developer documentation)"),
                    {size(fmt::format("{}x", estimated_size_ratios[i]))}).set_skip_when_empty(),
        });
    }
    // Every shard exports each of its metrics as a series of its own, and a
    // node which has no keyspace with disk_cache never uses the cache. So the
    // counters are exported only once they aren't zero: such a node exports
    // only the gauges.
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
        sm::make_gauge("page_cache_capacity_bytes", [this] { return limit(); },
                sm::description("The size limit of the object storage page cache, or 0 if unlimited")),
        sm::make_counter("page_cache_object_reads", [this] { return _stats.object_reads; },
                sm::description("Requests which reads through the object storage page cache sent to the object store")).set_skip_when_empty(),
        sm::make_counter("page_cache_object_read_bytes", [this] { return _stats.object_read_bytes; },
                sm::description("Bytes which reads through the object storage page cache requested from the object store")).set_skip_when_empty(),
        sm::make_counter("page_cache_evictions", [this] { return _stats.capacity_evictions; },
                sm::description("Pages evicted from the object storage page cache because it was full"), {reason("capacity")}).set_skip_when_empty(),
        sm::make_counter("page_cache_never_hit_evictions", [this] { return _stats.never_hit_evictions; },
                sm::description("Pages evicted from the object storage page cache because it was full, which were never hit since they were cached")).set_skip_when_empty(),
        sm::make_gauge("page_cache_eviction_age_seconds", [this] { return std::chrono::duration<double>(eviction_age()).count(); },
                sm::description("How long a page which isn't hit stays in the object storage page cache, now that it is full: pages hit more recently are kept, and older ones may be evicted (pages never hit are evicted first). 0 before the cache first needed to evict")),
        sm::make_counter("page_cache_evictions", [this] { return _stats.sstable_evictions; },
                sm::description("Pages evicted from the object storage page cache because their sstable was deleted"), {reason("sstable_deleted")}).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.read_errors; },
                sm::description("Failures to read the object storage page cache, after which the object store was read instead"), {operation("read")}).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.write_errors; },
                sm::description("Failures to write pages to the object storage page cache"), {operation("write")}).set_skip_when_empty(),
        sm::make_counter("page_cache_errors", [this] { return _stats.hit_recording_errors; },
                sm::description("Failures to record hits of pages of the object storage page cache"), {operation("record_hits")}).set_skip_when_empty(),
        sm::make_counter("page_cache_unrecorded_hits", [this] { return _stats.unrecorded_hits; },
                sm::description("Hits of pages of the object storage page cache which weren't recorded, because too many recordings of hits were in progress")).set_skip_when_empty(),
        sm::make_gauge("page_cache_hit_writes_in_progress", [this] { return _hit_writes_in_progress; },
                sm::description("Hits of pages of the object storage page cache which are being recorded, in the background")),
        sm::make_counter("page_cache_unwritten_pages", [this] { return _stats.unwritten_pages; },
                sm::description("Pages which weren't cached in the object storage page cache, because the local disk was almost full, or the cache was starting")).set_skip_when_empty(),
        sm::make_counter("page_cache_overflow_unwritten_pages", [this] { return _stats.overflow_unwritten_pages; },
                sm::description("Pages which were never hit, and weren't cached in the object storage page cache, because it was more "
                        "than 10% over its limit: pages were cached faster than they were evicted, say by a scan without BYPASS CACHE")).set_skip_when_empty(),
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
    _disk_space_listener.disconnect();
    _eviction_needed.broken();
    _system_tables_replayed_cv.broken();
    if (_evictor) {
        co_await std::exchange(_evictor, std::nullopt).value();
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
    co_await _hit_writes.close();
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

future<> object_storage_page_cache_table::evict_in_background() {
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
            co_await _eviction_needed.wait(was_loaded ? std::chrono::milliseconds(1000) : std::chrono::milliseconds(10));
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
            // and to flush pagecache_hits if needed, also while the cache is
            // not full.
            try {
                co_await _eviction_needed.wait(compaction_check_period(), [this] {
                    // A pass which evicts pages by compaction wakes the fiber
                    // when it ends.
                    return _stopping || ((_recount_needed || over_limit()) && !(_evicts_by_compaction && _compacting_pages));
                });
            } catch (const condition_variable_timed_out&) {
            }
            if (!_stopping && !(_evicts_by_compaction && _compacting_pages) && std::exchange(_recount_needed, false)) {
                try {
                    co_await recount_cache();
                } catch (...) {
                    _recount_needed = true;
                    throw;
                }
            }
            if (!_stopping) {
                co_await evict_if_needed();
                co_await maybe_reset_hit_filter();
                co_await flush_if_needed();
                maybe_compact_pages();
            }
        } catch (const broken_condition_variable&) {
            break;
        } catch (...) {
            _stats.eviction_errors++;
            pclogger.warn("Failed to evict pages from the object storage page cache: {}", std::current_exception());
            failed = true;
        }
        if (failed) {
            // Don't retry in a tight loop.
            failed = false;
            try {
                co_await _eviction_needed.wait(std::chrono::seconds(1));
            } catch (const condition_variable_timed_out&) {
            } catch (const broken_condition_variable&) {
                break;
            }
        }
    }
}

// The tables skip the commitlog, and are flushed separately, so a crash may
// leave pages without their rows in pagecache_hits (see flush_if_needed()) -
// which eviction and the count of the cache's bytes go by: such a page
// would stay, uncounted, until its sstable is deleted. So after a crash, the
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
// the flushed-before timestamps, which aren't flushed, only after the replay
// - see after_system_tables_replayed().)
//
// If an eviction pass is needed to find pages without rows - because a pass
// which evicted pages didn't complete, or didn't write the rows of the pages
// which it kept (see _pass_incomplete and _rows_missing) - the record says
// so, so that the cache starts such a pass when it starts. reconcile()
// wouldn't find these pages, which may be in any of the sstables.
static sstring clean_shutdown_key() {
    return fmt::format("object_storage_page_cache_clean_shutdown_{}", this_shard_id());
}

// The value of the record of a clean shutdown after which an eviction pass is
// needed, rather than "true".
static constexpr std::string_view clean_shutdown_pass_needed = "pass needed";

// The keys of this shard's flushed-before timestamps in system.scylla_local:
// of the rows in pagecache_hits of the pages written before it (see
// flush_if_needed()), and of the deletions of the pages evicted before it
// (see flush_evictions()).
static sstring rows_flushed_before_key() {
    return fmt::format("object_storage_page_cache_rows_flushed_before_{}", this_shard_id());
}

static sstring evictions_flushed_before_key() {
    return fmt::format("object_storage_page_cache_evictions_flushed_before_{}", this_shard_id());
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
    if (clean && rs->one().get_as<sstring>("value") == clean_shutdown_pass_needed) {
        pclogger.info("The object storage page cache needs to compact its sstables to find the pages without rows in pagecache_hits "
                "which an incomplete compaction left before the shutdown");
        _pass_incomplete = true;
    }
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
        auto value = _pass_incomplete || _rows_missing ? sstring(clean_shutdown_pass_needed) : sstring("true");
        co_await write_scylla_local(_db, clean_shutdown_key(), std::move(value), api::new_timestamp());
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
    // _started_ts. If a flushed-before timestamp is after it - the clock went
    // back since it was recorded - a crash before it is recorded again would
    // leave pages written since without their rows, or evicted pages whose
    // deletions weren't flushed, before it, where reconcile() doesn't look
    // for them. So it is lowered to _started_ts - with a write timestamp
    // after the old one's, which a replay of the commitlog then doesn't
    // override.
    for (const auto& key : {rows_flushed_before_key(), evictions_flushed_before_key()}) {
        if (auto flushed_before = co_await read_flushed_before(key); flushed_before && flushed_before->first > _started_ts) {
            co_await record_flushed_before(key, _started_ts, std::max(api::new_timestamp(), flushed_before->second + 1));
        }
    }
    if (!clean_shutdown) {
        co_await reconcile();
    }
}

// Calls func with the keys of this shard's pages in an sstable of one of the
// cache's tables which may have lost their rows in pagecache_hits, or their
// sizes, in a crash - those whose writes are since the table's flushed-before
// timestamp: of pagecache, the pages written since the rows were flushed; of
// pagecache_hits, the rows whose size was deleted since the evictions were
// flushed (see evict_page()). The sstable alone doesn't tell whether they
// did, which reconcile() then looks up.
static future<> for_each_reconcile_candidate(replica::database& db, const replica::table& table, sstables::shared_sstable sst,
        api::timestamp_type since, std::function<future<>(utils::UUID, sstring, int64_t)> func) {
    auto s = table.schema();
    bool pages = s->cf_name() == object_storage_page_cache_table::PAGECACHE;
    // pagecache has no size column.
    const column_definition* size = pages ? nullptr : s->get_column_definition("size");
    auto permit = db.object_storage_page_cache_semaphore().make_tracking_only_permit(s, "object_storage_page_cache_reconcile", db::no_timeout, {});
    auto range = dht::to_partition_range(this_shard_token_range());
    auto reader = sst->make_reader(s, permit, range, s->full_slice());
    std::exception_ptr ex;
    try {
        std::optional<utils::UUID> sstable;
        // The component, which is in pagecache's partition key, and in
        // pagecache_hits' clustering key.
        sstring component;
        while (auto mf = co_await reader()) {
            if (mf->is_partition_start()) {
                auto key = mf->as_partition_start().key().key().explode(*s);
                // The partitions of shards which no longer exist, which are
                // in the last shard's range, are orphans, which
                // evict_other_sstables() evicts.
                sstable.reset();
                if (value_cast<int16_t>(short_type->deserialize(key[0])) == this_shard()) {
                    sstable = value_cast<utils::UUID>(uuid_type->deserialize(key[1]));
                    if (pages) {
                        component = value_cast<sstring>(utf8_type->deserialize(key[2]));
                    }
                }
            } else if (mf->is_clustering_row() && sstable) {
                const auto& row = mf->as_clustering_row();
                bool candidate;
                if (pages) {
                    candidate = row.marker().is_live() && row.marker().timestamp() >= since;
                } else {
                    auto* cell = row.cells().find_cell(size->id);
                    candidate = cell && !cell->as_atomic_cell(*size).is_live() && cell->as_atomic_cell(*size).timestamp() >= since;
                }
                if (candidate) {
                    auto key = row.key().explode(*s);
                    if (pages) {
                        co_await func(*sstable, component, value_cast<int64_t>(long_type->deserialize(key[0])));
                    } else {
                        co_await func(*sstable, value_cast<sstring>(utf8_type->deserialize(key[0])),
                                value_cast<int64_t>(long_type->deserialize(key[1])));
                    }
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
    // flushed, and those of pagecache_hits with sizes deleted since the
    // evictions were flushed - all of them if the flushes weren't recorded.
    auto rows_flushed_before = co_await read_flushed_before(rows_flushed_before_key());
    auto evictions_flushed_before = co_await read_flushed_before(evictions_flushed_before_key());
    uint64_t found_pages = 0;
    uint64_t found_bytes = 0;
    size_t read_sstables = 0;
    uint64_t read_bytes = 0;
    // Adds the row of a page, if it has none, or its size, if its row has
    // none.
    auto reconcile_page = [&] (utils::UUID sst, sstring component, int64_t offset) -> future<> {
        auto rs = co_await _qp.execute_internal(hits_query, {this_shard(), sst, component, offset}, cql3::query_processor::cache_internal::yes);
        // A row without a size was written by a hit of the page after the
        // crash (see write_hits()), or is of a page which the hand evicted
        // (see evict_page()) - which a crash may have brought back.
        std::optional<db_clock::time_point> last_hit;
        if (!rs->empty()) {
            if (rs->one().has("size")) {
                co_return;
            }
            last_hit = rs->one().get_opt<db_clock::time_point>("last_hit");
        }
        // A page which is still cached had its row's size, if it had one,
        // when its row was read: a page is cached after its row is written,
        // and evicting it deletes its row's size after it - and the hand
        // doesn't evict a page whose row has no size.
        auto page_rs = co_await _qp.execute_internal(page_query, {this_shard(), sst, component, offset},
                cql3::query_processor::cache_internal::yes);
        if (page_rs->empty()) {
            co_return;
        }
        auto size = int32_t(page_rs->one().get_blob_unfragmented("page").size());
        // Without a hit, unless it was hit since the restart - so a page which
        // wasn't is evicted first. Like put_page(), it holds a timestamp
        // before the row's until the row is written, so the hand doesn't
        // delete the row, with its size, as it fetched it before (see
        // _hits_writes_in_flight).
        {
            hits_write_hold hold(*this);
            co_await apply(hits_mutation(this_shard(), sst, component, offset, size, std::nullopt));
        }
        count_written_page(this_shard(), sst, component, offset, size, last_hit);
        add_page_bytes(sst, size, !last_hit);
        found_pages++;
        found_bytes += size;
    };
    for (const auto& [name, flushed_before] : {std::pair(PAGECACHE, rows_flushed_before), std::pair(PAGECACHE_HITS, evictions_flushed_before)}) {
        auto& table = _db.find_column_family(SYSTEM_CACHE, name);
        auto since = flushed_before ? flushed_before->first : api::min_timestamp;
        // A snapshot of the table's sstables, which keeps them while they
        // are read, even if a compaction replaces them.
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
    }
    if (found_pages) {
        // The rows and sizes which this added are flushed before the cache
        // records flushes again (see flush_if_needed() and flush_evictions()).
        // Otherwise a flush of pagecache alone could record a timestamp after
        // a size given back to the row of an evicted page which the crash
        // brought back - and another crash, which loses the size, would leave
        // the row without it where reconcile() doesn't look.
        co_await _db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS).flush();
        _pages_written = true;
        _eviction_needed.signal();
    }
    pclogger.info("Found {} pages, of {} bytes, of the object storage page cache without rows in pagecache_hits, and added their rows "
            "(read {} sstables, of {} bytes, with writes since the last flush)", found_pages, found_bytes, read_sstables, read_bytes);
    _reconciled = true;
}

// The tables skip the commitlog, so a crash loses what their memtables hold.
// But eviction and the count of the cache's bytes find pages only through
// their rows in pagecache_hits, so a crash must not leave a page in pagecache
// without its row in pagecache_hits. A page's row in pagecache_hits is
// written before the page (put_page()), but when memtables take too much
// memory, the largest one is flushed - almost always pagecache's - so
// pagecache_hits' rows could stay in memory for long, while their pages are
// flushed. (Eviction doesn't leave pages without rows: see evict_page().)
//
// So the background fiber, every flush_period, flushes pagecache_hits if
// pagecache's memtable was sealed, to be flushed, since pagecache_hits was
// last flushed, and pages were written since then. Flushing it at other
// times would protect no page - until pagecache's memtable is flushed, a
// crash loses the pages in it along with their rows - and would write tiny
// sstables, and compact them, even when the cache writes only a few pages,
// as when nearly all reads hit it. Then a crash leaves without their rows
// only pages which flushes of pagecache in about the last flush_period
// before it wrote. Recorded hits don't require a flush: losing them is
// harmless. pagecache, whose memtable is large, is flushed only when it
// fills, and when the hand starts a pass (see flush_evictions()) - flushing
// it often would make its sstables small, and the compactions which merge
// them would rewrite the cache's pages more times. Only while the local disk
// is almost full is it flushed every flush_period after evictions, so they
// free space.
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
    if (_disk_limit) {
        // While the local disk is almost full, the evicted pages free their
        // space only when their deletions are flushed, and compacted (see
        // apply_disk_space()) - so pagecache is flushed every flush_period
        // too.
        co_await flush_evictions();
    }
    auto switches = _db.find_column_family(SYSTEM_CACHE, PAGECACHE).get_stats().memtable_switch_count;
    if (!_pages_written || switches == _pages_memtable_switches) {
        co_return;
    }
    _pages_written = false;
    _pages_memtable_switches = switches;
    auto flushed_before = next_timestamp();
    co_await _db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS).flush();
    // Lets tests keep the timestamp, as if the table weren't flushed since.
    if (_reconciled && !utils::get_local_injector().enter("object_storage_page_cache_keep_flushed_before")) {
        co_await record_flushed_before(rows_flushed_before_key(), flushed_before);
    }
}

future<> object_storage_page_cache_table::flush_evictions() {
    if (!std::exchange(_pages_evicted, false)) {
        co_return;
    }
    // Every page evicted before this timestamp has its deletion applied
    // before the flush, which persists it (see evict_page()).
    auto flushed_before = next_timestamp();
    try {
        co_await _db.find_column_family(SYSTEM_CACHE, PAGECACHE).flush();
    } catch (...) {
        _pages_evicted = true;
        throw;
    }
    if (_reconciled && !utils::get_local_injector().enter("object_storage_page_cache_keep_flushed_before")) {
        co_await record_flushed_before(evictions_flushed_before_key(), flushed_before);
    }
}

// Compacting all of pagecache: a page is deleted - when the hand evicts it,
// or when its sstable is deleted - by a tombstone, but the page's disk space
// is freed only when a compaction merges the tombstone with the page.
// Incremental compaction doesn't find such pages: it chooses what to compact
// by the sizes of the sstables, and a tombstone is tiny - one partition
// tombstone deletes all the cached pages of a component, which may take
// gigabytes - so it may stay in a small sstable, while the pages which it
// deletes are compacted into the largest one. The pages which a compaction or
// a memtable flush copies to the cache are written to sstables of their own
// (see make_copied_pages_writer()), so their tombstones, which are applied
// to the memtable, meet them only in compaction - while a page in the
// memtable is deleted by a tombstone applied there at once. (Neither would a
// space amplification goal find the deleted pages: see schema().)
//
// So when this shard's pagecache sstables take more than
// _space_amplification_limit times the disk space which its pages need, the
// cache compacts them all. The disk space which the pages need is the bytes
// which the cache counts, times the disk space per byte of pages which the
// sstables took after the last such compaction (_disk_overhead) - the
// overhead of the pages' rows, which is larger for smaller pages. That
// overhead is the size of the sstable run which the compaction wrote, over
// the bytes of the pages which it wrote (eviction_pass::written_bytes) - or,
// if the cache evicts pages with a hand rather than by compaction, over the
// bytes counted when it started: the pages cached during the compaction are
// in neither, and the pages evicted during it are in both. The cache
// doesn't compact for less than min_garbage_of_limit of its limit of
// garbage, which in a small cache could be just the fixed sizes of its
// sstables' components.
//
// The limit is the object_storage_page_cache_space_amplification_limit
// option. In a full cache, whose new pages evict as many bytes of old ones,
// each such compaction rewrites all of the pages after (limit - 1) times
// their bytes were added, so the limit trades disk space for writes, and
// which is better depends on the workload. One limit applies to the pages
// of all the tables cached on the node, which are in the same sstables.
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
// which changes a lot. Only while the local disk is almost full does the
// cache compact as soon as it needs to, so that the pages which it evicts
// free their space (see apply_disk_space()). It is a major compaction, which
// runs in the maintenance scheduling group, and drain() stops it.
static constexpr double min_garbage_of_limit = 0.01;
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
    // The pages which need to be evicted may all be in the memtable, which
    // compact_pages() flushes.
    bool evict = _evicts_by_compaction && (over_limit() || _pass_incomplete);
    if (runs.empty() && !evict) {
        return false;
    }
    auto largest_run = runs.empty() ? 0 : std::ranges::max(runs | std::views::values);
    auto needed = _bytes * _disk_overhead;
    bool too_large = disk > needed * _space_amplification_limit && disk - needed >= limit() * min_garbage_of_limit;
    bool spread = now - _quiet_since >= quiet_period() && disk - largest_run >= disk * spread_fraction;
    if (!too_large && !spread && !evict) {
        return false;
    }
    if (!_disk_full && !evict) {
        auto id = table.schema()->id();
        auto compacting = table.get_compaction_manager().get_compactions([id] (const compaction::compaction_group_view* v) {
            return v->schema()->id() == id;
        });
        if (!compacting.empty()) {
            return false;
        }
    }
    auto operation = _operations.try_hold();
    if (!operation) {
        return false;
    }
    if (evict && over_limit()) {
        pclogger.info("The object storage page cache holds {} bytes of pages, more than its limit of {}: compacting its sstables, "
                "of {} bytes, to evict pages", _bytes, limit(), disk);
    } else if (evict) {
        pclogger.info("An eviction pass of the object storage page cache didn't finish: compacting its sstables, of {} bytes, "
                "to evict pages again", disk);
    } else if (too_large) {
        pclogger.info("The object storage page cache's sstables take {} bytes on disk, for {} bytes of pages: compacting them",
                disk, _bytes);
    } else {
        pclogger.info("The object storage page cache changed little, and {} of the {} bytes of its sstables are outside their "
                "largest run: compacting them", disk - largest_run, disk);
    }
    _compacting_pages = true;
    (void)[] (object_storage_page_cache_table& cache, gate::holder) -> future<> {
        bool failed = false;
        try {
            co_await cache.compact_pages();
        } catch (...) {
            if (cache._stopping) {
                pclogger.debug("Compacting the object storage page cache's sstables stopped: {}", std::current_exception());
            } else {
                pclogger.warn("Failed to compact the object storage page cache's sstables: {}", std::current_exception());
            }
            failed = true;
        }
        // Don't retry in a tight loop, as the background fiber would if the
        // cache is over its limit.
        for (int i = 0; i < 100 && failed && cache._evicts_by_compaction && !cache._stopping; i++) {
            co_await sleep(std::chrono::milliseconds(100));
        }
        cache._compacting_pages = false;
        if (!cache._stopping) {
            cache._eviction_needed.signal();
        }
    }(*this, std::move(*operation));
    return true;
}

// Reads the rows of pagecache_hits of an sstable's component, in offset order,
// for an eviction pass.
class object_storage_page_cache_table::page_hits_reader {
    replica::table& _table;
    schema_ptr _schema;
    const column_definition& _last_hit_column;
    const column_definition& _size_column;
    // The ranges which the mutation reader reads, which must live as long as
    // it does.
    dht::partition_range _range;
    query::partition_slice _slice;
    reader_permit _permit;
    mutation_reader _reader;
    tombstone _partition_tombstone;
    tombstone _range_tombstone;
public:
    struct row {
        int64_t offset;
        // recount_cache() counts only rows with a size. A row without one was
        // written by a hit of a page which had no row.
        std::optional<int32_t> size;
        std::optional<db_clock::time_point> last_hit;
        // The last write of the row, and the write of its size - when its
        // page was last cached.
        api::timestamp_type timestamp;
        api::timestamp_type size_timestamp = api::missing_timestamp;
    };

    page_hits_reader(replica::database& db, utils::UUID sstable, const sstring& component)
        : _table(db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS))
        , _schema(_table.schema())
        , _last_hit_column(*_schema->get_column_definition("last_hit"))
        , _size_column(*_schema->get_column_definition("size"))
        , _range(dht::partition_range::make_singular(dht::decorate_key(*_schema, cache_partition_key(*_schema, this_shard(), sstable))))
        , _slice(partition_slice_builder(*_schema).with_range(query::clustering_range::make_singular(
                clustering_key_prefix::from_exploded(*_schema, {data_value(component).serialize_nonnull()}))).build())
        , _permit(db.object_storage_page_cache_semaphore().make_tracking_only_permit(_schema, "object_storage_page_cache_evict", db::no_timeout, {}))
        , _reader(_table.make_mutation_reader(_schema, _permit, _range, _slice, nullptr,
                streamed_mutation::forwarding::no, mutation_reader::forwarding::no))
    {}
    // The mutation reader refers to _range and _slice.
    page_hits_reader(page_hits_reader&&) = delete;

    // Returns the next row which no tombstone deletes, or nothing after the
    // last one.
    future<std::optional<row>> next() {
        while (auto mf = co_await _reader()) {
            if (mf->is_partition_start()) {
                _partition_tombstone = mf->as_partition_start().partition_tombstone();
            } else if (mf->is_range_tombstone_change()) {
                _range_tombstone = mf->as_range_tombstone_change().tombstone();
            } else if (mf->is_clustering_row()) {
                const auto& cr = mf->as_clustering_row();
                auto t = std::max({_partition_tombstone, _range_tombstone, cr.tomb().tomb()});
                row r{.timestamp = api::missing_timestamp};
                if (cr.marker().is_live(t, gc_clock::now())) {
                    r.timestamp = cr.marker().timestamp();
                }
                if (auto* cell = cr.cells().find_cell(_last_hit_column.id)) {
                    auto last_hit = cell->as_atomic_cell(_last_hit_column);
                    if (last_hit.is_live(t, false)) {
                        r.last_hit = value_cast<db_clock::time_point>(timestamp_type->deserialize_value(last_hit.value()));
                        r.timestamp = std::max(r.timestamp, last_hit.timestamp());
                    }
                }
                if (auto* cell = cr.cells().find_cell(_size_column.id)) {
                    auto size = cell->as_atomic_cell(_size_column);
                    if (size.is_live(t, false)) {
                        r.size = value_cast<int32_t>(int32_type->deserialize_value(size.value()));
                        r.size_timestamp = size.timestamp();
                        r.timestamp = std::max(r.timestamp, size.timestamp());
                    }
                }
                if (r.timestamp != api::missing_timestamp) {
                    r.offset = value_cast<int64_t>(long_type->deserialize_value(cr.key().get_component(*_schema, 1)));
                    co_return r;
                }
            }
        }
        co_return std::nullopt;
    }

    future<> close() noexcept {
        return _reader.close();
    }
};

// Wraps the reader of the input of a compaction of all of this shard's
// pagecache sstables, and drops the pages which the eviction pass evicts (see
// compact_pages()). It also counts the pages which it keeps.
//
// A page's row in pagecache has its size, and when it was cached. When it was
// last hit is in pagecache_hits: a partition of pagecache has the pages of a
// component of an sstable, in offset order, so for each partition, the reader
// also reads the component's rows in pagecache_hits, in the same order.
//
// A pass which evicts pages starts with the count of recount_cache(), which
// counts the rows with a size. Some pages may have no such row: a crash may
// lose it, and a pass deletes the rows of the pages which it evicts before the
// compaction replaces their sstables, so if it doesn't complete, the pages are
// still there. So when the reader finds such a page, it adds it to the count -
// as a page which was never hit, unless its row has a hit - and if it keeps
// the page, gives it a row. Likewise, a row may have no page (see
// recount_cache()): the reader subtracts it from the count, and deletes it. So
// when the pass ends, the count, and the rows, are right.
class object_storage_page_cache_table::evicting_reader : public mutation_reader::impl {
    object_storage_page_cache_table& _cache;
    eviction_pass& _pass;
    mutation_reader _reader;
    const column_definition& _page_column;
    // The current partition: the sstable and the component, the tombstone
    // which deletes its older pages, and the next of its rows in
    // pagecache_hits.
    utils::UUID _sstable;
    sstring _component;
    tombstone _partition_tombstone;
    std::unique_ptr<page_hits_reader> _hits;
    std::optional<page_hits_reader::row> _next_hits;
    // Changes of rows in pagecache_hits, which are applied together.
    static constexpr size_t max_changes = 1000;
    std::optional<mutation> _changes;
    size_t _changes_size = 0;
    // Whether these add rows of pages which the pass keeps.
    bool _changes_add_rows = false;
public:
    evicting_reader(object_storage_page_cache_table& cache, eviction_pass& pass, mutation_reader reader)
        : impl(reader.schema(), reader.permit())
        , _cache(cache)
        , _pass(pass)
        , _reader(std::move(reader))
        , _page_column(*_schema->get_column_definition("page"))
    {}

    virtual future<> fill_buffer() override {
        while (!is_buffer_full() && !is_end_of_stream()) {
            auto mf = co_await _reader();
            if (!mf) {
                _end_of_stream = true;
                _pass.finished = true;
            } else if (mf->is_partition_start()) {
                if (co_await start_partition(mf->as_partition_start())) {
                    push_mutation_fragment(std::move(*mf));
                } else {
                    co_await _reader.next_partition();
                }
            } else if (mf->is_clustering_row()) {
                if (co_await keep(mf->as_clustering_row())) {
                    push_mutation_fragment(std::move(*mf));
                }
            } else {
                if (mf->is_end_of_partition()) {
                    co_await end_partition();
                }
                push_mutation_fragment(std::move(*mf));
            }
        }
    }

    virtual future<> next_partition() override {
        clear_buffer_to_next_partition();
        if (is_buffer_empty() && !is_end_of_stream()) {
            co_await close_hits();
            co_await _reader.next_partition();
        }
    }
    virtual future<> fast_forward_to(const dht::partition_range&) override {
        return make_exception_future<>(make_backtraced_exception_ptr<std::bad_function_call>());
    }
    virtual future<> fast_forward_to(position_range) override {
        return make_exception_future<>(make_backtraced_exception_ptr<std::bad_function_call>());
    }
    virtual future<> close() noexcept override {
        co_await close_hits();
        co_await _reader.close();
    }
private:
    // Returns whether the partition's pages may be kept.
    future<bool> start_partition(const partition_start& ps) {
        auto key = ps.key().key().explode(*_schema);
        _sstable = value_cast<utils::UUID>(uuid_type->deserialize(key[1]));
        // The pages of shards which no longer exist are in the last shard's
        // sstables, and of no use to any shard (see this_shard_token_range()).
        if (value_cast<int16_t>(short_type->deserialize(key[0])) != this_shard() || _pass.evicted_sstables.contains(_sstable)) {
            co_return false;
        }
        co_await utils::get_local_injector().inject("object_storage_page_cache_eviction_pass", [this] (auto& handler) -> future<> {
            if (_pass.left_bytes <= handler.template get<uint64_t>("left_bytes").value_or(0)) {
                co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes(5));
            }
        });
        _component = value_cast<sstring>(utf8_type->deserialize(key[2]));
        _partition_tombstone = ps.partition_tombstone();
        _hits = std::make_unique<page_hits_reader>(_cache._db, _sstable, _component);
        _next_hits = co_await _hits->next();
        co_return true;
    }

    // Returns whether the page is kept, or deleted already - then the
    // compaction drops it.
    future<bool> keep(const clustering_row& row) {
        auto t = std::max(_partition_tombstone, row.tomb().tomb());
        auto* cell = row.cells().find_cell(_page_column.id);
        if (!cell) {
            co_return true;
        }
        auto page = cell->as_atomic_cell(_page_column);
        if (!page.is_live(t, false)) {
            co_return true;
        }
        const uint64_t size = page.value().size_bytes();
        const auto offset = value_cast<int64_t>(long_type->deserialize_value(row.key().get_component(*_schema, 0)));
        co_await skip_hits_before(offset);
        std::optional<db_clock::time_point> last_hit;
        bool has_row = _next_hits && _next_hits->offset == offset;
        bool has_size = has_row && _next_hits->size;
        // The page was cached again since the pass started, and this copy is
        // older: the new one isn't among the pages which the pass reads, and
        // was counted again when it was cached.
        const bool cached_again = has_size && _next_hits->size_timestamp >= _pass.started_ts && page.timestamp() < _pass.started_ts;
        // recount_cache() counted the page by the time of its row, which is
        // usually written slightly before the page. But the row may be newer
        // than this copy of the page: if the page was cached again since, or
        // if an earlier pass wrote the row, which was missing. In the latter
        // case, recount_cache() counted the page as newer than it is, so the
        // pass's cutoffs are less accurate, but it still evicts the page by
        // its real age, and not more pages than it needs to.
        const auto cached_at = time_of(has_size ? std::min(_next_hits->timestamp, page.timestamp()) : page.timestamp());
        if (has_row) {
            last_hit = _next_hits->last_hit;
            _next_hits = co_await _hits->next();
        }
        if (_pass.evicted_sstables.contains(_sstable)) {
            // Evicted since the partition started, and not counted anymore.
            co_return false;
        }
        if (!has_size && _pass.corrects_count) {
            count_page(size, last_hit, cached_at);
        }
        _cache.advance_pass(_pass, size, last_hit, cached_at);
        if (cached_again) {
            // Keeping this copy too would leave the page counted twice, until
            // the next count. The page stays cached, so this isn't an
            // eviction.
            _cache._bytes -= std::min(_cache._bytes, size);
            if (auto it = _cache._counts.find(_sstable); it != _cache._counts.end()) {
                it->second.subtract({size, 1});
            }
            co_return false;
        }
        if (!_cache.should_evict(_pass, last_hit, cached_at)) {
            _pass.kept[_sstable].add({size, 1});
            _pass.written_bytes += size;
            if (last_hit) {
                add_to_histogram(_pass.ages, last_hit, size);
            } else {
                add_never_hit_to_histogram(_pass.ages, cached_at, size);
            }
            if (!has_size) {
                // Its last hit, if it has one, stays. If the sstable is
                // evicted from now on, this deletes the row, as it takes a
                // later timestamp.
                change_hits(hits_mutation(this_shard(), _sstable, _component, offset, int32_t(size), std::nullopt));
                _changes_add_rows = true;
                co_await maybe_apply_changes();
            }
            co_return true;
        }
        _pass.evicted.add({size, 1});
        _cache._bytes -= std::min(_cache._bytes, size);
        if (auto it = _cache._counts.find(_sstable); it != _cache._counts.end()) {
            it->second.subtract({size, 1});
        }
        _cache._stats.capacity_evictions++;
        if (!last_hit) {
            _cache._stats.never_hit_evictions++;
        }
        if (has_row) {
            co_await delete_hits(offset);
        }
        co_return false;
    }

    future<> end_partition() {
        co_await skip_hits_before(std::nullopt);
        co_await apply_changes();
        co_await close_hits();
    }

    // Counts a page which recount_cache() didn't count.
    void count_page(uint64_t size, std::optional<db_clock::time_point> last_hit, db_clock::time_point cached_at) {
        _cache._bytes += size;
        _cache._counts[_sstable].add({size, 1});
        _pass.left_bytes += size;
        if (last_hit) {
            add_to_histogram(_pass.left, last_hit, size);
        } else {
            add_never_hit_to_histogram(_pass.left, cached_at, size);
        }
    }

    // Passes the rows of pagecache_hits before the given offset, or all of
    // the rest, which have no page among those which the pass reads. Deletes
    // those which were written before the pass started, unless their page may
    // still be being written, as its row is written first.
    future<> skip_hits_before(std::optional<int64_t> offset) {
        while (_next_hits && (!offset || _next_hits->offset < *offset)) {
            if (_next_hits->timestamp < _pass.started_ts && !_pass.being_written.contains(_sstable, _component, _next_hits->offset)) {
                if (_next_hits->size && _pass.corrects_count && !_pass.evicted_sstables.contains(_sstable)) {
                    uncount_row(*_next_hits);
                }
                co_await delete_hits(_next_hits->offset);
            }
            _next_hits = co_await _hits->next();
        }
    }

    // Subtracts a row without a page, which recount_cache() counted.
    void uncount_row(const page_hits_reader::row& row) {
        const uint64_t size = *row.size;
        _cache._bytes -= std::min(_cache._bytes, size);
        if (auto it = _cache._counts.find(_sstable); it != _cache._counts.end()) {
            it->second.subtract({size, 1});
        }
        _pass.left_bytes -= std::min(_pass.left_bytes, size);
        if (row.last_hit) {
            add_to_histogram(_pass.left, row.last_hit, -int64_t(size));
        } else {
            // The row was written just before the page would have been.
            add_never_hit_to_histogram(_pass.left, time_of(row.timestamp), -int64_t(size));
        }
    }

    // Deletes a page's row in pagecache_hits - unless it was written again
    // since the pass started, as when the page was cached again, or if
    // it may have been written just before that, by a write which didn't
    // write the page yet.
    future<> delete_hits(int64_t offset) {
        if (_pass.being_written.contains(_sstable, _component, offset)) {
            co_return;
        }
        auto s = hits_schema();
        mutation m(s, cache_partition_key(*s, this_shard(), _sstable));
        m.partition().apply_delete(*s, cache_clustering_key(*s, _component, offset), tombstone(_pass.started_ts, gc_clock::now()));
        change_hits(std::move(m));
        co_await maybe_apply_changes();
    }

    void change_hits(mutation m) {
        if (_changes) {
            _changes->apply(std::move(m));
        } else {
            _changes.emplace(std::move(m));
        }
        ++_changes_size;
    }

    future<> maybe_apply_changes() {
        if (_changes_size >= max_changes) {
            co_await apply_changes();
        }
    }

    future<> apply_changes() {
        if (_changes && !_cache.put_page_would_wait()) {
            co_await _cache.apply(std::move(*_changes));
        } else if (_changes_add_rows) {
            _pass.rows_missing = true;
        }
        // If the write would wait for memory - which may be freed only once
        // this pass frees disk space - the rows of evicted pages stay, and
        // kept pages stay without rows, until the next pass reads the
        // component - or, if it has no pages left, until the next
        // recount_cache().
        _changes.reset();
        _changes_size = 0;
        _changes_add_rows = false;
    }

    future<> close_hits() noexcept {
        _next_hits.reset();
        if (auto hits = std::exchange(_hits, nullptr)) {
            co_await hits->close();
        }
    }
};

void object_storage_page_cache_table::count_pages_left(eviction_pass& pass) const {
    pass.left_bytes = _bytes;
    pass.planned_to_keep = _bytes > eviction_target() ? double(eviction_target()) / _bytes : 1;
    pass.left = _ages;
    // The pages cached since _ages was built, just before the pass started.
    auto added_never_hit = _never_hit_bytes_added - _never_hit_bytes_added_at_ages;
    add_never_hit_to_histogram(pass.left, pass.left.counted_at, added_never_hit);
}

void object_storage_page_cache_table::choose_cutoffs(eviction_pass& pass) {
    // First the pages which were never hit, from the one cached longest ago,
    // and then those which were hit, from the one last hit longest ago.
    auto target = eviction_target();
    auto to_free = _bytes - std::min(_bytes, target);
    auto to_free_to_limit = _bytes - std::min(_bytes, limit());
    // A page which was hit since the pass started is in the histogram with its
    // older hit, and stays there when the pass reads it. So if the histogram
    // has more bytes than are left to read, some of its old pages aren't
    // really old. Evict according to the fraction of the pages to evict.
    if (auto counted = pass.left.never_hit + hit_bytes(pass.left); counted > pass.left_bytes && pass.left_bytes) {
        auto ratio = double(counted) / pass.left_bytes;
        // The ratio may be very large near the end of the pass, and the pass
        // can't free more than all of the cache.
        to_free = std::min(to_free * ratio, double(_bytes));
        to_free_to_limit = std::min(to_free_to_limit * ratio, double(_bytes));
    }
    pass.never_hit_cutoff = db_clock::time_point::max();
    if (_insufficient_passes >= 2 && hit_bytes(_ages) > target) {
        // The last passes evicted too little, because pages were hit after
        // the histograms were built. So this pass evicts pages regardless
        // of their hits, to keep the cache within its limit even if all of
        // its pages are hit all the time.
        pass.hit_cutoff = db_clock::time_point::max();
    } else if (pass.left.never_hit >= to_free || (pass.overflowed && pass.left.never_hit >= to_free_to_limit)) {
        // Evicting only pages which were never hit is enough. Also when
        // they are only enough to bring the cache to its limit, while they
        // were cached faster than they were evicted, so that some weren't
        // cached (see do_put_page()) - say, by a scan: more such pages would
        // take the place of the pages which were hit.
        pass.hit_cutoff = db_clock::time_point::min();
        uint64_t bytes = 0;
        for (size_t i = pass.left.never_hit_buckets.size(); i-- > 0;) {
            bytes += pass.left.never_hit_buckets[i];
            if (bytes >= to_free) {
                pass.never_hit_cutoff = pass.left.counted_at - std::chrono::milliseconds(age_bucket_start(i)) + std::chrono::milliseconds(1);
                break;
            }
        }
    } else {
        pass.hit_cutoff = eviction_cutoff(pass.left, to_free);
    }
    _cutoff = pass.hit_cutoff;
    set_keeps_hits_since();
}

// While an eviction pass runs, pages are cached, and the limit may be lowered
// - as when the local disk fills up - so the pass may need to evict more pages
// than it expected when it started. The longer it ran, the fewer pages are
// left for it to read, and it can only evict those. So it chooses its cutoffs
// again each time it reads 1/choices_per_pass of the cache.
//
// If it read more than half of the cache, and can now keep, of the pages which
// are left, less than half of the fraction which it planned to keep when it
// started, it would evict pages which were hit recently, after it kept pages
// which weren't. So it stops, and another pass starts, which chooses from all
// the pages. It doesn't stop if the cutoffs which it has evict enough of the
// pages which are left: then the pages which it planned to evict just happen to
// be there, as when a scan cached a large sstable.
//
// Stopping is cheap: the stopped compaction already replaced most of the
// sstables which it read, and freed the space of their evicted pages. It only
// loses the output sstable which it didn't complete, of up to about 1 GB. It
// also didn't release sstables which have keys that it didn't reach, such as a
// flushed memtable, so the pages which it evicted from these are back, but
// aren't counted until the next pass reads them.
//
// A pass which started when the cache wasn't over its limit evicts nothing,
// and didn't count the pages' ages. So if the cache is now over its limit, it
// also stops.
//
// The pass which follows a stopped one doesn't stop: if no pass read all the
// pages, the sstables which have keys from the whole token range would never be
// released. A pass also doesn't stop when it is almost done. In both cases it
// goes on with the cutoffs which it has, and if the cache is then over its
// limit, another pass starts.
uint64_t object_storage_page_cache_table::evictable_bytes_left(const eviction_pass& pass) {
    // A bucket starts at the age of its youngest pages.
    auto older = [&] (const std::vector<uint64_t>& buckets, db_clock::time_point cutoff) {
        uint64_t bytes = 0;
        for (size_t i = buckets.size(); i-- > 0 && pass.left.counted_at - std::chrono::milliseconds(age_bucket_start(i)) < cutoff;) {
            bytes += buckets[i];
        }
        return bytes;
    };
    return older(pass.left.never_hit_buckets, pass.never_hit_cutoff) + older(pass.left.buckets, pass.hit_cutoff);
}

void object_storage_page_cache_table::advance_pass(eviction_pass& pass, uint64_t size, std::optional<db_clock::time_point> last_hit,
        db_clock::time_point cached_at) {
    static constexpr uint64_t choices_per_pass = 256;
    if (pass.until_choice <= size) {
        pass.until_choice = _bytes / choices_per_pass;
        auto to_free = _bytes - std::min(_bytes, eviction_target());
        if (to_free) {
            auto to_keep = pass.left_bytes - std::min(pass.left_bytes, to_free);
            if (pass.evicts && (pass.left_bytes >= _bytes / 2 || to_keep >= pass.left_bytes * pass.planned_to_keep / 2
                    || evictable_bytes_left(pass) >= to_free)) {
                choose_cutoffs(pass);
            } else if (pass.may_stop && over_limit() && pass.left_bytes > _bytes / 8) {
                pass.stopped = true;
                throw compaction::compaction_stopped_exception(SYSTEM_CACHE, PAGECACHE,
                        fmt::format("the cache needs to evict {} bytes, and only {} bytes are left to read", to_free, pass.left_bytes));
            }
        }
    } else {
        pass.until_choice -= size;
    }
    pass.left_bytes -= std::min(pass.left_bytes, size);
    if (last_hit) {
        add_to_histogram(pass.left, last_hit, -int64_t(size));
    } else {
        add_never_hit_to_histogram(pass.left, cached_at, -int64_t(size));
    }
}

bool object_storage_page_cache_table::should_evict(const eviction_pass& pass, std::optional<db_clock::time_point> last_hit,
        db_clock::time_point cached_at) const {
    // The limit may change during the pass - with the configured size, or
    // with the local disk's free space.
    if (!pass.evicts || _bytes <= eviction_target()) {
        return false;
    }
    return last_hit ? *last_hit < pass.hit_cutoff : cached_at < pass.never_hit_cutoff;
}

// Compacts all of this shard's pagecache sstables - and, if
// _evicts_by_compaction, also evicts pages: the compaction doesn't write
// them to its output (see evicting_reader).
//
// Evicting a page this way needs no tombstone: if another sstable has an older
// copy of the page, which the compaction doesn't read, the page stays in the
// cache, which is harmless, because a page never changes. So unlike the
// hand's evictions, which take another compaction to free disk space, the
// compaction frees the space of the evicted pages as it goes: once it has
// read whole sstables of about 1 GB, it releases them (see
// compaction_descriptor::filter).
//
// Such a compaction rewrites the pages which it keeps, so to rewrite each page
// fewer times, it evicts more pages than the hand does at a time: the cache
// shrinks to eviction_target(), and then grows to its limit, before the
// next compaction.
future<> object_storage_page_cache_table::compact_pages() {
    auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE);
    if (_evicts_by_compaction) {
        auto started = std::chrono::steady_clock::now();
        // The pass which follows an incomplete one evicts pages also if the
        // cache doesn't seem to be over its limit: recount_cache() doesn't
        // count the pages which the incomplete pass left without rows.
        const bool after_incomplete = std::exchange(_pass_incomplete, false);
        bool completed = false;
        auto pass_done = defer([this, after_incomplete, &completed] () noexcept {
            if (!completed) {
                _pass_incomplete = after_incomplete
                        || (_eviction_pass && (_eviction_pass->stopped || _eviction_pass->evicted.pages));
            }
            _counts_added.reset();
            _eviction_pass.reset();
        });
        // Set before the count and the flush, so that the pass drops the pages
        // of an sstable which is evicted from now on.
        _eviction_pass.emplace(eviction_pass{
            .evicts = over_limit() || after_incomplete,
            .overflowed = _stats.overflow_unwritten_pages != _overflow_unwritten_at_pass_start,
            .may_stop = !after_incomplete,
        });
        _overflow_unwritten_at_pass_start = _stats.overflow_unwritten_pages;
        auto& pass = *_eviction_pass;
        // If the previous pass couldn't write the rows of some pages, its count
        // is right, but recount_cache() would miss these pages. The ages which
        // that pass counted may be old, so this pass may stop, but then the
        // next one counts them again.
        if (pass.evicts && (!_rows_missing || after_incomplete)) {
            // The previous pass counted the ages of the pages, but many may
            // have been hit since - or most of them, if the cache was filled
            // by a scan before that pass, and was then read for hours before
            // its limit was lowered. So count the ages again, to evict the
            // oldest pages. It reads pagecache_hits, whose rows are much
            // smaller than the pages, which the pass reads and writes, and one
            // page of each cached component.
            co_await recount_cache();
            if (_stopping) {
                co_return;
            }
            // The count may be a little lower than the one which started the
            // pass - for example, if pages were cached again, and counted
            // twice. The pass still evicts, to eviction_target(): the cache
            // would be over its limit again in a moment, and a pass which
            // doesn't evict rewrites all of the cache for nothing.
            pass.evicts = _bytes > eviction_target() || after_incomplete;
            pass.corrects_count = pass.evicts;
        }
        const bool started_over_limit = pass.evicts;
        pass.started_ts = next_timestamp();
        pass.being_written = get_writes_in_progress();
        pass.never_hit_bytes_added = _never_hit_bytes_added;
        pass.ages = age_histogram{.counted_at = db_clock::now(), .buckets = std::vector<uint64_t>(age_buckets),
                .never_hit_buckets = std::vector<uint64_t>(age_buckets)};
        // The pages cached from now on are added to the pass's count. Those
        // cached before the memtable is sealed below are also read by the
        // pass, so they are counted twice, until the next pass.
        _counts_added.emplace();
        // The compaction reads only sstables.
        _pages_evicted = true;
        co_await flush_evictions();
        // A hit of a page is recorded again after a pass starts. If the
        // filter can't be allocated, it stays empty, and the hits are
        // recorded every time.
        try {
            co_await reset_hit_filter();
        } catch (...) {
            pclogger.warn("Failed to allocate the filter of the pages hit in a pass of the object storage page cache, "
                    "which records every hit until the next pass: {}", std::current_exception());
        }
        if (_stopping) {
            co_return;
        }
        count_pages_left(pass);
        auto disk_before = disk_space_by_run(table).first;
        // It frees disk space, so it doesn't wait for the maintenance slot,
        // which a user's major compaction may hold for hours. The cache runs
        // only one such compaction at a time.
        co_await table.compact_all_sstables(tasks::make_empty_task_info(), replica::table::do_flush::no, false, {
            .postpone = compaction::postpone_smaller_compactions::no,
            .take_slot = compaction::take_maintenance_slot::no,
            .filter = [this, &pass] (mutation_reader reader) {
                return make_mutation_reader<evicting_reader>(*this, pass, std::move(reader));
            },
        });
        if (_stopping) {
            co_return;
        }
        if (pass.stopped) {
            // See advance_pass().
            pclogger.info("Stopped compacting the object storage page cache's sstables, from {} to {} bytes, after evicting {} pages, of {} bytes, "
                    "in {:.1f} seconds: the cache holds {} bytes of pages, and its limit is now {}, so it needs to evict more pages than were left",
                    disk_before, disk_space_by_run(table).first, pass.evicted.pages, pass.evicted.bytes,
                    std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count(), _bytes, limit());
            co_return;
        }
        if (!pass.finished && !table.get_sstables()->empty()) {
            // The compaction was stopped by a user, or didn't start, as when
            // the compaction manager is disabled - rather than because there
            // is nothing to compact.
            throw std::runtime_error("the compaction didn't complete");
        }
        auto [disk, runs] = disk_space_by_run(table);
        if (pass.written_bytes && !runs.empty()) {
            // The pages take at least their own size.
            _disk_overhead = std::max(1.0, double(std::ranges::max(runs | std::views::values)) / pass.written_bytes);
        }
        replace_counts(std::move(pass.kept));
        _rows_missing = pass.rows_missing;
        completed = true;
        _ages = std::move(pass.ages);
        _never_hit_bytes_added_at_ages = pass.never_hit_bytes_added;
        if (started_over_limit) {
            _insufficient_passes = over_limit() ? _insufficient_passes + 1 : 0;
        }
        pclogger.info("Compacted the object storage page cache's sstables from {} to {} bytes, and evicted {} pages, of {} bytes, in {:.1f} seconds: "
                "the cache holds {} bytes of pages", disk_before, disk, pass.evicted.pages, pass.evicted.bytes,
                std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count(), _bytes);
        co_return;
    }
    // Flush pagecache, also if no pages were evicted since it was last
    // flushed: the compaction must compact the deletions in its memtable
    // with the pages which they delete, and its output must hold the pages
    // in it, which the cache counts.
    _pages_evicted = true;
    co_await flush_evictions();
    if (_stopping) {
        co_return;
    }
    auto counted = _bytes;
    // These compactions may run often, and merge many sstables: unlike a
    // user's major compaction, they shouldn't postpone the regular
    // compactions of the user's tables which merge fewer sstables.
    co_await table.compact_all_sstables(tasks::make_empty_task_info(), replica::table::do_flush::no, false,
            {.postpone = compaction::postpone_smaller_compactions::no});
    auto [disk, runs] = disk_space_by_run(table);
    if (counted && !runs.empty()) {
        // The pages take at least their own size.
        _disk_overhead = std::max(1.0, double(std::ranges::max(runs | std::views::values)) / counted);
    }
}

uint64_t object_storage_page_cache_table::eviction_target() const noexcept {
    // A little less than the limit, so that the cache doesn't need to evict
    // again for every new page. Without a limit - as over_limit() decides -
    // nothing is evicted.
    if (!(_size_known || _disk_limit) || !limit()) {
        return std::numeric_limits<uint64_t>::max();
    }
    if (_evicts_by_compaction) {
        // See compact_pages(). With each pass, the cache's size goes from its
        // limit to this, so each page evicted costs writing about 6 pages
        // which are kept. A lower target would rewrite fewer pages per page
        // evicted, but it evicts pages which are still read, which then miss,
        // are cached again, and need to be evicted again (see "Eviction by
        // compaction" in docs/dev/object_storage_page_cache.md).
        return limit() / 20 * 17;
    }
    return limit() / 10 * 9;
}

future<> object_storage_page_cache_table::evict_if_needed() {
    if (!over_limit() || _evicts_by_compaction) {
        // If pages are evicted by compaction, maybe_compact_pages() starts it.
        co_return;
    }
    auto count_lock = co_await get_shared_lock(_count_lock);
    co_await sweep();
}

// Evicting the least recently hit pages: a hand moves over this shard's
// pages, in the order of their keys, and evicts the pages which were never
// hit since they were cached, and those which were last hit before a cutoff
// time - until the cache is small enough. When the hand starts a pass, it
// chooses the cutoff from a histogram of how long ago the cache's pages
// were last hit, so that these pages add up to at least a quarter of the
// cache (eviction_cutoff()) - first the pages which were never hit. So the
// pages are evicted in the order of their last hits - up to the precision
// of the hit times and of the histogram - not in the order of their keys,
// which only decides between pages hit at about the same time. Choosing a
// quarter of the cache, rather than only the bytes which need to be
// evicted now, lets one pass, with one cutoff, serve several evictions:
// the hand keeps its position, and its cutoff, between them. It also keeps
// evicting pages which were hit long ago, under a steady stream of misses,
// whose new pages alone would always be enough. But while pages which were
// never hit are cached faster than the hand evicts them, so that some
// aren't cached (see do_put_page()), a pass evicts only them, if they are
// enough: evicting the pages which were hit wouldn't help.
//
// The hand builds the histogram for its next pass, and recounts the bytes
// in the cache, from the pages which it passes on this pass and keeps - so
// the cache is scanned only once per pass.
future<> object_storage_page_cache_table::sweep() {
    // The hand reads the rows of pagecache_hits in batches of its own, with
    // LIMIT, rather than with the automatic paging of query_internal(),
    // because it needs to know how far it fetched. That paging fetches a
    // page of rows, and passes them to the hand one by one, without saying
    // where the page ends - and a page cached during the pass after the
    // hand's position, but within the rows which were already fetched, is
    // never seen by the hand on this pass, so it must be counted when it is
    // cached (see _pass_bytes). Only the end of the batch tells which pages
    // those are. (query_processor's interface which returns a page at a
    // time is private to it - and when the hand stops in the middle of a
    // batch, it must continue from its position anyway, with new queries.)
    //
    // A batch has as many rows as a page of the internal paging: a row of
    // pagecache_hits is small, so a batch takes some tens of KiB of memory;
    // each query has a fixed cost, so smaller batches would need more
    // queries for each pass; and larger batches would hold rows longer
    // before the hand visits them, so their hits would be staler.
    constexpr int32_t batch_rows = cql3::query_processor::default_internal_page_size;
    // next_partitions continues after the token of the hand's partition, so
    // if two of the shard's sstables had partitions with the same token, the
    // hand would skip the second, and never evict its pages - they would be
    // evicted only with their sstable. The token has 48 bits of hash, so
    // with N sstables on a shard, the chance of this is about N^2 / 2^49:
    // negligible.
    static const auto rest_of_partition = fmt::format("SELECT component, offset, size, last_hit FROM {}.{} "
            "WHERE shard = ? AND sstable = ? AND (component, offset) > (?, ?) LIMIT ?", SYSTEM_CACHE, PAGECACHE_HITS);
    static const auto next_partitions = fmt::format("SELECT shard, sstable, component, offset, size, last_hit FROM {}.{} "
            "WHERE token(shard, sstable) > token(?, ?) AND token(shard, sstable) <= ? LIMIT ?", SYSTEM_CACHE, PAGECACHE_HITS);
    static const auto all_partitions = fmt::format("SELECT shard, sstable, component, offset, size, last_hit FROM {}.{} "
            "WHERE token(shard, sstable) >= ? AND token(shard, sstable) <= ? LIMIT ?", SYSTEM_CACHE, PAGECACHE_HITS);
    auto range = this_shard_token_range();
    auto first = range.start()->value().raw();
    auto last = range.end()->value().raw();

    // Fetches the next batch of rows after the hand: the rest of the
    // partition in which it is, and the following partitions.
    auto fetch = [&] () -> future<> {
        api::timestamp_type fetched_before;
        auto add = [&] (const cql3::untyped_result_set& rs, std::optional<std::pair<int16_t, utils::UUID>> partition) {
            for (const auto& row : rs) {
                _batch.push_back(hits_row{
                    .key = hand_position{
                        partition ? partition->first : row.get_as<int16_t>("shard"),
                        partition ? partition->second : row.get_as<utils::UUID>("sstable"),
                        row.get_as<sstring>("component"), row.get_as<int64_t>("offset")},
                    .size = row.get_or<int32_t>("size", 0),
                    .last_hit = row.get_opt<db_clock::time_point>("last_hit"),
                    .fetched_before = fetched_before,
                });
            }
        };
        auto query = [&] (const sstring& q, query_data_params values) -> future<::shared_ptr<cql3::untyped_result_set>> {
            // Before the writes of rows with a size which the query may not
            // see (see _hits_writes_in_flight).
            fetched_before = next_timestamp();
            if (!_hits_writes_in_flight.empty()) {
                fetched_before = std::min(fetched_before, *_hits_writes_in_flight.begin());
            }
            auto rs = co_await _qp.execute_internal(q, std::move(values), cql3::query_processor::cache_internal::yes);
            // Lets tests cache pages after a query read the rows, but before
            // they are in the batch.
            co_await utils::get_local_injector().inject("object_storage_page_cache_fetching",
                    utils::wait_for_message(std::chrono::minutes(5)), false);
            co_return rs;
        };
        if (!_hand) {
            add(*co_await query(all_partitions, {first, last, batch_rows}), std::nullopt);
            co_return;
        }
        auto hand = *_hand;
        add(*co_await query(rest_of_partition, {hand.shard, hand.sstable, hand.component, hand.offset, batch_rows}),
                std::pair(hand.shard, hand.sstable));
        if (_batch.size() < size_t(batch_rows)) {
            // Lets tests fail a fetch after its first query added rows.
            utils::get_local_injector().inject("object_storage_page_cache_fetch_error", [] {
                throw std::runtime_error("object_storage_page_cache_fetch_error: injected error");
            });
            add(*co_await query(next_partitions, {hand.shard, hand.sstable, last, int32_t(batch_rows - _batch.size())}),
                    std::nullopt);
        }
    };

    // Visits a page: evicts it if it wasn't hit since the cutoff, and stops
    // the hand when the cache is small enough.
    auto visit = [&] (const hits_row& row) -> future<stop_iteration> {
        // A long sweep also flushes pagecache_hits once in a while (see
        // flush_if_needed()).
        co_await flush_if_needed();
        _hand = row.key;
        if (_pages_being_put.contains(row.key)) {
            // The page is being cached (see _pages_being_put), so it isn't
            // evicted - and put_page() counts it when it is written, because
            // the hand has reached it. (If the page was already cached, and
            // put_page() fails before it writes the page's row - say, when it
            // times out waiting for memory - this pass doesn't count the page:
            // the count is lower than the cache's size by the page's size
            // until the next pass.)
        } else if (_sstables_being_copied.contains(row.key.sstable)) {
            // The page is being copied (see _sstables_being_copied), so it
            // isn't evicted. Its row was counted when it was copied only if
            // the hand had fetched beyond it (see count_written_page()), so
            // the hand counts it now.
            _pass_bytes += row.size;
            add_to_histogram(_pass_ages, row.last_hit, row.size);
        } else if (!row.size) {
            // The row of a page which the hand evicted, on an earlier pass -
            // whose deletion was flushed when this pass started (see
            // evict_page()). Unless a crash may have brought the page back,
            // which reconcile() didn't check yet. The row is deleted as it was
            // fetched: a read may have cached the page again since, writing
            // its row with its size - which put_page() counted - and that
            // row stays, even if its write was delayed - say, waiting for
            // memory - until after the fetch (see _hits_writes_in_flight).
            if (_reconciled) {
                co_await apply(hits_row_deletion(row.key.shard, row.key.sstable, row.key.component, row.key.offset,
                        row.fetched_before));
            }
        } else if (!row.last_hit || *row.last_hit < _cutoff) {
            _page_being_evicted = row.key;
            auto evict_done = defer([this] () noexcept { _page_being_evicted.reset(); });
            co_await evict_page(row.key.shard, row.key.sstable, row.key.component, row.key.offset, row.size);
            if (!row.last_hit) {
                _stats.never_hit_evictions++;
            }
        } else {
            _pass_bytes += row.size;
            add_to_histogram(_pass_ages, row.last_hit, row.size);
        }
        co_return stop_iteration(_bytes <= eviction_target() || _stopping);
    };

    // A pass usually evicts enough, because its cutoff was chosen for it.
    // But if pages are hit, or cached, during a pass - after the histogram
    // from which its cutoff was chosen - it may evict less. So if two passes
    // didn't evict enough, and the pages which were hit, as the last pass
    // counted them, are more than the cache keeps, the third pass evicts
    // pages regardless of their hits - to keep the cache within its limit
    // even if all of its pages are hit all the time. But if they aren't, it
    // is pages which were never hit that kept the cache over its limit:
    // they were cached faster than the hand evicted them, as by a scan
    // without BYPASS CACHE. Evicting the pages which were hit wouldn't help -
    // more such pages would take their place - so the third pass chooses
    // its cutoff like the others, and evicts the pages which were never hit
    // first. (Meanwhile, do_put_page() doesn't cache such pages while the
    // cache is far over its limit.)
    for (int passes = 0; _bytes > eviction_target() && !_stopping && passes < 3;) {
        if (!_hand) {
            // The deletions of the pages which the hand evicted are flushed
            // before it deletes their rows, on this pass (see evict_page()).
            co_await flush_evictions();
            // A hit of a page on this pass is recorded again. If the filter
            // can't be allocated, it stays empty, and the hits are recorded
            // every time: the pass still evicts pages, which may be needed
            // to free disk space.
            try {
                co_await reset_hit_filter();
            } catch (...) {
                pclogger.warn("Failed to allocate the filter of the pages hit in a pass of the object storage page cache, "
                        "which records every hit until the next pass: {}", std::current_exception());
            }
            ++passes;
            // Lets tests hit pages after the histogram, from which this
            // pass's cutoff is chosen, was built.
            co_await utils::get_local_injector().inject("object_storage_page_cache_pass_start",
                    utils::wait_for_message(std::chrono::minutes(5)), false);
            ++_pass;
            _pass_bytes = 0;
            _pass_ages = age_histogram{.counted_at = db_clock::now(), .buckets = std::vector<uint64_t>(age_buckets)};
            _window.clear();
            auto target = eviction_target();
            auto excess = _bytes - std::min(_bytes, target);
            // The pages cached without a hit since the histogram was built,
            // which it doesn't have.
            auto added_never_hit = _never_hit_bytes_added - _never_hit_bytes_added_at_ages;
            bool overflowed = _stats.overflow_unwritten_pages != _overflow_unwritten_at_pass_start;
            _overflow_unwritten_at_pass_start = _stats.overflow_unwritten_pages;
            if (passes == 3 && hit_bytes(_ages) > target) {
                _cutoff = db_clock::time_point::max();
            } else if (overflowed && _ages.never_hit + added_never_hit >= excess) {
                // Pages which were never hit were cached faster than the hand
                // evicted them, so that some weren't cached (see
                // do_put_page()) - say, by a scan. Evicting the pages which
                // were hit too, to free a quarter of the cache, wouldn't
                // help: more pages which were never hit would take their
                // place. So while these pages are enough, the pass evicts
                // only them.
                _cutoff = db_clock::time_point::min();
            } else {
                // Any cutoff evicts the pages which were cached since the
                // histogram was built, unless they were hit since.
                auto to_free = std::max(excess, _bytes / 4);
                _cutoff = eviction_cutoff(_ages, to_free - std::min(to_free, added_never_hit));
            }
            set_keeps_hits_since();
        }
        bool stopped = false;
        bool pass_done = false;
        while (!stopped) {
            if (_batch.empty()) {
                // The pages cached within the previous batch, after the
                // hand, are now behind it.
                _evicted_in_batch.clear();
                _window.clear();
                _fetching = true;
                {
                    auto fetch_done = defer([this] () noexcept {
                        _fetching = false;
                        _written_during_fetch.clear();
                    });
                    try {
                        co_await fetch();
                        _fetching = false;
                        count_pages_written_during_fetch();
                    } catch (...) {
                        // The batch may have rows - of the fetch's first
                        // query, or all of them - without the pages cached
                        // during the fetch among them, which are then
                        // forgotten. So the hand drops the batch, which stops
                        // counting the pages counted within it, and fetches
                        // it again when it continues.
                        drop_batch();
                        throw;
                    }
                }
                // Lets tests cache pages within the hand's batch.
                co_await utils::get_local_injector().inject("object_storage_page_cache_batch_fetched",
                        utils::wait_for_message(std::chrono::minutes(5)), false);
                if (_batch.empty()) {
                    pass_done = true;
                    break;
                }
            }
            auto row = std::move(_batch.front());
            _batch.pop_front();
            if (_evicted_in_batch.contains(row.key.sstable)) {
                // The page was evicted with its sstable.
                _hand = std::move(row.key);
                continue;
            }
            stopped = bool(co_await visit(row));
        }
        if (stopped) {
            // The cache is small enough. Drop the rest of the batch, which the
            // hand fetches again when it continues - with their latest hits.
            drop_batch();
        } else if (pass_done) {
            // The hand reached the end of this shard's cache: it passed all
            // of its pages, except those cached during the pass where the
            // hand doesn't see them, which _pass_bytes counts too - so
            // _pass_bytes recounts the bytes in the cache, without another
            // scan of it. (A page which was cached again, while it was
            // cached, may be counted twice - until the next pass.)
            _bytes = _pass_bytes;
            ++_completed_passes;
            // The histogram of the pages which the hand kept on this pass
            // chooses the cutoff of the next one.
            _ages = std::move(_pass_ages);
            _never_hit_bytes_added_at_ages = _never_hit_bytes_added;
            _pass_ages = age_histogram{};
            _window.clear();
            // Start a new pass.
            _hand.reset();
        }
    }
}

// Evicting a page deletes it, and then only the size of its row in
// pagecache_hits: the row stays, without a size, and is deleted when the hand
// next reaches it, on its next pass. If the row were deleted with the page, a
// flush of pagecache_hits could persist its deletion while the page's
// deletion is still in pagecache's memtable - and a crash then would leave
// the page without its row, which reconcile() doesn't find: it reads only
// the pages written since the rows were last flushed, and the page's write
// may be much older (see flush_if_needed()). So the row is deleted only on
// the hand's next pass, which first flushes pagecache (see
// flush_evictions()). A crash which loses the page's deletion, but not the
// size's, brings back the page with a row without a size, which reconcile()
// finds: it reads the sizes deleted since the evictions were last flushed.
// Until reconcile() did, the hand deletes no row without a size.
future<> object_storage_page_cache_table::evict_page(int16_t shard, utils::UUID sstable, const sstring& component, int64_t offset, int32_t size) {
    _pages_evicted = true;
    co_await apply(page_deletion(shard, sstable, component, offset));
    co_await utils::get_local_injector().inject("object_storage_page_cache_evict_page_between_deletions",
            utils::wait_for_message(std::chrono::minutes(5)), false);
    co_await apply(size_deletion(shard, sstable, component, offset));
    _bytes -= std::min(_bytes, uint64_t(size));
    _stats.capacity_evictions++;
    if (auto it = _sstables_being_evicted.find(sstable); it != _sstables_being_evicted.end() && shard == this_shard()) {
        it->second.emplace(component, offset);
    }
}

} // namespace db
