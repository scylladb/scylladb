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
#include <functional>
#include <map>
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
#include "utils/on_internal_error.hh"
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
            // The table is small, so its space amplification costs little disk
            // space, and it is read mostly by eviction passes, and counts of
            // the cache's bytes, which read all of a shard's rows - so its
            // space amplification costs only the reading of the garbage in
            // each of them. Reducing it would cost compaction, which reads the
            // garbage too, and writes the live rows again - and much of the
            // table changes in each pass, so compacting more, to read less,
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

// A mutation which deletes the rows of a component of an sstable in
// pagecache_hits which were written until the given timestamp.
static mutation hits_component_deletion(int16_t shard, utils::UUID sstable, int8_t component, api::timestamp_type ts) {
    auto s = object_storage_page_cache_table::hits_schema();
    mutation m(s, cache_partition_key(*s, shard, sstable));
    m.partition().apply_delete(*s, clustering_key_prefix::from_exploded(*s, {data_value(component).serialize_nonnull()}),
            tombstone(ts, gc_clock::now()));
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
            default_setting(cluster_config_registry::option_name::object_storage_page_cache_hit_filter_size_in_kb))
{
    _measures_disk = true;
    _disk_fraction = cluster_config_registry::to_floating_point(*cluster_config_registry::find(
            cluster_config_registry::option_name::object_storage_page_cache_disk_fraction), std::nullopt);
    _size_known = false;
    _disk_fraction_known = false;
}

object_storage_page_cache_table::object_storage_page_cache_table(replica::database& db, cql3::query_processor& qp,
        uint64_t size_in_mb, uint64_t hit_filter_size_in_kb)
    : _db(db)
    , _qp(qp)
    , _size_in_mb(size_in_mb)
    , _disk_fraction(0)
    , _size_known(true)
    , _disk_fraction_known(true)
    , _measures_disk(false)
    , _space_amplification_limit(cluster_config_registry::to_floating_point(*cluster_config_registry::find(
            cluster_config_registry::option_name::object_storage_page_cache_space_amplification_limit), std::nullopt))
    , _eviction_target(cluster_config_registry::to_floating_point(*cluster_config_registry::find(
            cluster_config_registry::option_name::object_storage_page_cache_eviction_target), std::nullopt))
    , _hit_filter_size_in_kb(hit_filter_size_in_kb)
    // A query of get_page_hits() returns at most a few hundred small rows, so
    // this is enough for hundreds of concurrent queries.
    , _page_hits_result_memory(std::make_unique<query::result_memory_limiter>(16 * 1024 * 1024))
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
    auto to_unsigned = [] (const cluster_config_registry::option& opt, const std::optional<sstring>& value) {
        return uint64_t(cluster_config_registry::to_integer(opt, value));
    };
    // The manager delivers the values of the options which are the cache's
    // settings when it starts - or no value, if they aren't set, for their
    // defaults - and then whenever they change. Shard 0 sets them on every
    // shard, and then logs them, once.
    if (this_shard_id() == 0) {
        _size_in_mb_registration = register_setting(cluster_config_registry::option_name::object_storage_page_cache_size_in_mb,
                to_unsigned, &object_storage_page_cache_table::set_size_in_mb);
        _disk_fraction_registration = register_setting(cluster_config_registry::option_name::object_storage_page_cache_disk_fraction,
                cluster_config_registry::to_floating_point, &object_storage_page_cache_table::set_disk_fraction);
        _hit_filter_size_in_kb_registration = register_setting(cluster_config_registry::option_name::object_storage_page_cache_hit_filter_size_in_kb,
                to_unsigned, &object_storage_page_cache_table::set_hit_filter_size_in_kb);
        _space_amplification_limit_registration = register_setting(cluster_config_registry::option_name::object_storage_page_cache_space_amplification_limit,
                cluster_config_registry::to_floating_point, &object_storage_page_cache_table::set_space_amplification_limit);
        _eviction_target_registration = register_setting(cluster_config_registry::option_name::object_storage_page_cache_eviction_target,
                cluster_config_registry::to_floating_point, &object_storage_page_cache_table::set_eviction_target);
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
    for (auto* registration : {&_size_in_mb_registration, &_disk_fraction_registration, &_hit_filter_size_in_kb_registration,
            &_space_amplification_limit_registration, &_eviction_target_registration}) {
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

size_t object_storage_page_cache_table::page_being_put_hash::operator()(const page_being_put& k) const noexcept {
    return utils::hash_combine(std::hash<utils::UUID>()(k.sstable),
            utils::hash_combine(std::hash<int8_t>()(k.component), std::hash<int64_t>()(k.offset)));
}

// The cache writes its tables by applying mutations to them directly,
// not with internal CQL statements: a statement adds the cost of its
// execution, and of the coordinator's write path - in a benchmark, writing
// directly cut a write's instructions by a third - and the cache writes
// often: a page for each page which a read misses, a hit for each page
// which is hit (at most once in each eviction pass), and a deletion of the
// row of each evicted page. The mutations are of this shard's partitions (or of
// shards which no longer exist, which are stored on the last shard - see
// this_shard_token_range()), so they are applied on this shard.
future<> object_storage_page_cache_table::apply(mutation m, db::timeout_clock::time_point timeout) {
    auto s = m.schema();
    co_await _db.apply(std::move(s), freeze(m), {}, db::commitlog_force_sync::no, timeout);
}

future<> object_storage_page_cache_table::set_size_in_mb(uint64_t size_in_mb) {
    co_await _db.container().invoke_on_all([size_in_mb] (replica::database& db) {
        auto* cache = db.get_object_storage_page_cache();
        return cache ? cache->set_local_size_in_mb(size_in_mb) : make_ready_future<>();
    });
}

future<> object_storage_page_cache_table::set_local_size_in_mb(uint64_t size_in_mb) {
    _size_in_mb = size_in_mb;
    _size_known = true;
    _eviction_needed.signal();
    return resize_hit_filter();
}

future<> object_storage_page_cache_table::set_hit_filter_size_in_kb(uint64_t hit_filter_size_in_kb) {
    co_await _db.container().invoke_on_all([hit_filter_size_in_kb] (replica::database& db) {
        auto* cache = db.get_object_storage_page_cache();
        if (!cache) {
            return make_ready_future<>();
        }
        cache->_hit_filter_size_in_kb = hit_filter_size_in_kb;
        return cache->resize_hit_filter();
    });
}

future<> object_storage_page_cache_table::set_disk_fraction(double disk_fraction) {
    co_await _db.container().invoke_on_all([disk_fraction] (replica::database& db) {
        auto* cache = db.get_object_storage_page_cache();
        return cache ? cache->set_local_disk_fraction(disk_fraction) : make_ready_future<>();
    });
}

future<> object_storage_page_cache_table::set_local_disk_fraction(double disk_fraction) {
    _disk_fraction = disk_fraction;
    _disk_fraction_known = true;
    _eviction_needed.signal();
    return resize_hit_filter();
}

future<> object_storage_page_cache_table::set_space_amplification_limit(double space_amplification_limit) {
    co_await _db.container().invoke_on_all([space_amplification_limit] (replica::database& db) {
        if (auto* cache = db.get_object_storage_page_cache()) {
            cache->_space_amplification_limit = space_amplification_limit;
        }
    });
}

future<> object_storage_page_cache_table::set_eviction_target(double eviction_target) {
    // The next eviction pass shrinks the cache to the new target.
    co_await _db.container().invoke_on_all([eviction_target] (replica::database& db) {
        if (auto* cache = db.get_object_storage_page_cache()) {
            cache->_eviction_target = eviction_target;
        }
    });
}

uint64_t object_storage_page_cache_table::configured_disk_limit() const noexcept {
    uint64_t node_limit = 0;
    auto lower_to = [&node_limit] (uint64_t l) {
        if (l && (!node_limit || l < node_limit)) {
            node_limit = l;
        }
    };
    if (_size_known) {
        lower_to(_size_in_mb * 1024 * 1024);
    }
    // The disk's capacity is 0 until the disk space monitor tells it, so
    // until then, the fraction sets no limit.
    if (_disk_fraction_known) {
        lower_to(uint64_t(_disk_fraction * _disk_capacity));
    }
    // At least 1: 0 means no limit.
    return node_limit ? std::max<uint64_t>(node_limit / this_smp_shard_count(), 1) : 0;
}

uint64_t object_storage_page_cache_table::disk_limit() const noexcept {
    // A limit because the disk is almost full applies even before the
    // configured limits are known.
    auto configured = configured_disk_limit();
    if (_disk_limit && (!configured || *_disk_limit < configured)) {
        return *_disk_limit;
    }
    return configured;
}

// The disk space of this shard's sstables of one of the cache's tables -
// including those which were compacted, but are still being deleted.
static uint64_t table_disk_usage(const replica::database& db, std::string_view name) noexcept {
    if (!db.has_schema(object_storage_page_cache_table::SYSTEM_CACHE, name)) {
        return 0;
    }
    return db.find_column_family(object_storage_page_cache_table::SYSTEM_CACHE, name).total_disk_space_used().on_disk;
}

uint64_t object_storage_page_cache_table::disk_usage() const noexcept {
    if (!_measures_disk) {
        return 0;
    }
    return table_disk_usage(_db, PAGECACHE) + table_disk_usage(_db, PAGECACHE_HITS);
}

double object_storage_page_cache_table::disk_per_page_byte() const noexcept {
    if (!_measures_disk) {
        return 1;
    }
    // pagecache_hits isn't compacted with pagecache, so its disk space is
    // taken as it is - with the rows which it holds for nothing, which its
    // own compactions free.
    return _disk_overhead + (_bytes ? double(table_disk_usage(_db, PAGECACHE_HITS)) / _bytes : 0);
}

uint64_t object_storage_page_cache_table::limit() const noexcept {
    auto disk = disk_limit();
    // At least 1: 0 means no limit.
    return disk ? std::max<uint64_t>(disk / disk_per_page_byte(), 1) : 0;
}

// The cache limits the disk space of its tables, which, besides its pages, has
// their rows in both tables, and the space of evicted pages until compaction
// frees it - so the space of its pages alone may be much less than the limit.
// But it limits what it measures: the sstables, without the pages which are
// still in memtables, so it also limits the bytes of its pages, to what they
// take on disk without evicted pages (see limit()), which it counts as they
// are cached. An eviction pass compacts all of pagecache, which frees the
// space of evicted pages, and evicts pages down to eviction_target() - so
// that the cache's tables take eviction_target of their limit once it ends.
bool object_storage_page_cache_table::over_limit() const noexcept {
    auto disk = disk_limit();
    return disk && (_bytes > limit() || disk_usage() > disk);
}

bool object_storage_page_cache_table::waits_before_pass() const noexcept {
    return lowres_clock::now() < _next_pass_after && disk_limit() >= _limit_left_over;
}

bool object_storage_page_cache_table::far_over_limit() const noexcept {
    auto disk = disk_limit();
    if (!disk) {
        return false;
    }
    auto far_over = [] (uint64_t used, uint64_t limit) {
        return used > limit + limit / 10;
    };
    return far_over(_bytes, limit()) || far_over(disk_usage(), disk);
}

void object_storage_page_cache_table::plug_disk_space_monitor(utils::disk_space_monitor& dsm) {
    _disk_space_listener = dsm.listen([this] (const utils::disk_space_monitor& dsm) -> future<> {
        // drain() disconnects the listener, and waits for this.
        auto operation = _operations.try_hold();
        if (!operation) {
            co_return;
        }
        co_await _db.container().invoke_on_all([space = dsm.space()] (replica::database& db) {
            auto* cache = db.get_object_storage_page_cache();
            return cache ? cache->apply_disk_space(space) : make_ready_future<>();
        });
    });
}

// The cache is usually the largest user of the local disk of a node whose data
// is in object storage, and it may take about
// object_storage_page_cache_space_amplification_limit times its size on disk,
// and more for short periods (see maybe_compact_pages()). If it is configured
// too large for the disk, or the disk is shared with other data, the disk may
// reach critical_disk_utilization_level - at which the node rejects user
// writes, and stops all compaction - and then the cache can neither evict
// pages nor free the space of the pages of deleted sstables, which both take a
// compaction. So the cache acts before that, when the disk's utilization is
// within disk_full_margin of that level: it stops adding pages, and lowers its
// limit below the disk space which its tables take - by its share of the space
// used beyond that point - so that it evicts pages, in a compaction which
// frees their space. But the compaction frees it only as it goes, and the
// deletions of sstables only when they are flushed and compacted. So while the
// disk stays that full, the limit is lowered again from the space which the
// tables take - not from the lowered limit, which they may not have reached
// yet, or the cache would lower it by the same excess again, until it evicts
// all of its pages - and only after disk_limit_lowering_period, not on every
// poll of the disk. When the utilization falls disk_full_hysteresis lower, the
// cache adds pages again, up to the lowered limit; and when it falls as much
// lower again, the configured limit applies again. Before the cache's bytes
// are counted, when the node starts, it evicts nothing anyway, so it only
// stops adding pages, and lowers its limit after the count.
static constexpr float disk_full_margin = 0.05;
static constexpr float disk_full_hysteresis = 0.02;
// Tests shorten it.
static std::chrono::milliseconds disk_limit_lowering_period() {
    if (auto ms = utils::get_local_injector().inject_parameter<int64_t>("object_storage_page_cache_compaction_timing", "lowering_ms")) {
        return std::chrono::milliseconds(*ms);
    }
    return std::chrono::minutes(1);
}

future<> object_storage_page_cache_table::apply_disk_space(const std::filesystem::space_info& space) {
    if (!space.capacity) {
        return make_ready_future<>();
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
        if (_bytes_counted && (!_disk_limit || now >= _disk_limit_lowered_at + disk_limit_lowering_period())) {
            auto excess = uint64_t((utilization - full) * space.capacity) / this_smp_shard_count();
            // A cache which doesn't measure its disk space limits the bytes
            // of its pages (see _measures_disk).
            auto usage = _measures_disk ? disk_usage() : _bytes;
            // At least 1: a limit of 0 means no limit.
            auto lowered = std::max<uint64_t>(usage - std::min(usage, excess), 1);
            _disk_limit = std::min(lowered, _disk_limit.value_or(lowered));
            _disk_limit_lowered_at = now;
            _eviction_needed.signal();
        }
    } else if (utilization < full - disk_full_hysteresis) {
        bool was_full = std::exchange(_disk_full, false);
        if (utilization < full - 2 * disk_full_hysteresis && _disk_limit) {
            if (this_shard_id() == 0) {
                pclogger.info("The local disk is {:.1f}% full: the object storage page cache's configured limit applies again",
                        utilization * 100);
            }
            _disk_limit.reset();
        } else if (was_full && this_shard_id() == 0) {
            pclogger.info("The local disk is {:.1f}% full: the object storage page cache adds pages again{}",
                    utilization * 100, _disk_limit ? ", up to its lowered limit" : "");
        }
    }
    if (space.capacity == _disk_capacity) {
        return make_ready_future<>();
    }
    // The limit may be lower now.
    _disk_capacity = space.capacity;
    _eviction_needed.signal();
    return resize_hit_filter();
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
    // Whenever the cache is larger than its limit, it evicts to
    // _eviction_target of the limit (see eviction_target()) - so it holds
    // halfway between that and the limit on average.
    return uint64_t(limit() * (1 + _eviction_target) / 2);
}

void object_storage_page_cache_table::note_reference(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, uint64_t size) noexcept {
    auto key = estimator_key(estimator_group(sst), component, offset);
    if (!_miss_ratio_estimator.is_sampled(key)) {
        return;
    }
    // Only for a sampled page, since the limit depends on the disk space of
    // the cache's tables. An unlimited cache never misses a page which it
    // cached, at any size.
    if (auto cache_size = estimated_size()) {
        _miss_ratio_estimator.reference(key, size, estimator_time(db_clock::now()), cache_size);
    }
}

void object_storage_page_cache_table::note_copy(sstables::sstable_id sst, sstables::component_type component,
        uint64_t offset, uint64_t size, std::optional<db_clock::time_point> last_hit) noexcept {
    auto key = estimator_key(estimator_group(sst), component, offset);
    // Only for a sampled page, as in note_reference().
    if (!_miss_ratio_estimator.is_sampled(key)) {
        return;
    }
    if (auto cache_size = estimated_size()) {
        // A page which is cached as never hit is evicted first, as if it had
        // been hit before all the others - so it is placed before them. It
        // must still be placed: if it weren't, its first read would count
        // as a miss of every size, although the cache, unless it evicted the
        // page, hits it.
        auto time = last_hit ? estimator_time(*last_hit) : std::numeric_limits<int64_t>::min();
        _miss_ratio_estimator.insert(key, size, time, cache_size);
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
    auto component_code = encode_component(component);
    page_being_put key{this_shard(), sst.uuid(), component_code, int64_t(offset)};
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
        // Pages are cached faster than they are evicted - say, by a scan
        // which doesn't use BYPASS CACHE - so the cache grew far beyond its
        // limit. Caching more pages which were never hit would only make it
        // grow further. Not caching a page is harmless, and a page which
        // isn't cached now is cached when it is read again - once an
        // eviction pass catches up. (The count may also be too high, because
        // a page which is cached again, while it is cached, is counted twice
        // until the next eviction pass counts it once. But that is rare,
        // and its only harm is that a few pages aren't cached until then.)
        _stats.overflow_unwritten_pages++;
        co_return false;
    }
    // The hits row is written first: the count of the cache's bytes finds
    // pages only through their hits rows, so if the page's write fails, a
    // hits row without a page is counted harmlessly, while a page without a
    // hits row would stay uncounted until an eviction pass finds it. Not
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
    {
        auto m = hits_mutation(this_shard(), sst.uuid(), component_code, int64_t(offset),
                int32_t(data.size()), last_hit);
        // Lets tests pause the write after it took its timestamp, as when it
        // waits for memory.
        co_await utils::get_local_injector().inject("object_storage_page_cache_put_page_applying_hits",
                utils::wait_for_message(std::chrono::minutes(5)), false);
        co_await apply(std::move(m), timeout);
    }
    co_await utils::get_local_injector().inject("object_storage_page_cache_put_page_between_writes",
            utils::wait_for_message(std::chrono::minutes(5)), false);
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
    // A hits row without its page is counted like a page, until an eviction
    // pass, or recount_cache(), finds that it has no page and deletes it.
    count_cached_page(sst, component_code, offset, data.size(), last_hit);
    if (error) {
        std::rethrow_exception(std::move(error));
    }
    co_return true;
}

void object_storage_page_cache_table::count_cached_page(sstables::sstable_id sst, int8_t component_code, uint64_t offset,
        uint64_t size, std::optional<db_clock::time_point> last_hit) {
    // A page which was already cached is counted twice, until the bytes are
    // recounted.
    add_page_bytes(sst.uuid(), size, last_hit);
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
    sstables::component_type _component;
    int8_t _component_code;
    // Held in a unique_ptr, so that if the writer is destroyed before it is
    // closed, its sstables are deleted in the background.
    struct sstables_writers {
        direct_sstable_writer hits;
        direct_sstable_writer pages;
    };
    std::unique_ptr<sstables_writers> _writers;
    // Between adding the two sstables, the rows have no pages. So until the
    // writer is closed, the component is in _pages_being_put (see
    // whole_component).
    std::optional<page_being_put> _being_put;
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
        , _component(component)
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
            if (!_being_put) {
                page_being_put key{shard, _sst.uuid(), _component_code, whole_component};
                ++_cache._pages_being_put[key];
                _being_put = std::move(key);
            }
            co_await _writers->hits.start(cache_partition_key(*hits_schema(), shard, _sst.uuid()));
            co_await _writers->pages.start(page_partition_key(*schema(), shard, _sst.uuid(), _component_code));
        }
        auto size = data.size();
        co_await _writers->hits.push(hits_mutation(shard, _sst.uuid(), _component_code, int64_t(offset), int32_t(size), last_hit));
        co_await _writers->pages.push(page_mutation(shard, _sst.uuid(), _component_code, int64_t(offset),
                bytes(reinterpret_cast<const int8_t*>(data.get()), size)));
        _cache.note_copy(_sst, _component, offset, size, last_hit);
        _cache.count_cached_page(_sst, _component_code, offset, size, last_hit);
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
        // sstable fails: their rows are counted until they are found without
        // pages (see do_put_page()).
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
// tombstone deletes, as a query would.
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
    sstables::component_type _component;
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
        , _component(component)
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
            _cache.note_reference(_sst, _component, offset, data.size());
            // Most pages are read again after their hits were recorded in
            // this pass, which record_hits() would skip.
            if (!_cache.hit_in_pass(page_key{_sst.uuid(), _component, offset})) {
                co_await _cache.record_hits(_sst, _component, _component_code, {int64_t(offset)}, _permit ? _permit->timeout() : db::no_timeout);
            }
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
    sstables::component_type _component;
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
        , _component(component)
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
            _cache.note_reference(_sst, _component, p.offset, p.data.size());
            // Most pages are read again after their hits were recorded in
            // this pass, which record_hits() would skip.
            if (!_cache.hit_in_pass(page_key{_sst.uuid(), _component, p.offset})) {
                co_await _cache.record_hits(_sst, _component, _component_code, {int64_t(p.offset)}, _permit ? _permit->timeout() : db::no_timeout);
            }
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
            note_reference(sst, component, p.offset, p.data.size());
            offsets.push_back(int64_t(p.offset));
        }
        co_await record_hits(sst, component, component_code, std::move(offsets));
    }
    co_return pages;
}

// If the map has more than max_entries entries, merges pairs of them, each at
// the later time - so that the map takes bounded memory, and nothing which it
// counts is taken to be older than it is.
template <typename Time>
static void merge_if_too_many(std::map<Time, uint64_t>& counts, size_t max_entries) {
    if (counts.size() <= max_entries) {
        return;
    }
    std::map<Time, uint64_t> merged;
    for (auto it = counts.begin(); it != counts.end(); ++it) {
        auto count = it->second;
        if (auto next = std::next(it); next != counts.end()) {
            it = next;
            count += it->second;
        }
        merged.emplace_hint(merged.end(), it->first, count);
    }
    counts = std::move(merged);
}

// The hash of a page, for the estimates of how many distinct pages were hit.
static uint64_t hit_page_hash(utils::UUID sstable, int8_t component_code, int64_t offset) {
    std::array<uint64_t, 4> key{uint64_t(sstable.get_most_significant_bits()), uint64_t(sstable.get_least_significant_bits()),
            uint64_t(component_code), uint64_t(offset)};
    std::array<uint64_t, 2> h;
    utils::murmur_hash::hash3_x64_128(bytes_view(reinterpret_cast<const int8_t*>(key.data()), sizeof(key)), 0, h);
    return h[0];
}

future<> object_storage_page_cache_table::record_hits(sstables::sstable_id sst, sstables::component_type component,
        int8_t component_code, std::vector<int64_t> offsets, db::timeout_clock::time_point timeout) {
    auto operation = _operations.try_hold();
    if (!operation) {
        // The cache was drained (see drain()). Not recording a hit only
        // makes the choice of pages to evict less accurate.
        co_return;
    }
    // If an eviction pass evicts a page after it was read, recording its hit
    // leaves a row without a page and without a size, which the next pass
    // which reads the page's component deletes (see evicting_reader).
    auto now = db_clock::now();
    // All the pages are looked up in the filter before any of them is added
    // to it, so none of them seems to be in it because of the others.
    std::erase_if(offsets, [&] (int64_t offset) {
        return hit_in_pass(page_key{sst.uuid(), component, uint64_t(offset)});
    });
    if (offsets.empty()) {
        co_return;
    }
    auto minute = std::chrono::duration_cast<std::chrono::minutes>(now.time_since_epoch()).count();
    // Recording the hits is only for choosing which pages to evict, so a
    // failure to record them doesn't fail the read of the pages.
    try {
        co_await coroutine::parallel_for_each(offsets, [&] (int64_t offset) -> future<> {
            co_await apply(hits_mutation(this_shard(), sst.uuid(), component_code, offset, std::nullopt, now), timeout);
            _hits_since_ages[minute]++;
            merge_if_too_many(_hits_since_ages, max_hits_since_ages);
            auto hash = hit_page_hash(sst.uuid(), component_code, offset);
            _hit_pages_since_ages.offer_hashed(hash);
            _hit_pages_since_count.offer_hashed(hash);
        });
        // The pages are remembered as recorded only once their hits were
        // written, so hits which timed out, or failed, are recorded at the
        // pages' next hits.
        for (auto offset : offsets) {
            remember_hit(page_key{sst.uuid(), component, uint64_t(offset)});
        }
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
    // it are recorded every time. The pages take at most the disk space to
    // which the cache is limited - rather less, since their tables take more
    // - which, unlike limit(), changes only with the settings, and the
    // disk's capacity. A cache without a limit is sized only by
    // object_storage_page_cache_hit_filter_size_in_kb.
    //
    // It is sized for at least 64K pages: a smaller filter would save little
    // memory (64K pages take 80 KB), and a small cache, which would fill a
    // filter sized for it, hardly fills this one, which then misjudges almost
    // none of its pages.
    constexpr uint64_t average_page_size = 2048;
    constexpr uint64_t min_pages = 64 * 1024;
    //
    // What the filter needs to hold is the distinct pages hit in a pass -
    // not all the pages - so its memory is set, rather than a number of
    // pages: if the workload hits fewer pages in a pass, they all fit. If it
    // hits more, the hits of the pages beyond the filter are recorded every
    // time.
    auto disk = configured_disk_limit();
    auto pages = disk ? std::max(disk / average_page_size + 1, min_pages) : std::numeric_limits<uint64_t>::max();
    return std::min(pages, _hit_filter_size_in_kb * 1024 * 8 / hit_filter_bits_per_page);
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
    utils::chunked_vector<uint64_t> filter;
    try {
        // Lets tests fail the filter's allocation.
        utils::get_local_injector().inject("object_storage_page_cache_hit_filter_allocation", [] { throw std::bad_alloc(); });
        co_await utils::reserve_gently(filter, words);
        while (filter.size() < words) {
            filter.resize(std::min(words, filter.size() + filter.max_chunk_capacity()));
            co_await coroutine::maybe_yield();
        }
    } catch (...) {
        // The filter stays empty, so every hit is recorded, until the filter
        // is next emptied.
        pclogger.warn("Failed to allocate the filter of the pages hit in a pass of the object storage page cache, "
                "which records every hit until the filter is next emptied: {}", std::current_exception());
        co_return;
    }
    if (_hit_filter_seed != seed || hit_filter_pages() != pages) {
        // Another reset started while this one filled its filter - sized
        // for the settings then, which may have changed since - and
        // replaces it. Or the settings changed without starting one,
        // because the filter, emptied above, already had their size - 0,
        // when object_storage_page_cache_hit_filter_size_in_kb was set to 0
        // (see resize_hit_filter()) - so the filter stays empty.
        co_return;
    }
    _hit_filter = std::move(filter);
    _hit_filter_pages = pages;
}

future<> object_storage_page_cache_table::resize_hit_filter() {
    // Not left for the next eviction pass, which a cache that isn't full
    // never starts: a cache whose size was raised would remember only as
    // many pages as its old size held, and record the hits of the others
    // every time.
    if (hit_filter_pages() != _hit_filter_pages) {
        co_await reset_hit_filter();
    }
}

db_clock::duration object_storage_page_cache_table::hit_filter_lifetime(db_clock::time_point now) const noexcept {
    // At most once per flush_period, when the background fiber checks it,
    // anyway - which bounds the writes of hits when the span is short.
    constexpr db_clock::duration min_lifetime = std::chrono::minutes(1);
    // The age of the last eviction pass's cutoff, if it kept pages by their
    // hits.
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
    if (!_hit_filter_size || !_hit_filter_size_in_kb) {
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
        _eviction_needed.signal();
    });
    // Pages which are cached meanwhile are counted, although they may be
    // deleted here, until the next pass counts the pages. Another eviction of
    // the sstable which runs meanwhile - say, when ALTER KEYSPACE removed the
    // 'disk_cache' option of its keyspace, added it, and removed it again
    // (see sstables_manager::evict_table_from_page_cache()) - finds its pages
    // no longer counted.
    _stats.sstable_evictions += forget_sstable(sst.uuid()).pages;
    for (const auto& component : cached_component_codes()) {
        co_await apply(component_deletion(this_shard(), sst.uuid(), component));
    }
    // While the local disk is almost full, the deletions are flushed soon,
    // so they free space (see flush_if_needed()).
    _pages_evicted = true;
    co_await apply(hits_sstable_deletion(this_shard(), sst.uuid()));
    recount.cancel();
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
    // Also if a query below fails, after it deleted some of the orphans.
    auto recount = defer([this] () noexcept {
        _recount_needed = true;
        _eviction_needed.signal();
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
            // While the local disk is almost full, the deletions are flushed
            // soon, so they free space (see flush_if_needed()). Set after each
            // deletion: a flush while the deletion was applied may have cleared
            // it, without flushing the deletion.
            _pages_evicted = true;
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

// The component whose code - as the cache's tables store it - is given.
static std::optional<sstables::component_type> component_type_of(int8_t code) {
    for (size_t i = 0; i < sstables::num_component_types; i++) {
        auto type = sstables::component_type(i);
        if (object_storage_page_cache_table::encode_component(type) == code) {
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
    // See _sstables_being_copied.
    _sstables_being_copied.insert(sst.uuid());
    auto copy_done = defer([this, sst] () noexcept { _sstables_being_copied.erase(sst.uuid()); });
    // Unlike the other queries, these read the partitions of another shard, so
    // they are executed on that shard. Each page's hits row is written before
    // the page, as put_page() writes them: if the copy fails in the middle, a
    // hits row without a page is harmless, but a page without a hits row would
    // stay, uncounted, until an eviction pass finds it. The hits rows also
    // have when the pages were last hit, so the new shard evicts them in the
    // same order as the old one would. The rows are read first, but a row with
    // a size is written, and counted, only with its page - the old shard may
    // evict the page before it is read.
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
    std::map<std::pair<int8_t, int64_t>, std::optional<db_clock::time_point>> hit_without_size;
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
        if (size && !last_hit && far_over_limit()) {
            // As put_page() doesn't cache a page which was never hit while
            // the cache is far over its limit (see do_put_page()), the page
            // isn't copied - neither its row, nor, below, the page.
            co_return stop_iteration::no;
        }
        if (!size) {
            co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, std::nullopt, last_hit));
            hit_without_size.emplace(std::pair(component, offset), last_hit);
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
    uint64_t copied_pages = 0;
    uint64_t copied_bytes = 0;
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
                if (!r.last_hit && far_over_limit()) {
                    // As above - here because the copy itself may take the
                    // cache far over its limit, after the rows were read.
                    _stats.overflow_unwritten_pages++;
                    co_return stop_iteration::no;
                }
                co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, r.size, r.last_hit));
                add_page_bytes(sst.uuid(), r.size, r.last_hit);
                // The estimate of the old shard has the page, so this shard's
                // does too - or else its first read here would count as a miss
                // of every size, although the cache hits it.
                if (auto c = component_type_of(component)) {
                    note_copy(sst, *c, offset, r.size, r.last_hit);
                }
            } else {
                // Without a hit, unless it was hit since the old shard
                // restarted, as reconcile() does.
                auto size = int32_t(page.size());
                auto hit = hit_without_size.find({component, offset});
                auto last_hit = hit != hit_without_size.end() ? hit->second : std::nullopt;
                if (!last_hit && far_over_limit()) {
                    // As above.
                    _stats.overflow_unwritten_pages++;
                    co_return stop_iteration::no;
                }
                co_await apply(hits_mutation(this_shard(), sst.uuid(), component, offset, size, std::nullopt));
                add_page_bytes(sst.uuid(), size, last_hit);
                if (auto c = component_type_of(component)) {
                    note_copy(sst, *c, offset, size, last_hit);
                }
            }
            // Lets tests pause between a page's row and the page.
            co_await utils::get_local_injector().inject("object_storage_page_cache_copy_page",
                    utils::wait_for_message(std::chrono::minutes(5)), false);
            copied_bytes += page.size();
            note_page_written();
            co_await apply(page_mutation(this_shard(), sst.uuid(), component, offset, std::move(page)));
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
// doubling of the age - so the ages in a bucket differ by at most 19%. The
// last bucket starts at 2^47.75 ms (about 7500 years), and holds the older
// ages too.
static const auto age_bucket_starts = std::invoke([] {
    constexpr auto age_buckets = object_storage_page_cache_table::age_buckets;
    std::array<int64_t, age_buckets> starts{};
    for (size_t i = 1; i < age_buckets; i++) {
        starts[i] = std::max<int64_t>(starts[i - 1] + 1, std::llround(std::exp2((i - 1) / 4.0)));
    }
    return starts;
});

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
    h.never_hit = size >= 0 ? h.never_hit + size : h.never_hit - std::min<uint64_t>(h.never_hit, -size);
    if (h.never_hit_buckets.empty()) {
        return;
    }
    auto bucket = age_bucket(std::chrono::duration_cast<std::chrono::milliseconds>(h.counted_at - cached_at).count());
    if (size >= 0) {
        h.never_hit_buckets[bucket] += size;
        return;
    }
    // A histogram may have a page as cached later than it was, but never
    // earlier: a count has a page by the time of its row, or of its count,
    // which are after the page was written - or, for a page in a bucket of
    // _ages, by the time of the youngest page of the bucket (see
    // count_pages_left()). So if the page's bucket has less left than its
    // size, the rest is in younger buckets: it is taken from the nearest. If
    // it were left there, the pass would take it to be a page of that age
    // which it didn't read yet - near the end of the pass, perhaps the oldest
    // page left to evict, so the pass's cutoff would keep the younger pages
    // which it needs to evict.
    uint64_t left = -size;
    for (size_t i = bucket + 1; left && i-- > 0;) {
        auto taken = std::min(h.never_hit_buckets[i], left);
        h.never_hit_buckets[i] -= taken;
        left -= taken;
    }
    // But a pass's histogram may also have such pages as cached earlier than
    // they were: it takes the hits since the count from all of the ages in
    // proportion (see count_pages_left()), so if most of the pages were hit
    // since, the bytes of those which weren't are spread over all the ages.
    // So whatever is still left is taken from the nearest older buckets.
    for (size_t i = bucket + 1; left && i < h.never_hit_buckets.size(); i++) {
        auto taken = std::min(h.never_hit_buckets[i], left);
        h.never_hit_buckets[i] -= taken;
        left -= taken;
    }
}

void object_storage_page_cache_table::add_page_bytes(utils::UUID sstable, uint64_t size, std::optional<db_clock::time_point> last_hit) {
    _bytes += size;
    _bytes_added += size;
    if (last_hit) {
        _hit_added[*last_hit] += size;
        merge_if_too_many(_hit_added, max_hit_added);
    } else {
        _never_hit_added.emplace_hint(_never_hit_added.end(), db_clock::now(), 0)->second += size;
        merge_if_too_many(_never_hit_added, max_never_hit_added);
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

bool object_storage_page_cache_table::writes_in_progress::contains(utils::UUID sstable, int8_t component) const {
    auto it = pages.find(sstable);
    return sstables.contains(sstable) || (it != pages.end() && it->second.contains(component));
}

bool object_storage_page_cache_table::writes_in_progress::contains(utils::UUID sstable, int8_t component, int64_t offset) const {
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
    // doesn't read a component which has no pages left. So the rows of such
    // components aren't counted - no pass could evict them, and the cache
    // would evict other pages instead - and are deleted below.
    //
    // A row is written before its page, so the rows of a component whose
    // pages are being written now may have no pages yet. The rows of writes
    // which start from now on have later timestamps than count_ts.
    const auto count_ts = next_timestamp();
    const auto being_written = get_writes_in_progress();
    std::unordered_map<utils::UUID, std::unordered_set<int8_t>> components_with_pages;
    static const auto select_components = fmt::format("SELECT DISTINCT shard, sstable, component FROM {}.{} "
            "WHERE token(shard, sstable, component) >= ? AND token(shard, sstable, component) <= ?", SYSTEM_CACHE, PAGECACHE);
    co_await _qp.query_internal(select_components, db::consistency_level::ONE, {first, last},
            cql3::query_processor::default_internal_page_size, [&] (const cql3::untyped_result_set_row& row) {
        components_with_pages[row.get_as<utils::UUID>("sstable")].insert(row.get_as<int8_t>("component"));
        return make_ready_future<stop_iteration>(stop_iteration(_stopping));
    });
    if (_stopping) {
        co_return;
    }
    struct component_rows {
        utils::UUID sstable;
        int8_t component;
        bool may_have_pages;
    };
    std::optional<component_rows> current;
    std::vector<std::pair<utils::UUID, int8_t>> without_pages;
    uint64_t rows = 0;
    age_histogram ages{.counted_at = db_clock::now(), .buckets = std::vector<uint64_t>(age_buckets),
            .never_hit_buckets = std::vector<uint64_t>(age_buckets)};
    _hit_pages_since_count = hll::HyperLogLog(hit_pages_precision);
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
        auto size = row.get_or<int32_t>("size", 0);
        auto sstable = row.get_as<utils::UUID>("sstable");
        if (size) {
            auto component = row.get_as<int8_t>("component");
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
    if (std::exchange(_rows_missing, false)) {
        // This missed pages which the last eviction pass counted, so the cache
        // may be over its limit although it doesn't seem to be. Only another
        // pass finds these pages.
        _pass_incomplete = true;
    }
    _rows_counted_since = api::min_timestamp;
    _bytes_counted = true;
    // The pages added since the count started stay in _never_hit_added.
    replace_ages(std::move(ages));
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

object_storage_page_cache_table::eviction_cutoffs object_storage_page_cache_table::choose_eviction_cutoffs(const age_histogram& ages,
        uint64_t to_free) {
    // There is no histogram yet, so evict only the pages which were never hit.
    if (ages.buckets.empty()) {
        return {.never_hit = db_clock::time_point::max(), .hit = db_clock::time_point::min()};
    }
    // There are 4 buckets for each doubling of the age, so a page which was
    // never hit, in bucket i, is taken to be as old as the pages in bucket
    // i + shift.
    static_assert(never_hit_age_factor == 4);
    constexpr size_t shift = 8;
    auto cutoff = [&] (size_t i) {
        return ages.counted_at - std::chrono::milliseconds(age_bucket_start(i)) + std::chrono::milliseconds(1);
    };
    // First the pages which were never hit and are taken to be older than
    // the last bucket - and those whose age the histogram doesn't have.
    uint64_t bytes = ages.never_hit;
    for (size_t i = 0; i + shift < ages.never_hit_buckets.size(); i++) {
        bytes -= std::min(bytes, ages.never_hit_buckets[i]);
    }
    // Then add the oldest buckets, until they are enough. The cutoffs are at
    // the start of the last buckets added: a page which was hit, or cached
    // without a hit, then, or before, is evicted.
    for (size_t i = ages.buckets.size(); i-- > 0;) {
        bytes += ages.buckets[i];
        if (i >= shift) {
            bytes += ages.never_hit_buckets[i - shift];
        }
        if (bytes >= to_free) {
            return {.never_hit = i >= shift ? cutoff(i - shift) : db_clock::time_point::max(), .hit = cutoff(i)};
        }
    }
    // Not even all the counted pages are enough: more pages were cached since
    // they were counted - for example, when the shard started with an empty
    // cache, counted it, and then filled it. So evict all the counted pages,
    // which were last hit when they were counted or before, and the pages
    // which were never hit - but keep the pages which were hit since. (A page
    // is evicted if its last hit is before the cutoff, and the times have a
    // resolution of a millisecond.) A cutoff which evicted every page would
    // also evict the pages which were hit since.
    return {.never_hit = db_clock::time_point::max(), .hit = ages.counted_at + std::chrono::milliseconds(1)};
}

void object_storage_page_cache_table::start(scheduling_group sg) {
    register_metrics();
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
        sm::make_gauge("page_cache_capacity_bytes", [this] { return disk_limit(); },
                sm::description("The limit of the disk space of the object storage page cache's tables, or 0 if unlimited")),
        sm::make_gauge("page_cache_disk_bytes", [this] { return disk_usage(); },
                sm::description("The disk space of the object storage page cache's tables")),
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
    // Stop the cache's compaction of pagecache (see maybe_compact_pages()),
    // and of pagecache_hits after it (see compact_hits()), rather than wait
    // for it - again, if it hadn't started yet when it was asked to stop.
    while (_compacting_pages) {
        auto id = schema()->id();
        auto hits_id = hits_schema()->id();
        co_await _db.get_compaction_manager().stop_ongoing_compactions("object storage page cache drain", std::nullopt,
                [id, hits_id] (const compaction::compaction_group_view* v) {
            return v->schema()->id() == id || v->schema()->id() == hits_id;
        });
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
                    // An eviction pass wakes the fiber when it ends.
                    return _stopping || ((_recount_needed || (over_limit() && !waits_before_pass())) && !_compacting_pages);
                });
            } catch (const condition_variable_timed_out&) {
            }
            if (!_stopping && !_compacting_pages && std::exchange(_recount_needed, false)) {
                try {
                    co_await recount_cache();
                } catch (...) {
                    _recount_needed = true;
                    throw;
                }
            }
            if (!_stopping) {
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
// which the count of the cache's bytes goes by: such a page would stay,
// uncounted, until an eviction pass finds it. So after a crash, the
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
        // Without a hit, unless it was hit since the restart - so a page which
        // wasn't is evicted first.
        co_await apply(hits_mutation(this_shard(), sst, component, offset, size, std::nullopt));
        add_page_bytes(sst, size, last_hit);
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
        _eviction_needed.signal();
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
// So the background fiber, every flush_period, flushes pagecache_hits if pages
// were written since it was last flushed, and pagecache's memtable was sealed,
// to be flushed, after the first of them was written. Flushing it at other
// times would protect no page - until pagecache's memtable is flushed, a crash
// loses the pages in it along with their rows - and would write tiny sstables,
// and compact them, even when the cache writes only a few pages, as when
// nearly all reads hit it. Then a crash leaves without their rows only pages
// which flushes of pagecache in about the last flush_period before it wrote.
// Recorded hits don't require a flush: losing them is harmless. pagecache,
// whose memtable is large, is flushed only when it fills, and when an eviction
// pass starts (see compact_pages()) - flushing it often would make its
// sstables small, and the compactions which merge them would rewrite the
// cache's pages more times. Only while the local disk is almost full is it
// flushed every flush_period after evictions, so they free space.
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

future<> object_storage_page_cache_table::flush_evictions() {
    if (!std::exchange(_pages_evicted, false)) {
        co_return;
    }
    try {
        co_await _db.find_column_family(SYSTEM_CACHE, PAGECACHE).flush();
    } catch (...) {
        _pages_evicted = true;
        throw;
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
// the bytes of the pages which it wrote (eviction_pass::written_bytes). The
// cache doesn't compact for less than min_garbage_of_limit of its limit of
// garbage, which in a small cache could be just the fixed sizes of its
// sstables' components - nor does a compaction which wrote fewer bytes of
// pages than that change the overhead, which those fixed sizes would
// inflate.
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

// How many times the wait before an eviction pass, after passes which left the
// cache over its limit, doubles (see compact_pages()): from
// compaction_check_period() up to 64 times as long.
static constexpr unsigned max_pass_wait_doublings = 6;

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
    if (!_pass_incomplete && over_limit() && waits_before_pass()) {
        return false;
    }
    auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE);
    auto [disk, runs] = disk_space_by_run(table);
    // The pages which need to be evicted may all be in the memtable, which
    // compact_pages() flushes.
    bool evict = over_limit() || _pass_incomplete;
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
        pclogger.info("The object storage page cache's tables take {} bytes on disk, and hold {} bytes of pages - over its limit "
                "of {} bytes on disk, or {} bytes of pages: compacting its sstables, of {} bytes, to evict pages",
                disk_usage(), _bytes, disk_limit(), limit(), disk);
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
                cache._stats.eviction_errors++;
                pclogger.warn("Failed to compact the object storage page cache's sstables: {}", std::current_exception());
            }
            failed = true;
        }
        // Don't retry in a tight loop, as the background fiber would if the
        // cache is over its limit.
        for (int i = 0; i < 100 && failed && !cache._stopping; i++) {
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

    page_hits_reader(replica::database& db, utils::UUID sstable, int8_t component)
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
                if (auto cell = cr.cells().find_cell(_last_hit_column.id)) {
                    auto last_hit = cell->as_atomic_cell(_last_hit_column);
                    if (last_hit.is_live(t, false)) {
                        r.last_hit = value_cast<db_clock::time_point>(timestamp_type->deserialize_value(last_hit.value()));
                        r.timestamp = std::max(r.timestamp, last_hit.timestamp());
                    }
                }
                if (auto cell = cr.cells().find_cell(_size_column.id)) {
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
// A pass which evicts pages starts with the count of the previous pass, and of
// the pages cached since - or of recount_cache(), which counts the rows with a
// size. Some pages may have no such row: a crash may lose it, and a pass
// deletes the rows of the pages which it evicts before the compaction replaces
// their sstables, so if it doesn't complete, the pages are still there. So
// when the reader finds such a page, it adds it to the count - as a page which
// was never hit, unless its row has a hit - and if it keeps the page, gives it
// a row. Likewise, a row may have no page (see recount_cache()): the reader
// deletes it, and subtracts it from the count, if the count has it (see
// _rows_counted_since). So when the pass ends, the count, and the rows, are
// right.
class object_storage_page_cache_table::evicting_reader : public mutation_reader::impl {
    object_storage_page_cache_table& _cache;
    eviction_pass& _pass;
    mutation_reader _reader;
    const column_definition& _page_column;
    // The current partition: the sstable and the component, the tombstone
    // which deletes its older pages, and the next of its rows in
    // pagecache_hits.
    utils::UUID _sstable;
    int8_t _component;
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
        _component = value_cast<int8_t>(byte_type->deserialize(key[2]));
        _partition_tombstone = ps.partition_tombstone();
        _hits = std::make_unique<page_hits_reader>(_cache._db, _sstable, _component);
        _next_hits = co_await _hits->next();
        co_return true;
    }

    // Returns whether the page is kept, or deleted already - then the
    // compaction drops it.
    future<bool> keep(const clustering_row& row) {
        auto t = std::max(_partition_tombstone, row.tomb().tomb());
        auto cell = row.cells().find_cell(_page_column.id);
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
        // The count has the page by the time of its row, which is usually
        // written slightly before the page. But the row may be newer than
        // this copy of the page: if the page was cached again since, or if an
        // earlier pass wrote the row, which was missing. In the latter case,
        // the count has the page as newer than it is, so the pass's cutoffs
        // are less accurate, but it still evicts the page by its real age, and
        // not more pages than it needs to.
        const auto cached_at = time_of(has_size ? std::min(_next_hits->timestamp, page.timestamp()) : page.timestamp());
        if (has_row) {
            last_hit = _next_hits->last_hit;
            _next_hits = co_await _hits->next();
        }
        if (_pass.evicted_sstables.contains(_sstable)) {
            // Evicted since the partition started, and not counted anymore.
            co_return false;
        }
        if (!has_size && _pass.counts_pages_without_rows) {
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

    // Counts a page which the count doesn't have.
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
                if (_next_hits->size && _next_hits->size_timestamp >= _pass.uncounts_rows_since
                        && !_pass.evicted_sstables.contains(_sstable)) {
                    uncount_row(*_next_hits);
                }
                co_await delete_hits(_next_hits->offset);
            }
            _next_hits = co_await _hits->next();
        }
    }

    // Subtracts a row without a page, which the count has.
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

void object_storage_page_cache_table::replace_ages(age_histogram ages) {
    // A hit in the minute in which the histogram was built may be in it or
    // not, so it is kept.
    auto minute = std::chrono::duration_cast<std::chrono::minutes>(ages.counted_at.time_since_epoch()).count();
    _hits_since_ages.erase(_hits_since_ages.begin(), _hits_since_ages.lower_bound(minute));
    // Likewise, a page cached when the histogram was built.
    _never_hit_added.erase(_never_hit_added.begin(), _never_hit_added.lower_bound(ages.counted_at));
    // And a page cached with a hit from before then.
    _hit_added.erase(_hit_added.begin(), _hit_added.lower_bound(ages.counted_at));
    // The next count starts the estimate since it again.
    std::swap(_hit_pages_since_ages, _hit_pages_since_count);
    _ages = std::move(ages);
}

// The pass starts with the histogram of the previous pass, or of
// recount_cache(), as of now - and the pages cached since: when they were
// cached, if they were never hit, or else their last hits, with which flushes
// and compactions copy pages. But many pages may have been hit since - most of
// them, if the cache was filled by a scan before that pass, and then read for
// hours - and their ages in the histogram are of their earlier hits. The cache
// records when it recorded each hit, but not the page's earlier age, so the
// hits are removed from all the ages in proportion, and added at the times of
// the hits - scaled down to the number of distinct pages hit: a page which was
// hit all the time had its hit recorded many times, and counting each would
// leave almost no pages which were never hit, so the pass would evict pages
// which were hit, rather than older pages which weren't. If those aren't the
// pages which were hit, the pass finds out as it reads their rows, and raises
// its cutoffs (see choose_cutoffs()).
void object_storage_page_cache_table::count_pages_left(eviction_pass& pass) const {
    pass.left_bytes = _bytes;
    pass.planned_to_keep = _bytes > eviction_target() ? double(eviction_target()) / _bytes : 1;
    auto now = db_clock::now();
    pass.left = age_histogram{.counted_at = now, .buckets = std::vector<uint64_t>(age_buckets),
            .never_hit_buckets = std::vector<uint64_t>(age_buckets)};
    if (!_ages.buckets.empty()) {
        // A bucket's pages are taken to be as old as its youngest.
        uint64_t never_hit_in_buckets = 0;
        for (size_t i = 0; i < age_buckets; i++) {
            auto time = _ages.counted_at - std::chrono::milliseconds(age_bucket_start(i));
            add_to_histogram(pass.left, time, _ages.buckets[i]);
            add_never_hit_to_histogram(pass.left, time, _ages.never_hit_buckets[i]);
            never_hit_in_buckets += _ages.never_hit_buckets[i];
        }
        add_to_histogram(pass.left, std::nullopt, _ages.never_hit - std::min(_ages.never_hit, never_hit_in_buckets));
    }
    // The pages cached since _ages was built.
    for (const auto& [cached_at, bytes] : _never_hit_added) {
        add_never_hit_to_histogram(pass.left, cached_at, bytes);
    }
    for (const auto& [last_hit, bytes] : _hit_added) {
        add_to_histogram(pass.left, last_hit, bytes);
    }
    uint64_t hit_pages = 0;
    for (const auto& [minute, pages] : _hits_since_ages) {
        hit_pages += pages;
    }
    if (!hit_pages) {
        return;
    }
    // The hits are scaled down to the estimate of the number of distinct pages
    // hit - unless it is less than 10% below them, as it may be by its error
    // when each page's hit was recorded once: the pages which were never hit
    // which this would leave in the histogram aren't there for the pass to
    // find, so it would stop evicting slightly early.
    const double distinct_ratio = _hit_pages_since_ages.estimate() / hit_pages;
    const double distinct = distinct_ratio < 0.9 ? distinct_ratio : 1;
    // The hits are of pages, so they are taken to be of the average size.
    uint64_t total_pages = 0;
    for (const auto& [sstable, count] : _counts) {
        total_pages += count.pages;
    }
    const double page_size = total_pages ? double(_bytes) / total_pages : 0;
    const auto total = pass.left.never_hit + hit_bytes(pass.left);
    const double hit = hit_pages * distinct * page_size;
    const double keep = total > hit ? 1 - hit / total : 0;
    auto scale = [keep] (uint64_t& counter) {
        counter = uint64_t(counter * keep);
    };
    scale(pass.left.never_hit);
    std::ranges::for_each(pass.left.buckets, scale);
    std::ranges::for_each(pass.left.never_hit_buckets, scale);
    for (const auto& [minute, pages] : _hits_since_ages) {
        add_to_histogram(pass.left, db_clock::time_point(std::chrono::minutes(minute)), int64_t(pages * distinct * page_size));
    }
}

void object_storage_page_cache_table::choose_cutoffs(eviction_pass& pass) {
    // First the pages which were never hit, from the one cached longest ago -
    // if they are enough. If they aren't, evicting all of them would leave a
    // page which was just cached only until the next pass to be hit: the time
    // in which the cache caches what the pass frees, a small part of the
    // cache. And the more pages aren't hit in that time, the more pages miss,
    // and the sooner the next pass comes. So then a page which was never hit
    // is evicted along with the pages which were last hit a few times longer
    // ago than it was cached: much sooner than they are, but after a time
    // which grows with the cache, like theirs.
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
    } else if ((!pass.evicts_hit_pages && pass.left.never_hit >= to_free)
            || (pass.overflowed && pass.left.never_hit >= to_free_to_limit)) {
        // Evicting only pages which were never hit is enough. Also when
        // they are only enough to bring the cache to its limit, while they
        // were cached faster than they were evicted, so that some weren't
        // cached (see do_put_page()) - say, by a scan: more such pages would
        // take the place of the pages which were hit. But once the pass
        // evicts pages which were hit, the pages which were never hit which
        // are left may become enough for what it still needs to evict - the
        // more so, the more of them it kept, as it should.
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
        pass.evicts_hit_pages = true;
        auto cutoffs = choose_eviction_cutoffs(pass.left, to_free);
        pass.never_hit_cutoff = cutoffs.never_hit;
        pass.hit_cutoff = cutoffs.hit;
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
// and didn't prepare to: it doesn't count the pages without rows, nor uncount
// the rows without pages. So if the cache is now over its limit, it also
// stops.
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
    // The limit may change during the pass - with the configured limits, or
    // with the local disk's usage.
    if (!pass.evicts || _bytes <= eviction_target()) {
        return false;
    }
    return last_hit ? *last_hit < pass.hit_cutoff : cached_at < pass.never_hit_cutoff;
}

// Compacts all of this shard's pagecache sstables, and evicts pages: the
// compaction doesn't write them to its output (see evicting_reader).
//
// Evicting a page this way needs no tombstone: if another sstable has an older
// copy of the page, which the compaction doesn't read, the page stays in the
// cache, which is harmless, because a page never changes. So the compaction
// frees the space of the evicted pages as it goes: once it has read whole
// sstables of about 1 GB, it releases them (see
// compaction_descriptor::filter).
//
// Such a compaction rewrites the pages which it keeps, so to rewrite each page
// fewer times, it evicts many pages at a time: the cache shrinks to
// eviction_target(), and then grows to its limit, before the next
// compaction.
future<> object_storage_page_cache_table::compact_pages() {
    auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE);
    auto started = std::chrono::steady_clock::now();
    // The background fiber recounts the cache when needed before it starts a
    // pass, but a pass may also start otherwise (see maybe_compact_pages()).
    if (std::exchange(_recount_needed, false)) {
        try {
            co_await recount_cache();
        } catch (...) {
            _recount_needed = true;
            throw;
        }
    }
    // The pass which follows an incomplete one evicts pages also if the
    // cache doesn't seem to be over its limit: the count doesn't have the
    // pages which the incomplete pass left without rows.
    const bool after_incomplete = std::exchange(_pass_incomplete, false);
    bool completed = false;
    auto pass_done = defer([this, after_incomplete, &completed] () noexcept {
        if (!completed) {
            _pass_incomplete = after_incomplete
                    || (_eviction_pass && (_eviction_pass->stopped || _eviction_pass->evicted.pages));
            if (_eviction_pass && _eviction_pass->evicted.pages) {
                // It subtracted from the count pages which are still cached,
                // in sstables which it didn't replace, and its evictions are
                // still in the histogram of ages.
                _recount_needed = true;
            }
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
    // The pass starts with the count, and the histogram of ages, which the
    // previous pass made of the pages which it kept, and the pages cached
    // since - or with those of recount_cache(), when the node started, or
    // after a pass which evicted pages didn't complete. It doesn't count the
    // pages again, which would scan all of pagecache_hits - about a million
    // rows a second, so minutes in a cache of hundreds of gigabytes per shard
    // - before every pass. The histogram has the pages which were hit since
    // the previous pass with their older hits - most of the pages, if the
    // cache was filled by a scan before that pass, and then read for hours.
    // The pass reads their last hits with the pages, and keeps them, and as it
    // reads more of them than its histogram expects, it raises its cutoffs
    // (see choose_cutoffs()); if it still leaves the cache over its limit, the
    // next pass evicts regardless of hits.
    //
    // If the previous pass couldn't write the rows of some of the pages which
    // it kept, its count has them, so this pass doesn't count the pages which
    // it finds without rows - unless the previous pass didn't complete, and
    // left pages, whose rows it deleted, which it didn't count.
    pass.counts_pages_without_rows = pass.evicts && (!_rows_missing || after_incomplete);
    if (pass.evicts) {
        pass.uncounts_rows_since = _rows_counted_since;
    }
    const bool started_over_limit = pass.evicts;
    pass.started_ts = next_timestamp();
    _rows_counted_since = pass.started_ts;
    pass.being_written = get_writes_in_progress();
    pass.ages = age_histogram{.counted_at = db_clock::now(), .buckets = std::vector<uint64_t>(age_buckets),
            .never_hit_buckets = std::vector<uint64_t>(age_buckets)};
    _hit_pages_since_count = hll::HyperLogLog(hit_pages_precision);
    // The pages cached from now on are added to the pass's count. Those
    // cached before the memtable is sealed below are also read by the
    // pass, so they are counted twice, until the next pass. The pages
    // which copies in progress wrote are added too, as the pass doesn't
    // read them - unless the copy adds its sstables before the compaction
    // starts, and then they are counted twice too.
    _counts_added.emplace();
    count_pages_being_copied();
    // The compaction reads only sstables.
    _pages_evicted = true;
    co_await flush_evictions();
    // A hit of a page is recorded again after a pass starts.
    co_await reset_hit_filter();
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
    if (pass.written_bytes && pass.written_bytes >= limit() * min_garbage_of_limit && !runs.empty()) {
        // The pages take at least their own size.
        _disk_overhead = std::max(1.0, double(std::ranges::max(runs | std::views::values)) / pass.written_bytes);
    }
    // The pages which the pass found, and kept - without those of sstables
    // which were evicted since (see forget_sstable()).
    page_count kept;
    for (const auto& [sstable, count] : pass.kept) {
        kept.add(count);
    }
    replace_counts(std::move(pass.kept));
    _rows_missing = pass.rows_missing;
    completed = true;
    replace_ages(std::move(pass.ages));
    if (started_over_limit) {
        // The pass evicted too little only if the pages which it found are
        // over the limit by themselves. The pages cached during the pass -
        // say, by a scan - are evicted by the next passes as usual, and
        // evicting pages regardless of their hits wouldn't help: more pages
        // would take their place. Nor would it help a cache whose disk space,
        // rather than its pages, is over the limit - say, because of the rows
        // of pagecache_hits, which most passes don't compact.
        _insufficient_passes = kept.bytes > limit() ? _insufficient_passes + 1 : 0;
    }
    // A pass which evicted more pages than it kept - say, because the limit
    // was lowered a lot, or the local disk filled up - deleted most of the
    // rows of pagecache_hits, so it compacts them away (see compact_hits()).
    if (pass.evicted.pages > kept.pages) {
        try {
            co_await compact_hits();
        } catch (...) {
            if (_stopping) {
                throw;
            }
            _stats.eviction_errors++;
            pclogger.warn("Failed to compact the object storage page cache's {} sstables: {}", PAGECACHE_HITS, std::current_exception());
        }
        if (_stopping) {
            co_return;
        }
    }
    // A pass may leave the cache over its limit because pages were cached, or
    // hit, faster than it evicted them - or because what takes the disk space
    // isn't pages, but rows of pagecache_hits, which most passes don't
    // compact, so the next pass wouldn't do better. So the next pass doesn't
    // start right away, back to back with this one, but waits - twice as long
    // after each such pass in a row - unless the limit is lowered meanwhile.
    _passes_left_over_limit = over_limit() ? _passes_left_over_limit + 1 : 0;
    _next_pass_after = _passes_left_over_limit
            ? lowres_clock::now() + compaction_check_period() * (1 << std::min(_passes_left_over_limit - 1, max_pass_wait_doublings))
            : lowres_clock::time_point::min();
    _limit_left_over = disk_limit();
    pclogger.info("Compacted the object storage page cache's sstables from {} to {} bytes, and evicted {} pages, of {} bytes, in {:.1f} seconds: "
            "the cache holds {} bytes of pages", disk_before, disk, pass.evicted.pages, pass.evicted.bytes,
            std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count(), _bytes);
}

// The rows of pagecache_hits which an eviction pass deletes stay in its
// sstables, and their tombstones in newer ones, until a compaction merges
// them - and incremental compaction doesn't merge sstables of different sizes
// until min_threshold sstables of a tier pile up (see hits_schema()). After a
// pass which deleted most of the rows, they may take much of the cache's disk
// space, which counts against its limit (see disk_per_page_byte()) - so the
// cache would hold fewer pages than its limit allows, or stay over it, and
// cache no page which was never hit (see far_over_limit()). So such a pass
// compacts all of pagecache_hits - which is small next to the pages, which the
// pass has just compacted. It flushes the table first, so that the compaction
// merges the deleted rows with their tombstones, and drops both: pagecache_hits
// is local, so its tombstones may be dropped at once.
future<> object_storage_page_cache_table::compact_hits() {
    auto& table = _db.find_column_family(SYSTEM_CACHE, PAGECACHE_HITS);
    // Like the pass, it doesn't wait for the maintenance slot.
    co_await table.compact_all_sstables(tasks::make_empty_task_info(), replica::table::do_flush::yes, false, {
        .postpone = compaction::postpone_smaller_compactions::no,
        .take_slot = compaction::take_maintenance_slot::no,
    });
}

uint64_t object_storage_page_cache_table::eviction_target() const noexcept {
    // A little less than the limit, so that the cache doesn't need to evict
    // again for every new page. Without a limit - as over_limit() decides -
    // nothing is evicted.
    if (!limit()) {
        return std::numeric_limits<uint64_t>::max();
    }
    // See compact_pages(). With each pass, the cache's size goes from its
    // limit to this, so each page evicted costs writing about target / (1 -
    // target) pages which are kept - 5.7 for the default of 0.85. A lower
    // target would rewrite fewer pages per page evicted, but the cache holds
    // fewer pages, so more reads miss (see "Eviction by compaction" in
    // docs/dev/object_storage_page_cache.md).
    return uint64_t(limit() * _eviction_target);
}

} // namespace db
