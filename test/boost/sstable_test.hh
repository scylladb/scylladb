
/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "utils/assert.hh"
#include "types/map.hh"
#include "sstables/sstables.hh"
#include "replica/database.hh"
#include "schema/schema.hh"
#include "schema/schema_builder.hh"
#include "types/set.hh"
#include "types/list.hh"
#include <seastar/core/thread.hh>
#include "test/lib/test_services.hh"
#include "test/lib/sstable_test_env.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/tmpdir.hh"
#include <boost/test/unit_test.hpp>
#include <array>

constexpr auto la = sstables::sstable::version_types::la;

class column_family_test {
    lw_shared_ptr<replica::column_family> _cf;
public:
    column_family_test(lw_shared_ptr<replica::column_family> cf) : _cf(cf) {}

    future<> add_sstable(sstables::shared_sstable sstable, sstables::offstrategy offstrategy = sstables::offstrategy::no) {
        if (offstrategy) {
            // Otherwise, on_compaction_completion always adds the new_sstabes to the main set
            return _cf->add_sstable_and_update_cache(sstable, offstrategy);
        }
        auto new_sstables = { sstable };
        return _cf->try_get_compaction_group_view_with_static_sharding().on_compaction_completion(compaction::compaction_completion_desc{ .new_sstables = new_sstables }, sstables::offstrategy::no);
    }

    future<> rebuild_sstable_list(compaction::compaction_group_view& table_s, const std::vector<sstables::shared_sstable>& new_sstables,
            const std::vector<sstables::shared_sstable>& sstables_to_remove, sstables::offstrategy offstrategy = sstables::offstrategy::no) {
        return table_s.on_compaction_completion(compaction::compaction_completion_desc{ .old_sstables = sstables_to_remove, .new_sstables = new_sstables }, offstrategy);
    }

    static sstables::generation_type calculate_generation_for_new_table(replica::column_family& cf) {
        return cf.calculate_generation_for_new_table();
    }

    static const std::unique_ptr<replica::storage_group_manager>& get_storage_group_manager(replica::column_family& cf) {
        return cf._sg_manager;
    }

    static bool has_reads_parked_for_tablet_truncate(replica::column_family& cf) {
        return cf._tablet_truncate_done.has_waiters();
    }

    // Drops all data of one tablet, as table::truncate_tablet_locally() does. That one finds
    // the tablet by its raft group, which only a strongly consistent table has, so this lets
    // a test truncate a tablet of any table.
    static future<> truncate_tablet_locally(replica::column_family& cf, replica::database& db, locator::tablet_id tid) {
        return cf.truncate_locally(db, tid);
    }
};

namespace sstables {

inline void check_min_max_column_names(const sstable_ptr& sst, std::vector<bytes> min_components, std::vector<bytes> max_components) {
    const auto& st = sst->get_stats_metadata();
    BOOST_TEST_MESSAGE(fmt::format("min {}/{} max {}/{}", st.min_column_names.elements.size(), min_components.size(), st.max_column_names.elements.size(), max_components.size()));
    BOOST_REQUIRE(st.min_column_names.elements.size() == min_components.size());
    for (auto i = 0U; i < st.min_column_names.elements.size(); i++) {
        BOOST_REQUIRE(min_components[i] == st.min_column_names.elements[i].value);
    }
    BOOST_REQUIRE(st.max_column_names.elements.size() == max_components.size());
    for (auto i = 0U; i < st.max_column_names.elements.size(); i++) {
        BOOST_REQUIRE(max_components[i] == st.max_column_names.elements[i].value);
    }
}

inline sstring get_test_dir(const sstring& name, const sstring& ks, const sstring& cf)
{
    return seastar::format("test/resource/sstables/{}/{}/{}-1c6ace40fad111e7b9cf000000000002", name, ks, cf);
}

inline sstring get_test_dir(const sstring& name, const schema_ptr s)
{
    return seastar::format("test/resource/sstables/{}/{}/{}-1c6ace40fad111e7b9cf000000000002", name, s->ks_name(), s->cf_name());
}

// The directory of the sstables of `version` among the resource sstables
// `name`. A Parquet sstable has the same file names as a `mu` sstable of
// the same generation, except for its Data file, so the Parquet sstables
// are in a tree of their own: test/resource/sstables/parquet.
inline sstring get_test_dir(const sstring& name, const schema_ptr s, sstable_version_types version)
{
    return has_parquet_data_file(version)
            ? seastar::format("test/resource/sstables/parquet/{}/{}/{}-1c6ace40fad111e7b9cf000000000002", name, s->ks_name(), s->cf_name())
            : get_test_dir(name, s);
}

// Loads the sstable `generation` of the resource sstables `name`, as
// `variant` says, for reading with the schema `s`. `write_schema` is the
// schema that the sstable was written with, if it differs from `s`. The
// rewrite reads the `mu` sstable with it, so that the rewritten sstable
// holds every column that the `mu` sstable holds.
//
// The rewrite uses the smallest Parquet row groups and page sets, so that
// even these small sstables have many of them.
//
// Must run in a thread.
inline shared_sstable load_resource_sstable(test_env& env, schema_ptr s, const sstring& name, generation_type::int_t generation,
        resource_sstable_variant variant, schema_ptr write_schema = nullptr) {
    if (variant.source == resource_sstable_source::stored) {
        return env.reusable_sst(s, get_test_dir(name, s, variant.version), generation, variant.version).get();
    }
    if (!write_schema) {
        write_schema = s;
    }
    auto source = env.reusable_sst(write_schema, get_test_dir(name, write_schema, sstable_version_types::mu), generation, sstable_version_types::mu).get();
    auto cfg = env.manager().configure_writer();
    cfg.parquet_row_group_size = 1;
    cfg.parquet_page_set_size = 1;
    cfg.parquet_min_page_size = 1;
    auto rewritten = env.make_sstable(write_schema, variant.version);
    rewritten->write_components(source->make_full_scan_reader(write_schema, env.make_reader_permit()), source->get_estimated_key_count(),
            write_schema, cfg, source->get_encoding_stats_for_compaction()).get();
    return env.reusable_sst(s, rewritten).get();
}

inline schema_ptr composite_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "tests", "composite");
        // partition key
        builder.with_column("name", bytes_type, column_kind::partition_key);
        builder.with_column("col1", bytes_type, column_kind::partition_key);
        builder.set_comment("Table with a composite key as pkey");
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}

inline schema_ptr set_schema() {
    static thread_local auto s = [] {
        auto my_set_type = set_type_impl::get_instance(bytes_type, false);
        schema_builder builder(this_smp_shard_count(), "tests", "set_pk");
        builder.with_column("ss", my_set_type, column_kind::partition_key);
        builder.with_column("ns", utf8_type);
        builder.set_comment("Table with a set as pkeys");
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}

inline schema_ptr map_schema() {
    static thread_local auto s = [] {
        auto my_map_type = map_type_impl::get_instance(bytes_type, bytes_type, false);
        schema_builder builder(this_smp_shard_count(), "tests", "map_pk");
        // partition key
        builder.with_column("ss", my_map_type, column_kind::partition_key);
        builder.with_column("ns", utf8_type);
        builder.set_comment("Table with a map as pkeys");
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}

inline schema_ptr list_schema() {
    static thread_local auto s = [] {
        auto my_list_type = list_type_impl::get_instance(bytes_type, false);
        schema_builder builder(this_smp_shard_count(), "tests", "list_pk");
        // partition key
        builder.with_column("ss", my_list_type, column_kind::partition_key);
        builder.with_column("ns", utf8_type);
        builder.set_comment("Table with a list as pkeys");
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}

inline schema_ptr uncompressed_schema(int32_t min_index_interval = 0) {
    auto uncompressed = [=] {
        schema_builder builder(this_smp_shard_count(), "ks", "uncompressed", generate_legacy_id("ks", "uncompressed"));
        // partition key
        builder.with_column("name", utf8_type, column_kind::partition_key);
        builder.with_column("col1", utf8_type);
        builder.with_column("col2", int32_type);
        builder.set_comment("Uncompressed data");
        builder.set_compressor_params(compression_parameters());
        if (min_index_interval) {
            builder.set_min_index_interval(min_index_interval);
        }
        return builder.build(schema_builder::compact_storage::no);
    }();
    return uncompressed;
}

inline sstring uncompressed_dir() {
    return get_test_dir("uncompressed", uncompressed_schema());
}

inline schema_ptr complex_schema() {
    static thread_local auto s = [] {
        auto my_list_type = list_type_impl::get_instance(bytes_type, true);
        auto my_map_type = map_type_impl::get_instance(bytes_type, bytes_type, true);
        auto my_set_type = set_type_impl::get_instance(bytes_type, true);
        auto my_fset_type = set_type_impl::get_instance(bytes_type, false);
        auto my_set_static_type = set_type_impl::get_instance(bytes_type, true);

        schema_builder builder(this_smp_shard_count(), "tests", "complex_schema", {}, bytes_type);
        builder.with_column("key", bytes_type, column_kind::partition_key);
        builder.with_column("clust1", bytes_type, column_kind::clustering_key);
        builder.with_column("clust2", bytes_type, column_kind::clustering_key);
        builder.with_column("reg_set", my_set_type);
        builder.with_column("reg_list", my_list_type);
        builder.with_column("reg_map", my_map_type);
        builder.with_column("reg_fset", my_fset_type);
        builder.with_column("reg", bytes_type);
        builder.with_column("static_obj", bytes_type, column_kind::static_column);
        builder.with_column("static_collection", my_set_static_type, column_kind::static_column);
        builder.set_comment("Table with a complex schema, including collections and static keys");
        return builder.build(schema_builder::compact_storage::no);
    }();
    return s;
}

inline schema_ptr columns_schema() {
    static thread_local auto columns = [] {
        schema_builder builder(this_smp_shard_count(), "name", "columns", generate_legacy_id("name", "columns"));
        builder.with_column("keyspace_name", utf8_type, column_kind::partition_key);
        builder.with_column("columnfamily_name", utf8_type, column_kind::clustering_key);
        builder.with_column("column_name", utf8_type, column_kind::clustering_key);
        builder.with_column("component_index", int32_type);
        builder.with_column("index_name", utf8_type);
        builder.with_column("index_options", utf8_type);
        builder.with_column("index_type", utf8_type);
        builder.with_column("type", utf8_type);
        builder.with_column("validator", utf8_type);
        builder.set_comment("column definitions");
        return builder.build(schema_builder::compact_storage::no);
    }();
    return columns;
}

inline schema_ptr compact_simple_dense_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "tests", "compact_simple_dense");
        builder.with_column("ks", bytes_type, column_kind::partition_key);
        builder.with_column("cl1", bytes_type, column_kind::clustering_key);
        builder.with_column("cl2", bytes_type);
        builder.set_comment("Table with a compact storage, and a single clustering key");
        return builder.build(schema_builder::compact_storage::yes);
    }();
    return s;
}

inline schema_ptr compact_dense_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "tests", "compact_simple_dense");
        builder.with_column("ks", bytes_type, column_kind::partition_key);
        builder.with_column("cl1", bytes_type, column_kind::clustering_key);
        builder.with_column("cl2", bytes_type, column_kind::clustering_key);
        builder.with_column("cl3", bytes_type);
        builder.set_comment("Table with a compact storage, and a compound clustering key");
        return builder.build(schema_builder::compact_storage::yes);
    }();
    return s;
}

inline schema_ptr compact_sparse_schema() {
    static thread_local auto s = [] {
        schema_builder builder(this_smp_shard_count(), "tests", "compact_sparse");
        builder.with_column("ks", bytes_type, column_kind::partition_key);
        builder.with_column("cl1", bytes_type);
        builder.with_column("cl2", bytes_type);
        builder.set_comment("Table with a compact storage, but no clustering keys");
        return builder.build(schema_builder::compact_storage::yes);
    }();
    return s;
}

// This is "imported" from system_keyspace.cc. But we will copy it for two reasons:
// 1) This is private there, and for good reason.
// 2) If the schema for the peers table ever change (it does from ka to la), we want to make
//    sure we are testing the exact some one we have in our test dir.
inline schema_ptr peers_schema() {
    static thread_local auto peers = [] {
        schema_builder builder(this_smp_shard_count(), "system", "peers", generate_legacy_id("system", "peers"));
        builder.with_column("peer", inet_addr_type, column_kind::partition_key);
        builder.with_column("data_center", utf8_type);
        builder.with_column("host_id", uuid_type);
        builder.with_column("preferred_ip", inet_addr_type);
        builder.with_column("rack", utf8_type);
        builder.with_column("release_version", utf8_type);
        builder.with_column("rpc_address", inet_addr_type);
        builder.with_column("schema_version", uuid_type);
        builder.with_column("tokens", set_type_impl::get_instance(utf8_type, true));
        builder.set_comment("information about known peers in the cluster");
        return builder.build(schema_builder::compact_storage::no);
    }();
    return peers;
}

enum class status {
    dead,
    live,
    ttl,
};

inline bool check_status_and_done(atomic_cell_view c, status expected) {
    if (expected == status::dead) {
        BOOST_REQUIRE(c.is_live() == false);
        return true;
    }
    BOOST_REQUIRE(c.is_live() == true);
    BOOST_REQUIRE(c.is_live_and_has_ttl() == (expected == status::ttl));
    return false;
}

template <status Status>
inline void match(const row& row, const schema& s, bytes col, const data_value& value, int64_t timestamp = 0, int32_t expiration = 0) {
    auto cdef = s.get_column_definition(col);

    BOOST_CHECK_NO_THROW(row.cell_at(cdef->id));
    auto c = row.cell_at(cdef->id).as_atomic_cell(*cdef);
    if (check_status_and_done(c, Status)) {
        return;
    }

    auto expected = cdef->type->decompose(value);
    auto val = c.value().linearize();
    SCYLLA_ASSERT(val == expected);
    BOOST_REQUIRE(c.value().linearize() == expected);
    if (timestamp) {
        BOOST_REQUIRE(c.timestamp() == timestamp);
    }
    if (expiration) {
        BOOST_REQUIRE(c.expiry() == gc_clock::time_point(gc_clock::duration(expiration)));
    }
}

inline void match_live_cell(const row& row, const schema& s, bytes col, const data_value& value) {
    match<status::live>(row, s, col, value);
}

inline void match_expiring_cell(const row& row, const schema& s, bytes col, const data_value& value, int64_t timestamp, int32_t expiration) {
    match<status::ttl>(row, s, col, value);
}

inline void match_dead_cell(const row& row, const schema& s, bytes col) {
    match<status::dead>(row, s, col, 0); // value will be ignored
}

inline void match_absent(const row& row, const schema& s, bytes col) {
    auto cdef = s.get_column_definition(col);
    BOOST_REQUIRE(!row.find_cell(cdef->id).has_value());
}

inline std::vector<std::pair<bytes, atomic_cell>>
match_collection(const row& row, const schema& s, bytes col, const tombstone& t) {
    auto cdef = s.get_column_definition(col);

    BOOST_CHECK_NO_THROW(row.cell_at(cdef->id));
    auto c = row.cell_at(cdef->id).as_collection_mutation();
    BOOST_REQUIRE(c.tomb() == t);
    std::vector<std::pair<bytes, atomic_cell>> result;
    auto& vtype = *dynamic_cast<const collection_type_impl&>(*cdef->type).value_comparator();
    for (auto [key, cell] : c) {
        result.emplace_back(to_bytes(key), atomic_cell(vtype, cell));
    }
    return result;
}

template <status Status>
inline void match_collection_element(const std::pair<bytes, atomic_cell>& element, const bytes_opt& col, const bytes_opt& expected_serialized_value) {
    if (col) {
        BOOST_REQUIRE(element.first == *col);
    }

    if (check_status_and_done(element.second, Status)) {
        return;
    }

    // For simplicity, we will have all set elements in our schema presented as
    // bytes - which serializes to itself.  Then we don't need to meddle with
    // the schema for the set type, and is enough for the purposes of this
    // test.
    if (expected_serialized_value) {
        BOOST_REQUIRE(element.second.value().linearize() == *expected_serialized_value);
    }
}

}

inline dht::decorated_key make_dkey(schema_ptr s, bytes b)
{
    auto sst_key = sstables::key::from_bytes(b);
    return dht::decorate_key(*s, sst_key.to_partition_key(*s));
}

// Must be called from a seastar thread.
future<sstables::shared_sstable> verify_mutation(test_env& env, shared_sstable sst, lw_shared_ptr<replica::memtable> mt, bytes key, std::function<void(mutation_opt&)> verify);
inline future<sstables::shared_sstable> verify_mutation(test_env& env, std::function<shared_sstable()> sst_gen, lw_shared_ptr<replica::memtable> mt, bytes key, std::function<void(mutation_opt&)> verify) {
    return verify_mutation(env, sst_gen(), std::move(mt), std::move(key), std::move(verify));
}
future<sstables::shared_sstable> verify_mutation(test_env& env, shared_sstable sstp, bytes key, std::function<void(mutation_opt&)> verify);

future<sstables::shared_sstable> verify_mutation(test_env& env, shared_sstable sst, lw_shared_ptr<replica::memtable> mt, dht::partition_range pr, std::function<stop_iteration(mutation_opt&)> verify);
inline future<sstables::shared_sstable> verify_mutation(test_env& env, std::function<shared_sstable()> sst_gen, lw_shared_ptr<replica::memtable> mt, dht::partition_range pr, std::function<stop_iteration(mutation_opt&)> verify) {
    return verify_mutation(env, sst_gen(), std::move(mt), std::move(pr), std::move(verify));
}
future<sstables::shared_sstable> verify_mutation(test_env& env, shared_sstable sstp, dht::partition_range pr, std::function<stop_iteration(mutation_opt&)> verify);
