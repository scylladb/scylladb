/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <array>
#include <numeric>
#include <optional>
#include <random>
#include <stdexcept>
#include <span>
#include <tuple>
#include <vector>

#include <seastar/core/on_internal_error.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/memory-data-source.hh>

#include "replica/logstor/erased_ranges.hh"
#include "replica/logstor/index.hh"
#include "replica/logstor/logstor.hh"
#include "replica/logstor/segment_file.hh"
#include "replica/logstor/segment_io.hh"
#include "replica/logstor/segment_manager.hh"
#include "schema/schema_builder.hh"
#include "test/lib/exception_utils.hh"
#include "test/lib/logstor_test_utils.hh"
#include "test/lib/mutation_assertions.hh"
#include "test/lib/tmpdir.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"

using namespace replica::logstor;
using namespace tests::logstor;

namespace {

schema_ptr make_kv_schema(const sstring& cf) {
    return schema_builder(1, "ks", cf)
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();
}

mutation make_kv_mutation(schema_ptr schema, const sstring& pk, const sstring& value, api::timestamp_type ts) {
    auto key = partition_key::from_single_value(*schema, serialized(pk));
    mutation m(schema, dht::decorate_key(*schema, key));
    auto& row = m.partition().clustered_row(*schema, clustering_key::make_empty());
    row.apply(row_marker(ts));
    const auto& v_def = *schema->get_column_definition("v");
    row.cells().apply(*schema, v_def, atomic_cell::make_live(*v_def.type, ts, serialized(value)));
    return m;
}

dht::token token_of(const schema& s, const sstring& pk) {
    return dht::decorate_key(s, partition_key::from_single_value(s, serialized(pk))).token();
}

// Returns `count` distinct keys, sorted by token, so that a test can put a group boundary between
// two of them.
std::vector<sstring> make_token_ordered_keys(schema_ptr schema, size_t count) {
    std::vector<sstring> keys;
    for (size_t i = 0; i < count; ++i) {
        keys.push_back(seastar::format("pk{}", i));
    }
    std::ranges::sort(keys, std::less<>{}, [&] (const sstring& pk) { return token_of(*schema, pk); });
    return keys;
}

// The tokens up to the boundary, and the tokens above it.
dht::token_range left_of(dht::token boundary) {
    return dht::token_range::make_ending_with({boundary, true});
}

dht::token_range right_of(dht::token boundary) {
    return dht::token_range::make_starting_with({boundary, false});
}

// A logstor over the directory of a test, with the cache it needs.
class test_store {
    shared_logstor_cache _cache;
    logstor _ls;
public:
    explicit test_store(const tmpdir& dir, logstor_params params = {})
        : _ls(make_test_logstor_config(dir.path(), params), _cache.shared_tracker) {
    }

    logstor& ls() noexcept {
        return _ls;
    }
};

void write(logstor& ls, test_logstor_group& group, const mutation& m) {
    ls.write(m, write_target(&group, {}), db::no_timeout).get();
}

// Writes the mutations and flushes the group's separator once, so that they end up in one full
// segment of the group. The mixed segment they were written to keeps a copy of them.
void write_to_full_segment(logstor& ls, test_logstor_group& group, std::span<const mutation> ms) {
    for (const auto& m : ms) {
        write(ls, group, m);
    }
    ls.flush_to_separator().get();
    group.flush_separator().get();
}

void write_to_full_segment(logstor& ls, test_logstor_group& group, const mutation& m) {
    write_to_full_segment(ls, group, std::span(&m, 1));
}

// Writes the mutation to the mixed segment only. Its copy waits in the group's separator buffer, and
// a group that is destroyed before the separator is flushed discards it, so the next recovery finds
// the record in the mixed segment only.
void write_to_mixed_segment(logstor& ls, test_logstor_group& group, const mutation& m) {
    write(ls, group, m);
    ls.flush_to_separator().get();
}

void require_value(logstor& ls, const primary_index& index, const mutation& expected) {
    auto actual = read_mutation(ls, expected.schema(), index, expected.decorated_key(), expected.schema()->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(expected);
}

void require_no_value(logstor& ls, const primary_index& index, const mutation& m) {
    BOOST_REQUIRE(!read_mutation(ls, m.schema(), index, m.decorated_key(), m.schema()->full_slice()).get());
}

bool on_disk(const sstring& path) {
    return seastar::file_exists(path).get();
}

} // anonymous namespace

SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_of_an_empty_directory) {
    tmpdir dir;
    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_recovery_catalog catalog;
    const auto summary = ls.do_recovery(catalog).get();
    ls.start().get();

    BOOST_REQUIRE_EQUAL(summary.found_segments, 0u);
    BOOST_REQUIRE_EQUAL(summary.used_segments, 0u);
    BOOST_REQUIRE_EQUAL(summary.free_segments, 0u);
    BOOST_REQUIRE_EQUAL(summary.dropped_records, 0u);
    BOOST_REQUIRE_EQUAL(summary.separated_segments, 0u);
    BOOST_REQUIRE_EQUAL(summary.next_segment_seq.value, 1u);
}

// The newest record of each key comes back, for two tables: an overwrite with a newer timestamp, and
// an overwrite with an equal timestamp in the same segment, which the offset orders.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_restores_the_newest_records) {
    auto schema_a = make_kv_schema("a");
    auto schema_b = make_kv_schema("b");
    const auto a0_v0 = make_kv_mutation(schema_a, "pk0", "v0", 1);
    const auto a0_v1 = make_kv_mutation(schema_a, "pk0", "v1", 2);
    const auto a1_v0 = make_kv_mutation(schema_a, "pk1", "v0", 3);
    const auto a1_v1 = make_kv_mutation(schema_a, "pk1", "v1", 3);
    const auto b0 = make_kv_mutation(schema_b, "pk0", "v0", 1);
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group_a(schema_a, ls);
        test_logstor_group group_b(schema_b, ls);
        auto compaction_a = ls.get_compaction_manager().disable_compaction(group_a).get();
        auto compaction_b = ls.get_compaction_manager().disable_compaction(group_b).get();

        write_to_full_segment(ls, group_a, a0_v0);
        write(ls, group_a, a0_v1);
        write(ls, group_a, a1_v0);
        write(ls, group_a, a1_v1);
        write(ls, group_b, b0);
        ls.flush_to_separator().get();
        group_a.flush_separator().get();
        group_b.flush_separator().get();
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group group_a(schema_a, ls);
    test_logstor_group group_b(schema_b, ls);
    test_recovery_catalog catalog;
    catalog.add(group_a);
    catalog.add(group_b);

    const auto summary = ls.do_recovery(catalog).get();
    ls.start().get();

    // The first full segment of group_a holds only a0_v0, which a0_v1 replaced, and the mixed
    // segment holds only copies that the full segments replaced.
    BOOST_REQUIRE_EQUAL(summary.used_segments, 2u);
    BOOST_REQUIRE_EQUAL(summary.free_segments + summary.used_segments, summary.found_segments);
    BOOST_REQUIRE_EQUAL(summary.dropped_records, 0u);
    BOOST_REQUIRE_EQUAL(summary.separated_segments, 0u);
    BOOST_REQUIRE_EQUAL(group_a.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(group_b.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(group_a.logstor_index().get_usage().key_count, 2u);
    BOOST_REQUIRE_EQUAL(group_b.logstor_index().get_usage().key_count, 1u);
    require_value(ls, group_a.logstor_index(), a0_v1);
    require_value(ls, group_a.logstor_index(), a1_v1);
    require_value(ls, group_b.logstor_index(), b0);
}

// A full segment goes back whole to the group that owns its range. The records of a mixed segment
// go through the separator to the group of each record.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_places_segments_by_their_kind) {
    auto schema = make_kv_schema("cf");
    const auto keys = make_token_ordered_keys(schema, 4);
    const auto boundary = token_of(*schema, keys[1]);
    const auto full_left = make_kv_mutation(schema, keys[0], "v", 1);
    const auto mixed_left = make_kv_mutation(schema, keys[1], "v", 1);
    const auto full_right = make_kv_mutation(schema, keys[2], "v", 1);
    const auto mixed_right = make_kv_mutation(schema, keys[3], "v", 1);
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group left(schema, ls);
        test_logstor_group right(schema, ls, left.logstor_index());
        auto compaction_left = ls.get_compaction_manager().disable_compaction(left).get();
        auto compaction_right = ls.get_compaction_manager().disable_compaction(right).get();

        write_to_full_segment(ls, left, full_left);
        write_to_full_segment(ls, right, full_right);
        write_to_mixed_segment(ls, left, mixed_left);
        write_to_mixed_segment(ls, right, mixed_right);
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group left(schema, ls);
    test_logstor_group right(schema, ls, left.logstor_index());
    test_recovery_catalog catalog;
    catalog.add(left, left_of(boundary));
    catalog.add(right, right_of(boundary));

    const auto summary = ls.do_recovery(catalog).get();
    ls.start().get();

    BOOST_REQUIRE_EQUAL(summary.used_segments, 3u);
    BOOST_REQUIRE_EQUAL(summary.separated_segments, 0u);
    BOOST_REQUIRE_EQUAL(left.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(right.logstor_segments().segment_count(), 1u);

    left.flush_separator().get();
    right.flush_separator().get();
    BOOST_REQUIRE_EQUAL(left.logstor_segments().segment_count(), 2u);
    BOOST_REQUIRE_EQUAL(right.logstor_segments().segment_count(), 2u);
    for (const auto& m : {full_left, mixed_left, full_right, mixed_right}) {
        require_value(ls, left.logstor_index(), m);
    }
}

// The records of a table that the catalog does not have are left out, and are not counted as
// dropped: a table that is gone takes its records with it.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_leaves_out_a_table_that_is_gone) {
    auto schema_a = make_kv_schema("a");
    auto schema_b = make_kv_schema("b");
    const auto a0 = make_kv_mutation(schema_a, "pk0", "v0", 1);
    const auto b0 = make_kv_mutation(schema_b, "pk0", "v0", 1);
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group_a(schema_a, ls);
        test_logstor_group group_b(schema_b, ls);
        write_to_full_segment(ls, group_a, a0);
        write_to_full_segment(ls, group_b, b0);
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group group_a(schema_a, ls);
    test_recovery_catalog catalog;
    catalog.add(group_a);

    const auto summary = ls.do_recovery(catalog).get();
    ls.start().get();

    BOOST_REQUIRE_EQUAL(summary.used_segments, 1u);
    BOOST_REQUIRE_EQUAL(summary.free_segments + summary.used_segments, summary.found_segments);
    BOOST_REQUIRE_EQUAL(summary.dropped_records, 0u);
    BOOST_REQUIRE_EQUAL(group_a.logstor_index().get_usage().key_count, 1u);
    require_value(ls, group_a.logstor_index(), a0);
}

// The records of both tables go through one mixed segment, which the separator frees with its
// schema table still on disk. Recovery scans that segment and registers the versions of both tables,
// and then keeps only the version of the table that the catalog has.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_drops_the_column_mappings_of_a_table_that_is_gone) {
    auto schema_a = make_kv_schema("a");
    auto schema_b = make_kv_schema("b");
    std::vector<mutation> a_records;
    std::vector<mutation> b_records;
    for (int i = 0; i < 10; ++i) {
        a_records.push_back(make_kv_mutation(schema_a, seastar::format("pk{}", i), "v", 1));
        b_records.push_back(make_kv_mutation(schema_b, seastar::format("pk{}", i), "v", 1));
    }
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group_a(schema_a, ls);
        test_logstor_group group_b(schema_b, ls);
        for (size_t i = 0; i < a_records.size(); ++i) {
            write(ls, group_a, a_records[i]);
            write(ls, group_b, b_records[i]);
        }
        ls.flush_to_separator().get();
        group_a.flush_separator().get();
        group_b.flush_separator().get();
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group group_a(schema_a, ls);
    test_recovery_catalog catalog;
    catalog.add(group_a);

    ls.do_recovery(catalog).get();
    ls.start().get();

    const auto& mappings = ls.get_segment_manager().column_mappings();
    BOOST_REQUIRE_EQUAL(mappings.size(), 1u);
    BOOST_REQUIRE(mappings.find(schema_a->id(), schema_a->version()));
    BOOST_REQUIRE(!mappings.find(schema_b->version()));
    for (const auto& m : a_records) {
        require_value(ls, group_a.logstor_index(), m);
    }
}

// Every record of the first schema version is overwritten under the second version, so the segments
// of the first version hold no live record, and recovery finds them free. Their schema tables are
// still on disk, so recovery registers the first version, and then drops it.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_drops_the_column_mapping_of_an_unused_schema_version) {
    auto schema_v1 = make_kv_schema("cf");
    auto schema_v2 = schema_builder(schema_v1).with_column("v2", utf8_type).build();
    BOOST_REQUIRE(schema_v1->version() != schema_v2->version());
    std::vector<mutation> v1_records;
    std::vector<mutation> v2_records;
    for (int i = 0; i < 10; ++i) {
        v1_records.push_back(make_kv_mutation(schema_v1, seastar::format("pk{}", i), "v1", 1));
        v2_records.push_back(make_kv_mutation(schema_v2, seastar::format("pk{}", i), "v2", 2));
    }
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group(schema_v1, ls);
        auto compaction_guard = ls.get_compaction_manager().disable_compaction(group).get();
        write_to_full_segment(ls, group, v1_records);
        write_to_full_segment(ls, group, v2_records);
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group group(schema_v2, ls);
    test_recovery_catalog catalog;
    catalog.add(group);

    ls.do_recovery(catalog).get();
    ls.start().get();

    const auto& mappings = ls.get_segment_manager().column_mappings();
    BOOST_REQUIRE_EQUAL(mappings.size(), 1u);
    BOOST_REQUIRE(mappings.find(schema_v2->id(), schema_v2->version()));
    BOOST_REQUIRE(!mappings.find(schema_v1->version()));
    for (const auto& m : v2_records) {
        require_value(ls, group.logstor_index(), m);
    }
}

// The records of a tablet that has no group on this shard are dropped and counted, and their
// segments are free.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_drops_the_records_of_a_tablet_that_is_not_here) {
    auto schema = make_kv_schema("cf");
    const auto keys = make_token_ordered_keys(schema, 2);
    const auto boundary = token_of(*schema, keys[0]);
    const auto left_record = make_kv_mutation(schema, keys[0], "v", 1);
    const auto right_record = make_kv_mutation(schema, keys[1], "v", 1);
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group left(schema, ls);
        test_logstor_group right(schema, ls, left.logstor_index());
        write_to_full_segment(ls, left, left_record);
        write_to_full_segment(ls, right, right_record);
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group left(schema, ls);
    test_recovery_catalog catalog;
    catalog.add(left, left_of(boundary));

    const auto summary = ls.do_recovery(catalog).get();
    ls.start().get();

    // Both copies of right_record: the one in the mixed segment it was written to, and the one the
    // separator made in a full segment of the right group.
    BOOST_REQUIRE_EQUAL(summary.dropped_records, 2u);
    BOOST_REQUIRE_EQUAL(summary.used_segments, 1u);
    BOOST_REQUIRE_EQUAL(summary.free_segments + summary.used_segments, summary.found_segments);
    BOOST_REQUIRE_EQUAL(left.logstor_segments().segment_count(), 1u);
    require_value(ls, left.logstor_index(), left_record);
    require_no_value(ls, left.logstor_index(), right_record);
}

#ifdef SCYLLA_ENABLE_ERROR_INJECTION
// Recovery drops the obsolete erased ranges and saves the file without them.
// The file on disk is a superset of the set in memory either way, so a save that fails does not
// fail the recovery: recovery completes, and the file keeps the dropped erased ranges until the
// next save.
// The next recovery saves the drop.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_survives_a_failed_erased_range_save) {
    tmpdir dir;
    const auto table = table_id(utils::UUID_gen::get_time_UUID());
    erased_ranges{}.insert_and_save(erased_ranges::make(table, dht::token_range(), segment_sequence(1)), dir.path(), this_shard_id()).get();
    BOOST_REQUIRE_EQUAL(erased_ranges::load(dir.path(), this_shard_id()).get().size(), 1u);

    auto recover = [&dir] {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        ls.stop().get();
    };

    auto& injector = utils::get_local_injector();
    auto disable_injection = seastar::defer([&injector] noexcept { injector.disable("logstor_erased_ranges_save_fail"); });
    injector.enable("logstor_erased_ranges_save_fail", true);
    recover();
    // The one-shot injection is off after it fails a save, so recovery dropped the erased range and
    // tried to save the file.
    BOOST_REQUIRE(!injector.is_enabled("logstor_erased_ranges_save_fail"));
    BOOST_REQUIRE_EQUAL(erased_ranges::load(dir.path(), this_shard_id()).get().size(), 1u);

    recover();
    BOOST_REQUIRE(erased_ranges::load(dir.path(), this_shard_id()).get().empty());
}
#endif

// Recovery starts the sequence counter above the sequence floor of the erased range file, also when
// no segment on disk is above the floor and recovery drops every erased range. Otherwise a write
// after the restart could get a sequence that an erased range covers, and the next recovery would
// drop the write.
// The floor stays in the file after the drop, so the restart after that starts above it too.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_resumes_the_sequence_above_the_erased_range_floor) {
    tmpdir dir;
    const auto table = table_id(utils::UUID_gen::get_time_UUID());
    erased_ranges{}.insert_and_save(erased_ranges::make(table, dht::token_range(), segment_sequence(100)), dir.path(), this_shard_id()).get();

    auto recover = [&dir] {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        const auto summary = ls.do_recovery(no_tables).get();
        ls.start().get();
        ls.stop().get();
        return summary;
    };

    BOOST_REQUIRE_EQUAL(recover().next_segment_seq.value, 101u);
    const auto saved = erased_ranges::load(dir.path(), this_shard_id()).get();
    BOOST_REQUIRE(saved.empty());
    BOOST_REQUIRE(saved.seq_floor() == segment_sequence(100));

    BOOST_REQUIRE_EQUAL(recover().next_segment_seq.value, 101u);
}

// A full segment whose range fits no single group of the shard is separated: each record goes to the
// group of its token.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_separates_a_full_segment_that_fits_no_group) {
    auto schema = make_kv_schema("cf");
    const auto keys = make_token_ordered_keys(schema, 2);
    const auto boundary = token_of(*schema, keys[0]);
    const std::array records = {
        make_kv_mutation(schema, keys[0], "v", 1),
        make_kv_mutation(schema, keys[1], "v", 1),
    };
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group(schema, ls);
        write_to_full_segment(ls, group, records);
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group left(schema, ls);
    test_logstor_group right(schema, ls, left.logstor_index());
    test_recovery_catalog catalog;
    catalog.add(left, left_of(boundary));
    catalog.add(right, right_of(boundary));

    const auto summary = ls.do_recovery(catalog).get();
    ls.start().get();

    BOOST_REQUIRE_EQUAL(summary.separated_segments, 1u);
    BOOST_REQUIRE_EQUAL(summary.used_segments, 1u);
    BOOST_REQUIRE_EQUAL(summary.dropped_records, 0u);

    left.flush_separator().get();
    right.flush_separator().get();
    BOOST_REQUIRE_EQUAL(left.logstor_segments().segment_count(), 1u);
    BOOST_REQUIRE_EQUAL(right.logstor_segments().segment_count(), 1u);
    for (const auto& m : records) {
        require_value(ls, left.logstor_index(), m);
    }
}

// The records of the full segments that fit no group are more than the two separator buffers of a
// group hold, so the separator must flush buffers. A flush takes a segment from the pool, which only
// start() fills, so recovery leaves the separation to start().
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_separates_many_full_segments_that_fit_no_group) {
    auto schema = make_kv_schema("cf");
    constexpr size_t segment_count = 8;
    constexpr size_t keys_per_side = 3;
    const auto keys = make_token_ordered_keys(schema, 2 * segment_count * keys_per_side);
    const auto boundary = token_of(*schema, keys[segment_count * keys_per_side - 1]);
    const sstring value(18 * 1024, 'x');
    // Each segment holds keys on both sides of the boundary.
    std::vector<std::vector<mutation>> segments(segment_count);
    for (size_t s = 0; s < segment_count; ++s) {
        for (size_t i = 0; i < keys_per_side; ++i) {
            segments[s].push_back(make_kv_mutation(schema, keys[s * keys_per_side + i], value, 1));
            segments[s].push_back(make_kv_mutation(schema, keys[(segment_count + s) * keys_per_side + i], value, 1));
        }
    }
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group(schema, ls);
        auto compaction_guard = ls.get_compaction_manager().disable_compaction(group).get();
        for (const auto& records : segments) {
            write_to_full_segment(ls, group, records);
        }
        BOOST_REQUIRE_EQUAL(group.logstor_segments().segment_count(), segment_count);
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group left(schema, ls);
    test_logstor_group right(schema, ls, left.logstor_index());
    test_recovery_catalog catalog;
    catalog.add(left, left_of(boundary));
    catalog.add(right, right_of(boundary));

    const auto summary = ls.do_recovery(catalog).get();
    BOOST_REQUIRE_EQUAL(summary.used_segments, segment_count);
    BOOST_REQUIRE_EQUAL(summary.separated_segments, segment_count);
    BOOST_REQUIRE_EQUAL(summary.dropped_records, 0u);
    BOOST_REQUIRE_EQUAL(left.logstor_segments().segment_count(), 0u);
    BOOST_REQUIRE_EQUAL(right.logstor_segments().segment_count(), 0u);

    ls.start().get();
    left.flush_separator().get();
    right.flush_separator().get();
    BOOST_REQUIRE_GE(left.logstor_segments().segment_count(), 2u);
    BOOST_REQUIRE_GE(right.logstor_segments().segment_count(), 2u);
    for (const auto& records : segments) {
        for (const auto& m : records) {
            require_value(ls, left.logstor_index(), m);
        }
    }
}

// The segment sequence goes on from the highest one on disk, so a record written after a restart is
// newer than every record before it: of two records with the same timestamp, the later one wins
// after the next restart too.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_continues_the_segment_sequence) {
    auto schema = make_kv_schema("cf");
    const auto before_restart = make_kv_mutation(schema, "pk0", "v0", 1);
    const auto after_restart = make_kv_mutation(schema, "pk0", "v1", 1);
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group(schema, ls);
        write_to_full_segment(ls, group, before_restart);
    }

    recovery_summary first;
    {
        test_store store(dir);
        auto& ls = store.ls();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group(schema, ls);
        test_recovery_catalog catalog;
        catalog.add(group);
        first = ls.do_recovery(catalog).get();
        ls.start().get();
        require_value(ls, group.logstor_index(), before_restart);
        write_to_full_segment(ls, group, after_restart);
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group group(schema, ls);
    test_recovery_catalog catalog;
    catalog.add(group);
    const auto second = ls.do_recovery(catalog).get();
    ls.start().get();

    BOOST_REQUIRE_GT(second.next_segment_seq.value, first.next_segment_seq.value);
    require_value(ls, group.logstor_index(), after_restart);
}

// With a smaller configuration, recovery removes the files above the configured count that hold no
// used segment, from the end, and keeps the others. A segment above the configured count never goes
// on the free list.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_with_a_smaller_configuration) {
    constexpr size_t segment_size = 128 * 1024;
    // The pool keeps segments back for compaction, so the store needs room for the test's segments
    // beyond those.
    constexpr size_t segments_per_file = 32;
    const logstor_params larger{
        .segment_size = segment_size,
        .file_size = segments_per_file * segment_size,
        .disk_size = 4 * segments_per_file * segment_size,
        .compaction_enabled = false,
    };
    auto smaller = larger;
    smaller.disk_size = 2 * segments_per_file * segment_size;
    auto schema = make_kv_schema("cf");

    // Writes `count` versions of one key, each to a full segment of its own, and returns the last
    // one. The full segments are allocated in order, so only the last one holds a live record.
    auto write_versions = [&] (const tmpdir& dir, size_t count) {
        test_store store(dir, larger);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group(schema, ls);
        std::optional<mutation> last;
        for (size_t i = 0; i < count; ++i) {
            last = make_kv_mutation(schema, "pk0", seastar::format("v{}", i), api::timestamp_type(i + 1));
            write_to_full_segment(ls, group, *last);
        }
        return *last;
    };

    auto recover_smaller = [&] (const tmpdir& dir, const mutation& last) {
        test_store store(dir, smaller);
        auto& ls = store.ls();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group group(schema, ls);
        test_recovery_catalog catalog;
        catalog.add(group);
        const auto summary = ls.do_recovery(catalog).get();
        ls.start().get();
        require_value(ls, group.logstor_index(), last);
        const auto& sm = ls.get_segment_manager();
        return std::tuple(summary, sm.get_usage().disk_usage,
                on_disk(sm.get_segment_file_path(log_segment_id(2 * segments_per_file))),
                on_disk(sm.get_segment_file_path(log_segment_id(3 * segments_per_file))));
    };

    {
        // Files 2 and 3 hold no used segment.
        tmpdir dir;
        const auto last = write_versions(dir, 2);
        const auto [summary, disk_usage, file2_on_disk, file3_on_disk] = recover_smaller(dir, last);
        BOOST_REQUIRE_EQUAL(summary.found_segments, 4 * segments_per_file);
        BOOST_REQUIRE_EQUAL(summary.used_segments, 1u);
        BOOST_REQUIRE_EQUAL(summary.free_segments, 2 * segments_per_file - 1);
        BOOST_REQUIRE_EQUAL(disk_usage, smaller.disk_size);
        BOOST_REQUIRE(!file2_on_disk);
        BOOST_REQUIRE(!file3_on_disk);
    }
    {
        // The full segment with the live record is in file 3, so no file is removed. All the segments
        // below the configured count are free, and the unused ones above it are neither used nor free.
        tmpdir dir;
        const auto last = write_versions(dir, 3 * segments_per_file);
        const auto [summary, disk_usage, file2_on_disk, file3_on_disk] = recover_smaller(dir, last);
        BOOST_REQUIRE_EQUAL(summary.found_segments, 4 * segments_per_file);
        BOOST_REQUIRE_EQUAL(summary.used_segments, 1u);
        BOOST_REQUIRE_EQUAL(summary.free_segments, 2 * segments_per_file);
        BOOST_REQUIRE_EQUAL(disk_usage, larger.disk_size);
        BOOST_REQUIRE(file2_on_disk);
        BOOST_REQUIRE(file3_on_disk);
    }
}

// The tests below do not restart the store. They check that recovery would rebuild the live index
// exactly after each of the operations that shadow, move or erase records, through
// rebuild_index_from_disk() and require_equal_indexes() in test/lib/logstor_test_utils.hh:
// recovery's own rebuild, run over a quiescent store and compared with the live index.

// After compaction, the records it rewrote exist twice on disk: in the freed source segments,
// which nothing has overwritten yet, and in its output. The copies have to be the ones recovery
// picks.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_reproduces_index_after_compaction) {
    auto schema = make_kv_schema("cf");
    tmpdir dir;

    test_store store(dir);
    auto& ls = store.ls();
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(cg).get());

    write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk1", "v1", api::timestamp_type(2)));
    write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk2", "v2", api::timestamp_type(3)));
    write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0-new", api::timestamp_type(4)));
    write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk1", "v1-new", api::timestamp_type(5)));
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 5u);

    setup_guard.reset();
    ls.get_compaction_manager().submit(cg);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 1u);

    null_space_accounting accounting;
    const auto rebuilt = rebuild_index_from_disk(ls, schema->id(), accounting);
    require_equal_indexes(cg.logstor_index(), *rebuilt);
}

// Split compaction moves single-sided segments as they are and rewrites the straddling ones, so
// after it the index points into segments of both target groups and the freed straddling segment
// still holds its records.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_reproduces_index_after_split_compaction) {
    auto schema = make_kv_schema("cf");
    tmpdir dir;

    test_store store(dir);
    auto& ls = store.ls();
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group src(schema, ls);
    test_logstor_group left(schema, ls, src.logstor_index());
    test_logstor_group right(schema, ls, src.logstor_index());
    auto& index = src.logstor_index();
    auto setup_guard = std::make_optional(ls.get_compaction_manager().disable_compaction(src).get());

    const auto keys = make_token_ordered_keys(schema, 6);
    const auto boundary = dht::decorate_key(*schema, partition_key::from_single_value(*schema, serialized(keys[2]))).token();
    auto classify = [boundary] (dht::token t) -> mutation_writer::token_group_id {
        return t <= boundary ? 0 : 1;
    };

    write_to_full_segment(ls, src, make_kv_mutation(schema, keys[0], "v0", api::timestamp_type(1)));
    const std::array right_only = {
        make_kv_mutation(schema, keys[4], "v4", api::timestamp_type(5)),
        make_kv_mutation(schema, keys[5], "v5", api::timestamp_type(6)),
    };
    write_to_full_segment(ls, src, right_only);
    const std::array straddling = {
        make_kv_mutation(schema, keys[1], "v1", api::timestamp_type(2)),
        make_kv_mutation(schema, keys[2], "v2", api::timestamp_type(3)),
        make_kv_mutation(schema, keys[3], "v3", api::timestamp_type(4)),
    };
    write_to_full_segment(ls, src, straddling);
    write_to_full_segment(ls, src, make_kv_mutation(schema, keys[2], "v2-new", api::timestamp_type(7)));
    BOOST_REQUIRE_EQUAL(src.logstor_segments().segment_count(), 4u);

    setup_guard.reset();
    ls.get_compaction_manager().submit_split_compaction(src, classify,
            [&] (log_segment_id, dht::token first_token, dht::token last_token) -> logstor_group& {
                return classify(first_token) == 0 ? static_cast<logstor_group&>(left) : right;
            }).get();
    BOOST_REQUIRE_EQUAL(src.logstor_segments().segment_count(), 0u);

    null_space_accounting accounting;
    const auto rebuilt = rebuild_index_from_disk(ls, schema->id(), accounting);
    require_equal_indexes(index, *rebuilt);
}

// An erase removes records from the index, and no newer record on disk shadows them. Recovery
// leaves them out only because of the erased range that the erase saves.
// The write after the erase has an older timestamp than the erased record, so the write wins only
// if the erased record is never a candidate for the index.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_honors_an_erase) {
    auto schema = make_kv_schema("cf");
    tmpdir dir;

    test_store store(dir);
    auto& ls = store.ls();
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
    write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk0", "v1", api::timestamp_type(2)));
    // The record stays only in the shared mixed segment, because the separator buffer that holds
    // its copy is not flushed.
    ls.write(make_kv_mutation(schema, "pk1", "v0", api::timestamp_type(2)), write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    require_recovery_matches(ls, schema->id(), cg.logstor_index());

    ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    BOOST_REQUIRE(cg.logstor_segments().empty());
    require_recovery_matches(ls, schema->id(), cg.logstor_index());

    auto after = make_kv_mutation(schema, "pk0", "v2", api::timestamp_type(1));
    ls.write(after, write_target(&cg, {}), db::no_timeout).get();
    ls.flush_to_separator().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 1u);
    require_recovery_matches(ls, schema->id(), cg.logstor_index());

    auto actual = read_mutation(ls, schema, cg.logstor_index(), after.decorated_key(), schema->full_slice()).get();
    BOOST_REQUIRE(actual);
    assert_that(*actual).is_equal_to(after);
}

// A drop erases the whole table, and the restart after it does not have the table. That restart
// must keep the erased range, because the records stay in the free segments, and a table that is
// created again with the same id would index them at the restart after that.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_keeps_the_erased_range_of_a_dropped_table) {
    auto schema = make_kv_schema("cf");
    const auto m = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group cg(schema, ls);
        write_to_full_segment(ls, cg, m);
        ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
    }

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        ls.stop().get();
    }
    BOOST_REQUIRE_EQUAL(erased_ranges::load(dir.path(), this_shard_id()).get().size(), 1u);

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group cg(schema, ls);
    test_recovery_catalog catalog;
    catalog.add(cg);
    ls.do_recovery(catalog).get();
    ls.start().get();
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
    require_no_value(ls, cg.logstor_index(), m);
}

// Recovery skips a full segment when the erased ranges cover all its records, because the scan
// would leave out each of them. The chunk header of a mixed segment gives no table and no tokens, so
// recovery reads a mixed segment and leaves out its erased records one at a time.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_skips_the_full_segments_that_an_erased_range_covers) {
    auto schema = make_kv_schema("cf");
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group cg(schema, ls);
        auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
        write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1)));
        write_to_full_segment(ls, cg, make_kv_mutation(schema, "pk1", "v0", api::timestamp_type(1)));
        BOOST_REQUIRE_EQUAL(cg.logstor_segments().segment_count(), 2u);
        ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
    }

    test_store store(dir);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_logstor_group cg(schema, ls);
    test_recovery_catalog catalog;
    catalog.add(cg);
    const auto summary = ls.do_recovery(catalog).get();
    ls.start().get();

    // Recovery reads the originals of the two records in the mixed segments, and skips the two full
    // segments, which hold the copies.
    BOOST_REQUIRE_EQUAL(summary.erased_records, 2u);
    BOOST_REQUIRE_EQUAL(summary.used_segments, 0u);
    BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
}

namespace {

// Writes zeros over the first block of each segment in the data files of `dir` that holds a chunk,
// except the full segments of `table`, so that recovery finds no other chunk.
// Returns the number of full segments of `table`.
size_t zero_all_segments_but_the_full_segments_of(const std::filesystem::path& dir, ::table_id table) {
    const logstor_params params;
    const uint64_t segments_per_file = params.file_size / params.segment_size;
    auto zeros = seastar::temporary_buffer<char>::aligned(ondisk::block_alignment, ondisk::block_alignment);
    std::fill_n(zeros.get_write(), zeros.size(), 0);
    size_t kept = 0;
    for (uint64_t file_id = 0;; ++file_id) {
        const auto path = file_name::data(this_shard_id(), file_id).in(dir).native();
        if (!seastar::file_exists(path).get()) {
            return kept;
        }
        auto f = seastar::open_file_dma(path, seastar::open_flags::rw).get();
        auto close_f = seastar::defer([&f] noexcept { f.close().get(); });
        const auto file_size = f.size().get();
        for (uint64_t i = 0; i < segments_per_file && (i + 1) * params.segment_size <= file_size; ++i) {
            const auto offset = i * params.segment_size;
            auto block = f.dma_read_exactly<char>(offset, ondisk::block_alignment).get();
            auto in = seastar::util::as_input_stream(std::move(block));
            auto header = read_chunk_header(in, log_segment_id(file_id * segments_per_file + i)).get();
            in.close().get();
            if (!header) {
                continue;
            }
            if (header->kind() == segment_kind::full && std::get<segment_info::full>(header->segment.v).table == table) {
                ++kept;
            } else {
                f.dma_write(offset, zeros.get(), zeros.size()).get();
            }
        }
        f.flush().get();
    }
}

} // anonymous namespace

// Recovery keeps an erased range while a full segment that it skips holds a chunk at or below the
// sequence of the erased range. Otherwise the next recovery would read the segment and bring its
// records back.
// The test zeroes every other chunk on disk, because the originals of the records in the mixed
// segments would keep the erased range by themselves.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_keeps_the_erased_range_of_a_skipped_segment) {
    auto schema = make_kv_schema("cf");
    const auto m = make_kv_mutation(schema, "pk0", "v0", api::timestamp_type(1));
    tmpdir dir;

    {
        test_store store(dir);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group cg(schema, ls);
        auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();
        write_to_full_segment(ls, cg, m);
        ls.erase(schema->id(), cg.logstor_index(), dht::token_range()).get();
    }
    BOOST_REQUIRE_EQUAL(zero_all_segments_but_the_full_segments_of(dir.path(), schema->id()), 1u);

    for (int restart = 0; restart < 2; ++restart) {
        test_store store(dir);
        auto& ls = store.ls();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test_logstor_group cg(schema, ls);
        test_recovery_catalog catalog;
        catalog.add(cg);
        const auto summary = ls.do_recovery(catalog).get();
        ls.start().get();
        BOOST_REQUIRE_EQUAL(summary.used_segments, 0u);
        BOOST_REQUIRE_EQUAL(cg.logstor_index().get_usage().key_count, 0u);
        require_no_value(ls, cg.logstor_index(), m);
        BOOST_REQUIRE_EQUAL(erased_ranges::load(dir.path(), this_shard_id()).get().size(), 1u);
    }
}

// A fixed pseudo-random mix of writes and overwrites, with timestamps that do not follow the write
// order so that writes lose to earlier ones, interleaved with separator flushes, compactions and an
// erase.
//
// No two writes have the same timestamp, because recovery of records with the same timestamp is not
// fully implemented yet. Currently recovery does not use the same rules as the live index for such
// records (SCYLLADB-6194).
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_reproduces_index_under_mixed_workload_distinct_timestamps) {
    auto schema = make_kv_schema("cf");
    tmpdir dir;

    test_store store(dir);
    auto& ls = store.ls();
    test_recovery_catalog no_tables;
    ls.do_recovery(no_tables).get();
    ls.start().get();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });

    test_logstor_group cg(schema, ls);

    std::mt19937 rng(20260930);
    constexpr size_t key_count = 48;
    constexpr size_t write_count = 400;
    const sstring filler(6 * 1024, 'x');

    std::vector<api::timestamp_type> timestamps(write_count);
    std::iota(timestamps.begin(), timestamps.end(), api::timestamp_type(1));
    std::ranges::shuffle(timestamps, rng);

    for (size_t i = 0; i < write_count; ++i) {
        const auto key = rng() % key_count;
        const auto ts = timestamps[i];
        ls.write(make_kv_mutation(schema, seastar::format("pk{}", key), seastar::format("v{}-{}", i, filler), ts), write_target(&cg, {}), db::no_timeout).get();
        if (i % 40 == 39) {
            ls.flush_to_separator().get();
            cg.flush_separator().get();
        }
        if (i % 160 == 159) {
            ls.get_compaction_manager().submit(cg);
            ls.get_compaction_manager().disable_compaction(cg).get();
        }
        if (i == write_count / 2) {
            // An erase of half the ring, as a tablet cleanup does, runs in the middle of the
            // workload. The range covers only a part of the group, so the erase needs the
            // separator buffers of the group to hold no record.
            ls.flush_to_separator().get();
            cg.flush_separator().get();
            ls.erase(schema->id(), cg.logstor_index(), dht::token_range::make_ending_with({dht::token::from_int64(0), true})).get();
        }
    }

    ls.flush_to_separator().get();
    cg.flush_separator().get();
    auto compaction_guard = ls.get_compaction_manager().disable_compaction(cg).get();

    null_space_accounting accounting;
    const auto rebuilt = rebuild_index_from_disk(ls, schema->id(), accounting);
    require_equal_indexes(cg.logstor_index(), *rebuilt);
}

// do_recovery() and start() out of order fail with an internal error, and the store still stops.
SEASTAR_THREAD_TEST_CASE(test_logstor_lifecycle_misuse_is_an_internal_error) {
    const auto do_abort = set_abort_on_internal_error(false);
    auto reset_abort = seastar::defer([do_abort] noexcept {
        set_abort_on_internal_error(do_abort);
    });

    // Runs `test` on a new store in a new directory, and stops the store after it.
    auto with_store = [] (auto test) {
        tmpdir dir;
        test_store store(dir);
        auto& ls = store.ls();
        auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
        test(dir, ls);
    };

    // start() with no recovery fails.
    with_store([] (const tmpdir&, logstor& ls) {
        BOOST_REQUIRE_THROW(ls.start().get(), std::runtime_error);
    });

    // start() after a failed recovery fails. The recovery fails because the directory holds file 1
    // and no file 0.
    with_store([] (const tmpdir& dir, logstor& ls) {
        const auto file_1 = file_name::data(this_shard_id(), 1).in(dir.path());
        seastar::open_file_dma(file_1.string(), seastar::open_flags::wo | seastar::open_flags::create).get().close().get();
        test_recovery_catalog no_tables;
        BOOST_REQUIRE_THROW(ls.do_recovery(no_tables).get(), std::runtime_error);
        BOOST_REQUIRE_THROW(ls.start().get(), std::runtime_error);
    });

    // A second do_recovery() fails, and start() still works after it.
    with_store([] (const tmpdir&, logstor& ls) {
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        BOOST_REQUIRE_THROW(ls.do_recovery(no_tables).get(), std::runtime_error);
        ls.start().get();
    });

    // A second start() fails.
    with_store([] (const tmpdir&, logstor& ls) {
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        BOOST_REQUIRE_THROW(ls.start().get(), std::runtime_error);
    });

    // do_recovery() after start() fails.
    with_store([] (const tmpdir&, logstor& ls) {
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        BOOST_REQUIRE_THROW(ls.do_recovery(no_tables).get(), std::runtime_error);
    });
}

// The segment manager calculates the number of segments in a file from the configured file size,
// so recovery refuses a file of another size, and the error tells the user to restore the size.
SEASTAR_THREAD_TEST_CASE(test_logstor_recovery_rejects_a_file_of_another_size) {
    constexpr size_t segment_size = 128 * 1024;
    const logstor_params written{
        .segment_size = segment_size,
        .file_size = 16 * segment_size,
        .disk_size = 32 * segment_size,
    };
    auto other = written;
    other.file_size = 8 * segment_size;
    tmpdir dir;

    {
        test_store store(dir, written);
        auto& ls = store.ls();
        test_recovery_catalog no_tables;
        ls.do_recovery(no_tables).get();
        ls.start().get();
        ls.stop().get();
    }

    test_store store(dir, other);
    auto& ls = store.ls();
    auto stop_store = seastar::defer([&ls] noexcept { ls.stop().get(); });
    test_recovery_catalog no_tables;
    BOOST_REQUIRE_EXCEPTION(ls.do_recovery(no_tables).get(), std::runtime_error,
            exception_predicate::message_matches(".*is 2097152 bytes, but the configured file size is 1048576 bytes.*"
                    "set logstor_file_size_in_mb back to the value that created the files.*"));
}
