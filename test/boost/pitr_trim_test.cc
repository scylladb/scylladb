/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#undef SEASTAR_TESTING_MAIN
#include <boost/test/unit_test.hpp>
#include <map>
#include <numeric>
#include <source_location>
#include <seastar/testing/thread_test_case.hh>

#include "db/pitr/trim.hh"
#include "mutation/collection_mutation.hh"
#include "mutation/frozen_mutation.hh"
#include "schema/schema_builder.hh"
#include "test/lib/mutation_source_test.hh"
#include "types/map.hh"

BOOST_AUTO_TEST_SUITE(pitr_trim_test)

using namespace db::pitr;

namespace {

// Calls func(what, timestamp) for everything in the mutation that has a
// timestamp. `what` is a string that is unique in the mutation.
template <typename Func>
void for_each_timestamp(const mutation& m, Func func) {
    auto update = [&] (std::string what, api::timestamp_type ts) {
        if (ts != api::missing_timestamp) {
            func(std::move(what), ts);
        }
    };
    auto cells = [&] (const std::string& where, column_kind kind, const row& r) {
        r.for_each_cell([&] (column_id id, atomic_cell_or_collection_view cell) {
            const auto& cdef = m.schema()->column_at(kind, id);
            auto what = fmt::format("{} {}", where, cdef.name_as_text());
            if (cdef.is_atomic()) {
                update(what, cell.as_atomic_cell(cdef).timestamp());
            } else {
                update(what + " tombstone", cell.as_collection_mutation().tomb().timestamp);
                for (const auto& [key, value] : cell.as_collection_mutation()) {
                    update(fmt::format("{} {}", what, key), value.timestamp());
                }
            }
        });
    };
    const auto& p = m.partition();
    update("partition tombstone", p.partition_tombstone().timestamp);
    cells("static", column_kind::static_column, p.static_row().get());
    for (const auto& rt : p.row_tombstones()) {
        update(fmt::format("range tombstone {}", rt), rt.tombstone().tomb.timestamp);
    }
    for (const auto& e : p.non_dummy_rows()) {
        auto where = fmt::format("row {}", e.key());
        const auto& deleted_at = e.row().deleted_at();
        update(where + " marker", e.row().marker().timestamp());
        update(where + " tombstone", deleted_at.regular().timestamp);
        if (deleted_at.is_shadowable()) {
            update(where + " shadowable tombstone", deleted_at.shadowable().tomb().timestamp);
        }
        cells(where, column_kind::regular_column, e.row().cells());
    }
}

timestamp_range expected_timestamps(const mutation& m) {
    timestamp_range range;
    for_each_timestamp(m, [&] (std::string, api::timestamp_type ts) { range.update(ts); });
    return range;
}

const auto deletion_time = gc_clock::time_point(gc_clock::duration(1'700'000'000));

void require_equal(const mutation& m, const mutation& expected, std::source_location loc = std::source_location::current()) {
    BOOST_REQUIRE_MESSAGE(m == expected, fmt::format("line {}: expected {}, got {}", loc.line(), expected, m));
}

// A table for the tests of trim().
schema_ptr trim_schema() {
    static thread_local const data_type map_type = map_type_impl::get_instance(int32_type, bytes_type, true);
    static thread_local const schema_ptr s = schema_builder(this_smp_shard_count(), "ks", "t")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("s", bytes_type, column_kind::static_column)
            .with_column("sm", map_type, column_kind::static_column)
            .with_column("sm2", map_type, column_kind::static_column)
            .with_column("v", bytes_type)
            .with_column("w", bytes_type)
            .with_column("m", map_type)
            .build();
    return s;
}

mutation new_mutation() {
    auto s = trim_schema();
    return mutation(s, partition_key::from_single_value(*s, int32_type->decompose(1)));
}

clustering_key ck(int i) {
    return clustering_key::from_single_value(*trim_schema(), int32_type->decompose(i));
}

tombstone tomb(api::timestamp_type ts) {
    return tombstone(ts, deletion_time);
}

atomic_cell live(api::timestamp_type ts) {
    return atomic_cell::make_live(*bytes_type, ts, bytes("value"));
}

atomic_cell expiring(api::timestamp_type ts) {
    return atomic_cell::make_live(*bytes_type, ts, bytes("value"), deletion_time, gc_clock::duration(100));
}

atomic_cell dead(api::timestamp_type ts) {
    return atomic_cell::make_dead(ts, deletion_time);
}

collection_mutation collection(tombstone t, std::initializer_list<std::pair<int, atomic_cell>> cells) {
    collection_mutation_writer writer(t);
    for (const auto& [key, cell] : cells) {
        auto k = int32_type->decompose(key);
        writer.push_back(managed_bytes_view(bytes_view(k)), atomic_cell_view(cell));
    }
    return std::move(writer).finish();
}

void set(mutation& m, int row, const char* column, atomic_cell_or_collection cell) {
    m.set_clustered_cell(ck(row), *m.schema()->get_column_definition(column), std::move(cell));
}

void set_static(mutation& m, const char* column, atomic_cell_or_collection cell) {
    m.set_static_cell(*m.schema()->get_column_definition(column), std::move(cell));
}

deletable_row& get_row(mutation& m, int row) {
    return m.partition().clustered_row(*m.schema(), ck(row));
}

std::optional<mutation> until(const mutation& m, api::timestamp_type ts) {
    return unfreeze_until(freeze(m), m.schema()->get_column_mapping(), m.schema(), ts).get();
}

}

// Check write_timestamps() on random mutations with all kinds of data.
SEASTAR_THREAD_TEST_CASE(test_write_timestamps) {
    for (auto counters : {random_mutation_generator::generate_counters::no, random_mutation_generator::generate_counters::yes}) {
        random_mutation_generator gen(counters, 1);
        for (int i = 0; i < 50; ++i) {
            auto m = gen();
            auto range = write_timestamps(freeze(m)).get();
            auto expected = expected_timestamps(m);
            BOOST_REQUIRE_EQUAL(range.min, expected.min);
            BOOST_REQUIRE_EQUAL(range.max, expected.max);
        }
    }
    BOOST_REQUIRE(write_timestamps(freeze(new_mutation())).get().empty());
}

// Check that trimming a mutation to a point in time leaves exactly what was
// written until then. Each of the following functions writes one thing, of a
// different kind, at the given time. A collection's tombstone isn't written to
// a collection that has elements, because if it is newer than them, building
// the full mutation already removes them.
SEASTAR_THREAD_TEST_CASE(test_trim_every_kind) {
    const std::vector<std::function<void (mutation&, api::timestamp_type)>> kinds = {
        [] (mutation& m, api::timestamp_type ts) { m.partition().apply(tomb(ts)); },
        [] (mutation& m, api::timestamp_type ts) { set_static(m, "s", live(ts)); },
        [] (mutation& m, api::timestamp_type ts) { set_static(m, "sm2", collection(tomb(ts), {})); },
        [] (mutation& m, api::timestamp_type ts) { set_static(m, "sm", collection({}, {{1, live(ts)}})); },
        [] (mutation& m, api::timestamp_type ts) {
            m.partition().apply_delete(*m.schema(), range_tombstone(ck(100), bound_kind::incl_start, ck(200), bound_kind::excl_end, tomb(ts)));
        },
        [] (mutation& m, api::timestamp_type ts) { get_row(m, 1).apply(tomb(ts)); },
        [] (mutation& m, api::timestamp_type ts) { get_row(m, 2).apply(shadowable_tombstone(tomb(ts))); },
        [] (mutation& m, api::timestamp_type ts) { get_row(m, 3).apply(row_marker(ts)); },
        [] (mutation& m, api::timestamp_type ts) { get_row(m, 4).apply(row_marker(ts, gc_clock::duration(100), deletion_time)); },
        [] (mutation& m, api::timestamp_type ts) { get_row(m, 5).apply(row_marker(tomb(ts))); },
        [] (mutation& m, api::timestamp_type ts) { set(m, 6, "v", live(ts)); },
        [] (mutation& m, api::timestamp_type ts) { set(m, 6, "w", expiring(ts)); },
        [] (mutation& m, api::timestamp_type ts) { set(m, 7, "v", dead(ts)); },
        [] (mutation& m, api::timestamp_type ts) { set(m, 8, "m", collection(tomb(ts), {})); },
        [] (mutation& m, api::timestamp_type ts) { set(m, 6, "m", collection({}, {{1, live(ts)}})); },
        [] (mutation& m, api::timestamp_type ts) { set(m, 6, "m", collection({}, {{2, expiring(ts)}})); },
        [] (mutation& m, api::timestamp_type ts) { set(m, 6, "m", collection({}, {{3, dead(ts)}})); },
    };
    const int n = kinds.size();
    // Write the different kinds in several different orders, 10 microseconds
    // apart. n is a prime number, so each step visits all of them.
    BOOST_REQUIRE_EQUAL(n, 17);
    for (int step : {1, 5, 16}) {
        auto time = [&] (int i) { return 1000 + 10 * ((i * step) % n); };
        auto written_until = [&] (api::timestamp_type ts) {
            auto m = new_mutation();
            for (int i = 0; i < n; ++i) {
                if (time(i) <= ts) {
                    kinds[i](m, time(i));
                }
            }
            return m;
        };
        const auto all = written_until(api::max_timestamp);
        BOOST_REQUIRE(!until(all, 999));
        for (int i = 0; i < n; ++i) {
            for (auto ts : {time(i) - 1, time(i), time(i) + 1}) {
                const auto expected = written_until(ts);
                require_equal(trim(all, ts).get(), expected);
                if (ts >= 1000) {
                    require_equal(until(all, ts).value(), expected);
                }
            }
        }
        require_equal(trim(all, api::max_timestamp).get(), all);
        require_equal(until(all, api::max_timestamp).value(), all);
    }
}

// Check a collection with both a tombstone and elements.
SEASTAR_THREAD_TEST_CASE(test_trim_collection) {
    auto with_elements = [] (std::initializer_list<std::pair<int, atomic_cell>> elements) {
        auto m = new_mutation();
        set(m, 1, "m", collection(tomb(1000), elements));
        return m;
    };
    const auto m = with_elements({{1, live(1020)}, {2, dead(1010)}, {3, expiring(1030)}});
    BOOST_REQUIRE(!until(m, 999));
    require_equal(until(m, 1000).value(), with_elements({}));
    require_equal(until(m, 1010).value(), with_elements({{2, dead(1010)}}));
    require_equal(until(m, 1029).value(), with_elements({{1, live(1020)}, {2, dead(1010)}}));
    require_equal(until(m, 1030).value(), m);
}

// Check a row with both a regular and a shadowable tombstone.
SEASTAR_THREAD_TEST_CASE(test_trim_shadowable_tombstone) {
    auto m = new_mutation();
    get_row(m, 1).apply(tomb(1000));
    auto regular_only = m;
    get_row(m, 1).apply(shadowable_tombstone(tomb(1010)));
    auto trimmed = trim(m, 1009).get();
    require_equal(trimmed, regular_only);
    BOOST_REQUIRE(!bool(get_row(trimmed, 1).deleted_at().is_shadowable()));
    require_equal(trim(m, 1010).get(), m);
}

// A write at time ts that replaces an entire row or collection has a tombstone
// with the timestamp ts-1. Check that a restore to ts-1 doesn't keep this
// tombstone, which would delete the old data before it was replaced.
SEASTAR_THREAD_TEST_CASE(test_trim_replacing_write) {
    constexpr api::timestamp_type ts = 1000;

    auto check_replaces = [] (const mutation& m) {
        BOOST_REQUIRE(!until(m, ts - 2));
        BOOST_REQUIRE(!until(m, ts - 1));
        require_equal(until(m, ts).value(), m);
    };

    // Alternator's PutItem. Dead cells are written only in old tables.
    auto put_item = new_mutation();
    get_row(put_item, 1).apply(row_marker(ts));
    set(put_item, 1, "m", collection(tomb(ts - 1), {{1, live(ts)}, {2, live(ts)}}));
    set(put_item, 1, "v", dead(ts - 1));
    check_replaces(put_item);

    // PutItem of an item with only a key.
    auto put_key = new_mutation();
    get_row(put_key, 1).apply(row_marker(ts));
    set(put_key, 1, "m", collection(tomb(ts - 1), {}));
    check_replaces(put_key);

    // UPDATE t SET m = {1: ..., 2: ...}. It has no row marker.
    auto update = new_mutation();
    set(update, 1, "m", collection(tomb(ts - 1), {{1, live(ts)}, {2, expiring(ts)}}));
    check_replaces(update);

    // UPDATE t SET sm = {1: ...}
    auto update_static = new_mutation();
    set_static(update_static, "sm", collection(tomb(ts - 1), {{1, live(ts)}}));
    check_replaces(update_static);

    // UPDATE t SET m = {}, v = null
    auto update_empty = new_mutation();
    set(update_empty, 1, "m", collection(tomb(ts - 1), {}));
    set(update_empty, 1, "v", dead(ts));
    check_replaces(update_empty);

    // A batch with DELETE at ts-1 and INSERT at ts, of the same row.
    auto batch_replace = new_mutation();
    get_row(batch_replace, 1).apply(tomb(ts - 1));
    get_row(batch_replace, 1).apply(row_marker(ts));
    check_replaces(batch_replace);

    // The newer part of the write can also be a tombstone.
    auto delete_twice = new_mutation();
    set(delete_twice, 1, "m", collection(tomb(ts - 1), {}));
    get_row(delete_twice, 1).apply(tomb(ts));
    check_replaces(delete_twice);
    auto shadowable = new_mutation();
    get_row(shadowable, 1).apply(tomb(ts - 1));
    get_row(shadowable, 1).apply(shadowable_tombstone(tomb(ts)));
    check_replaces(shadowable);

    // Check that a real deletion at ts-1 is kept. In a batch, a write at ts to
    // another row of the same partition doesn't matter.
    auto deletions = new_mutation();
    set(deletions, 1, "m", collection(tomb(ts - 1), {}));
    set(deletions, 2, "v", dead(ts - 1));
    get_row(deletions, 3).apply(tomb(ts - 1));
    auto batch = deletions;
    set(batch, 4, "v", live(ts));
    require_equal(until(deletions, ts - 1).value(), deletions);
    require_equal(until(batch, ts - 1).value(), deletions);
}

// Check that trimming random mutations keeps what is older than the point in
// time, and leaves nothing newer.
SEASTAR_THREAD_TEST_CASE(test_trim_random) {
    random_mutation_generator gen(random_mutation_generator::generate_counters::no, 1);
    for (int i = 0; i < 50; ++i) {
        auto m = gen();
        auto range = expected_timestamps(m);
        if (range.empty()) {
            continue;
        }
        require_equal(trim(m, range.max).get(), m);
        BOOST_REQUIRE(trim(m, range.min - 1).get().partition().empty());

        const auto middle = std::midpoint(range.min, range.max);
        // Tombstones that are exactly at `middle` may be dropped, so look only
        // at what is older.
        auto older = [&] (const mutation& m) {
            std::map<std::string, api::timestamp_type> ret;
            for_each_timestamp(m, [&] (std::string what, api::timestamp_type ts) {
                if (ts < middle) {
                    BOOST_REQUIRE(ret.emplace(std::move(what), ts).second);
                }
            });
            return ret;
        };
        auto trimmed = trim(m, middle).get();
        BOOST_REQUIRE_LE(expected_timestamps(trimmed).max, middle);
        BOOST_REQUIRE(older(trimmed) == older(m));
        // What is left has the original values.
        require_equal(trimmed + m, m);

        // Splitting by time, and then merging, loses only what is dropped
        // because a write is exactly at `middle`.
        auto newer = trim(m, api::max_timestamp, middle).get();
        BOOST_REQUIRE_GT(expected_timestamps(newer).min, middle);
        std::map<std::string, api::timestamp_type> expected, actual;
        for_each_timestamp(m, [&] (std::string what, api::timestamp_type ts) {
            if (ts > middle) {
                expected.emplace(std::move(what), ts);
            }
        });
        for_each_timestamp(newer, [&] (std::string what, api::timestamp_type ts) { actual.emplace(std::move(what), ts); });
        BOOST_REQUIRE(actual == expected);
        BOOST_REQUIRE(trim(m, middle, middle).get().partition().empty());
        require_equal(newer + m, m);
    }
}

// Check the lowest and the highest possible points in time.
SEASTAR_THREAD_TEST_CASE(test_trim_extreme_times) {
    auto lowest = new_mutation();
    set(lowest, 1, "v", live(api::min_timestamp));
    auto m = lowest;
    set(m, 1, "m", collection(tomb(api::max_timestamp - 1), {{1, live(api::max_timestamp)}}));

    BOOST_REQUIRE(trim(m, api::missing_timestamp).get().partition().empty());
    BOOST_REQUIRE(!until(m, api::missing_timestamp));
    require_equal(trim(m, api::min_timestamp).get(), lowest);
    // This collection was replaced at max_timestamp.
    require_equal(trim(m, api::max_timestamp - 1).get(), lowest);
    require_equal(trim(m, api::max_timestamp).get(), m);
}

// Check that writes of an older schema version are converted to the columns
// that the table has now.
SEASTAR_THREAD_TEST_CASE(test_unfreeze_until_converts) {
    auto old_schema = trim_schema();
    auto m = new_mutation();
    set(m, 1, "v", live(1000));
    set(m, 1, "w", live(1000));
    set(m, 1, "m", collection(tomb(999), {{1, live(1000)}}));
    set_static(m, "s", live(1000));
    set(m, 1, "v", live(1000));
    auto convert = [&] (schema_ptr s, api::timestamp_type ts = 1000) {
        return unfreeze_until(freeze(m), old_schema->get_column_mapping(), s, ts).get();
    };

    // A new schema version with the same columns.
    auto same_columns = schema_builder(old_schema).set_comment("comment").build();
    BOOST_REQUIRE(same_columns->version() != old_schema->version());
    require_equal(convert(same_columns).value(), m);

    // ALTER TABLE ADD. The new columns are first in the order of the columns,
    // so the ids of the old columns change.
    auto added = schema_builder(old_schema)
            .with_column("a", bytes_type)
            .with_column("a_static", bytes_type, column_kind::static_column)
            .build();
    auto expected = m;
    expected.upgrade(added);
    require_equal(convert(added).value(), expected);
    BOOST_REQUIRE(!convert(added, 999));

    // ALTER TABLE DROP.
    auto dropped = schema_builder(old_schema).remove_column("w", 2000).remove_column("s", 2000).build();
    mutation without(dropped, m.decorated_key());
    without.set_clustered_cell(ck(1), *dropped->get_column_definition("v"), live(1000));
    without.set_clustered_cell(ck(1), *dropped->get_column_definition("m"), collection(tomb(999), {{1, live(1000)}}));
    require_equal(convert(dropped).value(), without);
}

BOOST_AUTO_TEST_SUITE_END()
