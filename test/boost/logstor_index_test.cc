/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// combined_tests has the main function.
#undef SEASTAR_TESTING_MAIN

#include <boost/test/unit_test.hpp>

#include "replica/logstor/types.hh"
#include <seastar/testing/thread_test_case.hh>

#include "replica/logstor/index.hh"
#include "replica/logstor/key_utils.hh"
#include "replica/logstor/single_row_partition.hh"
#include "db/cache_tracker.hh"
#include <seastar/core/on_internal_error.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <algorithm>
#include <array>
#include <limits>
#include <map>
#include <variant>
#include "schema/schema_builder.hh"
#include "test/lib/log.hh"
#include "test/lib/logstor_test_utils.hh"
#include "test/lib/mutation_assertions.hh"
#include "utils/signed_size.hh"

using namespace replica::logstor;
using namespace tests::logstor;

BOOST_AUTO_TEST_SUITE(logstor_index_test)

namespace {

schema_ptr make_logstor_schema() {
    return schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();
}

dht::decorated_key make_decorated_key(const schema& schema, sstring pk) {
    return dht::decorate_key(schema, partition_key::from_single_value(schema, serialized(std::move(pk))));
}

primary_index_key make_primary_index_key(const schema& schema, sstring pk) {
    return primary_index_key{make_decorated_key(schema, std::move(pk))};
}

primary_index_key make_fixed_token_key(const schema& schema, int64_t token, sstring pk) {
    auto pkey = partition_key::from_single_value(schema, serialized(pk));
    auto dk = dht::decorated_key(dht::token::from_int64(token), std::move(pkey));
    return primary_index_key{dk};
}

index_entry make_index_entry(uint32_t segment, uint32_t offset, uint32_t size, api::timestamp_type timestamp) {
    return index_entry{
        .location = record_location{
            .segment = log_segment_id{segment},
            .offset = offset,
            .size = size,
        },
        .timestamp = timestamp,
    };
}

mutation make_mutation(schema_ptr schema, sstring pk, sstring value) {
    auto key = partition_key::from_single_value(*schema, serialized(std::move(pk)));
    auto dk = dht::decorate_key(*schema, key);
    mutation m(schema, dk);
    auto ts = api::timestamp_type(1);
    auto& row = m.partition().clustered_row(*schema, clustering_key::make_empty());
    row.apply(row_marker(ts));
    const auto& v_def = *schema->get_column_definition("v");
    row.cells().apply(*schema, v_def, atomic_cell::make_live(*v_def.type, ts, serialized(std::move(value))));
    return m;
}

void populate(primary_index& index, const primary_index_key& key, const mutation& m) {
    auto where = lookup_guarded_location(index, key, *m.schema());
    BOOST_REQUIRE(where);
    BOOST_REQUIRE(index.populate_cache(where->guard, key, where->location, m.schema(), m.key(), to_single_row_partition(mutation(m))));
}

mutation lookup_mutation(primary_index& index, const primary_index_key& key, schema_ptr schema) {
    auto result = index.lookup_for_read(key, *schema, use_cache::yes);
    BOOST_REQUIRE(result);
    auto* cached = std::get_if<keyed_single_row_partition>(&*result);
    BOOST_REQUIRE(cached);
    return to_mutation(std::move(schema), std::move(cached->key), std::move(cached->partition));
}

mutation_partition lookup(primary_index& index, const primary_index_key& key, schema_ptr schema) {
    return std::move(lookup_mutation(index, key, std::move(schema)).partition());
}

bool lookup_exists(primary_index& index, const primary_index_key& key, schema_ptr schema) {
    auto result = index.lookup_for_read(key, *schema, use_cache::yes);
    BOOST_REQUIRE(result);
    return std::holds_alternative<keyed_single_row_partition>(*result);
}

bool evict_one(shared_logstor_cache& cache) {
    return cache.shared_tracker.region().evict_some() == seastar::memory::reclaiming_result::reclaimed_something;
}

std::vector<primary_index_key> insert_same_token_keys(primary_index& index, const schema& schema, int64_t token, int start, int count) {
    std::vector<primary_index_key> keys;
    keys.reserve(count);
    for (int i = 0; i < count; ++i) {
        auto key = make_fixed_token_key(schema, token, format("fixed-pk-{:06d}", start + i));
        auto outcome = index.insert(key, make_index_entry(500 + i, i * 8, 8, 1));
        BOOST_REQUIRE(outcome.inserted() && !outcome.previous_entry);
        keys.push_back(std::move(key));
    }
    return keys;
}

}

// Checks that the index key hashes the internal representation of the partition key and keeps its token.
SEASTAR_THREAD_TEST_CASE(test_logstor_index_key_hashes_key_representation) {
    auto schema = make_logstor_schema();
    auto dk0 = make_decorated_key(*schema, "pk0");
    auto dk1 = make_decorated_key(*schema, "pk1");

    auto key0 = primary_index_key(dk0);
    BOOST_REQUIRE_EQUAL(key0.token(), dk0.token());
    BOOST_REQUIRE(key0.hash() == compute_key_hash(dk0.key().representation()));
    BOOST_REQUIRE(key0 == primary_index_key(dk0));

    auto key1 = primary_index_key(dk1);
    BOOST_REQUIRE(key1.hash() != key0.hash());
    BOOST_REQUIRE(key1 != key0);
}

// Checks that primary_index accounting callbacks track live bytes and the record size histogram
// across inserts, overwrites, relocations, erases, range erases, and clear().
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_space_accounting) {
    auto schema = make_logstor_schema();
    struct accounting_subscriber : space_accounting_subscriber {
        utils::signed_size_t live_bytes = 0;
        size_t add_calls = 0;
        size_t free_calls = 0;
        size_t move_calls = 0;
        std::vector<record_location> added_locations;
        std::vector<record_location> freed_locations;

        bool is_live(record_location loc) const {
            return std::count(added_locations.begin(), added_locations.end(), loc)
                 > std::count(freed_locations.begin(), freed_locations.end(), loc);
        }

        size_t live_location_count() const {
            return std::count_if(added_locations.begin(), added_locations.end(), [&] (record_location loc) {
                return is_live(loc);
            });
        }

        // Returns the counts of the live records by size, in the buckets of the record size
        // histogram.
        std::vector<int64_t> live_size_buckets() const {
            auto live = added_locations;
            for (auto loc : freed_locations) {
                live.erase(std::ranges::find(live, loc));
            }
            utils::estimated_histogram sizes(record_size_bucket_count);
            for (auto loc : live) {
                sizes.add(loc.size);
            }
            return sizes.get_buckets();
        }

        void on_add_record(record_location loc) noexcept override {
            live_bytes += loc.size;
            ++add_calls;
            added_locations.push_back(loc);
        }

        void on_free_record(record_location loc) noexcept override {
            live_bytes -= loc.size;
            ++free_calls;
            BOOST_REQUIRE(is_live(loc));
            freed_locations.push_back(loc);
        }

        void on_move_record(record_location from, record_location to) noexcept override {
            live_bytes += utils::signed_size_t(to.size) - utils::signed_size_t(from.size);
            ++move_calls;
            BOOST_REQUIRE(is_live(from));
            freed_locations.push_back(from);
            added_locations.push_back(to);
        }
    } accounting;

    primary_index index(schema, accounting, nullptr, false);

    // No frame size goes to the bucket of the values above the last offset.
    BOOST_REQUIRE_GE(index.record_sizes().get_bucket_offsets().back(), int64_t(std::numeric_limits<decltype(record_location::size)>::max()));

    // The index counts the bytes of the records it points at for the table it belongs to, which is
    // the same number the subscriber accumulates, so the two must agree after every operation.
    // The record size histogram of the index must also count the sizes of the live records that
    // the subscriber has.
    auto check_live_bytes = [&] (utils::signed_size_t expected) {
        BOOST_REQUIRE_EQUAL(accounting.live_bytes, expected);
        BOOST_REQUIRE_EQUAL(index.get_usage().live_record_bytes, uint64_t(expected));
        BOOST_REQUIRE(std::ranges::equal(index.record_sizes().get_buckets(), accounting.live_size_buckets()));
    };

    const auto pk0 = make_primary_index_key(*schema, "pk0");
    const auto pk1 = make_primary_index_key(*schema, "pk1");
    const auto pk2 = make_primary_index_key(*schema, "pk2");

    const record_location loc0{.segment = log_segment_id{1}, .offset = 0, .size = 11};
    const record_location loc0_old{.segment = log_segment_id{1}, .offset = 16, .size = 7};
    const record_location loc1{.segment = log_segment_id{2}, .offset = 0, .size = 17};
    const record_location loc2{.segment = log_segment_id{3}, .offset = 0, .size = 13};
    const record_location loc3{.segment = log_segment_id{4}, .offset = 0, .size = 19};
    const record_location loc4{.segment = log_segment_id{5}, .offset = 0, .size = 23};
    const record_location loc5{.segment = log_segment_id{6}, .offset = 0, .size = 29};

    // insert(pk0, loc0): new entry, succeeds, no previous entry to free  →  {pk0: loc0}
    auto outcome0 = index.insert(pk0, index_entry{.location = loc0, .timestamp = api::timestamp_type(10)});
    BOOST_REQUIRE(outcome0.inserted());
    BOOST_REQUIRE(!outcome0.previous_entry);
    check_live_bytes(utils::signed_size_t(loc0.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 0u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 1);
    BOOST_REQUIRE(accounting.is_live(loc0));

    // insert(pk0, loc0_old): older timestamp, rejected, no accounting change  →  {pk0: loc0}
    auto outcome_old = index.insert(pk0, index_entry{.location = loc0_old, .timestamp = api::timestamp_type(9)});
    BOOST_REQUIRE(outcome_old.result == primary_index::insert_result::superseded);
    BOOST_REQUIRE(outcome_old.previous_entry);
    BOOST_REQUIRE(outcome_old.previous_entry->location == loc0);
    BOOST_REQUIRE_EQUAL(outcome_old.previous_entry->timestamp, api::timestamp_type(10));
    check_live_bytes(utils::signed_size_t(loc0.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 0u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 1);
    BOOST_REQUIRE(accounting.is_live(loc0));

    // insert(pk0, loc1): newer timestamp, replaces loc0, old location freed via accounting  →  {pk0: loc1}
    auto outcome1 = index.insert(pk0, index_entry{.location = loc1, .timestamp = api::timestamp_type(11)});
    BOOST_REQUIRE(outcome1.inserted());
    BOOST_REQUIRE(outcome1.previous_entry);
    BOOST_REQUIRE(outcome1.previous_entry->location == loc0);
    BOOST_REQUIRE_EQUAL(outcome1.previous_entry->timestamp, api::timestamp_type(10));
    check_live_bytes(utils::signed_size_t(loc1.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 2u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 1);
    BOOST_REQUIRE(accounting.is_live(loc1));
    BOOST_REQUIRE(!accounting.is_live(loc0));
    BOOST_REQUIRE(accounting.added_locations.back() == loc1);
    BOOST_REQUIRE(accounting.freed_locations.back() == loc0);

    // insert(pk1, loc2): new key, succeeds, adds to live bytes  →  {pk0: loc1, pk1: loc2}
    auto outcome2 = index.insert(pk1, index_entry{.location = loc2, .timestamp = api::timestamp_type(7)});
    BOOST_REQUIRE(outcome2.inserted());
    BOOST_REQUIRE(!outcome2.previous_entry);
    check_live_bytes(utils::signed_size_t(loc1.size + loc2.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 3u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 2);
    BOOST_REQUIRE(accounting.is_live(loc1));
    BOOST_REQUIRE(accounting.is_live(loc2));

    // erase(pk1, loc1): location mismatch, returns false, no accounting change  →  {pk0: loc1, pk1: loc2}
    BOOST_REQUIRE(!index.erase(pk1, loc1));
    check_live_bytes(utils::signed_size_t(loc1.size + loc2.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 3u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 2);

    // update_record_location(pk0, loc1 -> loc3): old location matches, succeeds, moves the record from loc1 to loc3  →  {pk0: loc3, pk1: loc2}
    BOOST_REQUIRE(index.update_record_location(pk0, loc1, loc3));
    check_live_bytes(utils::signed_size_t(loc2.size + loc3.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 3u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.move_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 2);
    BOOST_REQUIRE(accounting.is_live(loc2));
    BOOST_REQUIRE(accounting.is_live(loc3));
    BOOST_REQUIRE(!accounting.is_live(loc1));
    BOOST_REQUIRE(accounting.added_locations.back() == loc3);
    BOOST_REQUIRE(accounting.freed_locations.back() == loc1);

    // update_record_location(pk0, loc1 -> loc4): old location no longer current, fails, no accounting change  →  {pk0: loc3, pk1: loc2}
    BOOST_REQUIRE(!index.update_record_location(pk0, loc1, loc4));
    check_live_bytes(utils::signed_size_t(loc2.size + loc3.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 3u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.move_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 2);

    // erase(pk1, loc2): location matches, succeeds, frees loc2  →  {pk0: loc3}
    BOOST_REQUIRE(index.erase(pk1, loc2));
    check_live_bytes(utils::signed_size_t(loc3.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 3u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 2u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 1);
    BOOST_REQUIRE(accounting.is_live(loc3));
    BOOST_REQUIRE(!accounting.is_live(loc2));
    BOOST_REQUIRE(accounting.freed_locations.back() == loc2);

    // insert(pk1, loc4): new entry for pk1 (previously erased), succeeds  →  {pk0: loc3, pk1: loc4}
    auto outcome4 = index.insert(pk1, index_entry{.location = loc4, .timestamp = api::timestamp_type(12)});
    BOOST_REQUIRE(outcome4.inserted());
    BOOST_REQUIRE(!outcome4.previous_entry);
    // insert(pk2, loc5): new key, succeeds  →  {pk0: loc3, pk1: loc4, pk2: loc5}
    auto outcome5 = index.insert(pk2, index_entry{.location = loc5, .timestamp = api::timestamp_type(13)});
    BOOST_REQUIRE(outcome5.inserted());
    BOOST_REQUIRE(!outcome5.previous_entry);
    check_live_bytes(utils::signed_size_t(loc3.size + loc4.size + loc5.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 5u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 2u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 3);

    // range erase pk1: removes pk1 entry (loc4), frees via accounting  →  {pk0: loc3, pk2: loc5}
    dht::token_range pk1_range(
            std::optional(interval_bound(pk1.token(), true)),
            std::optional(interval_bound(pk1.token(), true)));
    index.erase(pk1_range).get();
    check_live_bytes(utils::signed_size_t(loc3.size + loc5.size));
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 5u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 3u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 2);
    BOOST_REQUIRE(!accounting.is_live(loc4));
    BOOST_REQUIRE(accounting.is_live(loc3));
    BOOST_REQUIRE(accounting.is_live(loc5));
    BOOST_REQUIRE(accounting.freed_locations.back() == loc4);

    // clear(): removes all remaining entries (pk0->loc3, pk2->loc5), all freed  →  {}
    index.clear().get();
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 0u);
    check_live_bytes(0);
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 5u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 5u);
    BOOST_REQUIRE_EQUAL(accounting.move_calls, 1u);
    BOOST_REQUIRE_EQUAL(accounting.live_location_count(), 0);
    BOOST_REQUIRE_EQUAL(accounting.freed_locations.size(), 6u);
}

// replace_if() replaces the index value of a key only when the index still holds the expected
// value. A replace frees the old location and adds the new one in the space accounting, and it
// evicts the cached partition, because the partition belongs to the old record.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_replace_if_replaces_only_the_expected_value) {
    auto schema = make_logstor_schema();
    struct : space_accounting_subscriber {
        std::vector<record_location> added;
        std::vector<record_location> freed;

        void on_add_record(record_location location) noexcept override {
            added.push_back(location);
        }
        void on_free_record(record_location location) noexcept override {
            freed.push_back(location);
        }
        void on_move_record(record_location, record_location) noexcept override {
        }
    } accounting;
    shared_logstor_cache cache;
    primary_index index(schema, accounting, &cache.logstor_tracker, true);

    const auto key = make_primary_index_key(*schema, "pk0");
    const auto other_key = make_primary_index_key(*schema, "pk1");
    const auto stored = make_index_entry(1, 0, 10, 1);
    const auto replacement = make_index_entry(2, 0, 12, 1);

    BOOST_REQUIRE(!index.replace_if(key, stored, replacement));
    BOOST_REQUIRE(!index.find(key));

    BOOST_REQUIRE(index.insert(key, stored).inserted());
    populate(index, key, make_mutation(schema, "pk0", "v0"));
    BOOST_REQUIRE(lookup_exists(index, key, schema));

    // The expected value has another location, another timestamp or another key.
    BOOST_REQUIRE(!index.replace_if(key, make_index_entry(1, 16, 10, 1), replacement));
    BOOST_REQUIRE(!index.replace_if(key, make_index_entry(1, 0, 10, 2), replacement));
    BOOST_REQUIRE(!index.replace_if(other_key, stored, replacement));
    BOOST_REQUIRE(index.find(key) == stored);
    BOOST_REQUIRE(lookup_exists(index, key, schema));
    BOOST_REQUIRE(accounting.freed.empty());

    BOOST_REQUIRE(index.replace_if(key, stored, replacement));
    BOOST_REQUIRE(index.find(key) == replacement);
    BOOST_REQUIRE(!lookup_exists(index, key, schema));
    BOOST_REQUIRE(accounting.freed == std::vector{stored.location});
    BOOST_REQUIRE(accounting.added == (std::vector{stored.location, replacement.location}));
    BOOST_REQUIRE_EQUAL(index.get_usage().live_record_bytes, replacement.location.size);
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 1u);
}

// find_guarded() returns the index value of a key with a read guard, and await_read_guards() waits
// until the guard is destroyed.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_find_guarded_holds_a_read_guard) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    const auto key = make_primary_index_key(*schema, "pk0");
    const auto entry = make_index_entry(1, 0, 10, 1);

    BOOST_REQUIRE(!index.find_guarded(key));

    BOOST_REQUIRE(index.insert(key, entry).inserted());
    auto found = index.find_guarded(key);
    BOOST_REQUIRE(found);
    BOOST_REQUIRE(found->entry == entry);

    auto guards_released = index.await_read_guards();
    BOOST_REQUIRE(!guards_released.available());
    found.reset();
    guards_released.get();
}

// insert() changes nothing when the index holds an entry with the same timestamp, and reports the
// tie, because only the content of the two records shows which one to keep.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_insert_reports_an_equal_timestamp) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    const auto key = make_primary_index_key(*schema, "pk0");
    const auto stored = make_index_entry(1, 0, 10, 1);
    const auto tied = make_index_entry(2, 0, 12, 1);
    const auto newer = make_index_entry(3, 0, 14, 2);

    BOOST_REQUIRE(index.insert(key, stored).inserted());

    const auto outcome = index.insert(key, tied);
    BOOST_REQUIRE(outcome.result == primary_index::insert_result::tied);
    BOOST_REQUIRE(outcome.previous_entry == stored);
    BOOST_REQUIRE(index.find(key) == stored);

    BOOST_REQUIRE(index.insert(key, newer).inserted());
    BOOST_REQUIRE(index.insert(key, tied).result == primary_index::insert_result::superseded);
    BOOST_REQUIRE(index.find(key) == newer);
}

// Checks that range erase and clear() account for freed log locations correctly.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_range_erase_and_clear_space_accounting) {
    auto schema = make_logstor_schema();
    struct accounting_subscriber : space_accounting_subscriber {
        utils::signed_size_t live_bytes = 0;
        size_t add_calls = 0;
        size_t free_calls = 0;
        std::vector<record_location> freed_locations;

        void on_add_record(record_location loc) noexcept override {
            live_bytes += loc.size;
            ++add_calls;
        }

        void on_free_record(record_location loc) noexcept override {
            live_bytes -= loc.size;
            ++free_calls;
            freed_locations.push_back(loc);
        }

        void on_move_record(record_location from, record_location to) noexcept override {
            live_bytes += utils::signed_size_t(to.size) - utils::signed_size_t(from.size);
        }
    } accounting;

    primary_index index(schema, accounting, nullptr, false);

    auto check_live_bytes = [&] (utils::signed_size_t expected) {
        BOOST_REQUIRE_EQUAL(accounting.live_bytes, expected);
        BOOST_REQUIRE_EQUAL(index.get_usage().live_record_bytes, uint64_t(expected));
    };

    struct entry {
        primary_index_key key;
        record_location loc;
    };

    std::vector<entry> entries = {
        { make_primary_index_key(*schema, "pk0"), {.segment = log_segment_id{11}, .offset = 0, .size = 5} },
        { make_primary_index_key(*schema, "pk1"), {.segment = log_segment_id{12}, .offset = 0, .size = 7} },
        { make_primary_index_key(*schema, "pk2"), {.segment = log_segment_id{13}, .offset = 0, .size = 11} },
        { make_primary_index_key(*schema, "pk3"), {.segment = log_segment_id{14}, .offset = 0, .size = 13} },
        { make_primary_index_key(*schema, "pk4"), {.segment = log_segment_id{15}, .offset = 0, .size = 17} },
    };

    std::sort(entries.begin(), entries.end(), [&] (const entry& a, const entry& b) {
        return a.key.token() < b.key.token();
    });

    auto insert = [&] (const entry& e, api::timestamp_type ts) {
        auto outcome = index.insert(e.key, index_entry{.location = e.loc, .timestamp = ts});
        BOOST_REQUIRE(outcome.inserted());
        BOOST_REQUIRE(!outcome.previous_entry);
    };

    insert(entries[0], api::timestamp_type(10));
    insert(entries[1], api::timestamp_type(11));
    insert(entries[2], api::timestamp_type(12));
    insert(entries[3], api::timestamp_type(13));
    insert(entries[4], api::timestamp_type(14));

    BOOST_REQUIRE_EQUAL(accounting.add_calls, 5u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 0u);
    check_live_bytes(utils::signed_size_t(entries[0].loc.size + entries[1].loc.size + entries[2].loc.size + entries[3].loc.size + entries[4].loc.size));

    dht::token_range range(
            std::optional(interval_bound(entries[1].key.token(), true)),
            std::optional(interval_bound(entries[3].key.token(), true)));
    index.erase(range).get();

    BOOST_REQUIRE_EQUAL(accounting.add_calls, 5u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 3u);
    check_live_bytes(utils::signed_size_t(entries[0].loc.size + entries[4].loc.size));
    BOOST_REQUIRE(lookup_location(index, entries[0].key, *schema).has_value());
    BOOST_REQUIRE(!lookup_location(index, entries[1].key, *schema).has_value());
    BOOST_REQUIRE(!lookup_location(index, entries[2].key, *schema).has_value());
    BOOST_REQUIRE(!lookup_location(index, entries[3].key, *schema).has_value());
    BOOST_REQUIRE(lookup_location(index, entries[4].key, *schema).has_value());
    BOOST_REQUIRE_EQUAL(std::count(accounting.freed_locations.begin(), accounting.freed_locations.end(), entries[1].loc), 1);
    BOOST_REQUIRE_EQUAL(std::count(accounting.freed_locations.begin(), accounting.freed_locations.end(), entries[2].loc), 1);
    BOOST_REQUIRE_EQUAL(std::count(accounting.freed_locations.begin(), accounting.freed_locations.end(), entries[3].loc), 1);

    index.clear().get();

    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 0u);
    BOOST_REQUIRE_EQUAL(accounting.add_calls, 5u);
    BOOST_REQUIRE_EQUAL(accounting.free_calls, 5u);
    check_live_bytes(0);
    BOOST_REQUIRE_EQUAL(accounting.freed_locations.size(), 5u);
    BOOST_REQUIRE_EQUAL(std::count(accounting.freed_locations.begin(), accounting.freed_locations.end(), entries[0].loc), 1);
    BOOST_REQUIRE_EQUAL(std::count(accounting.freed_locations.begin(), accounting.freed_locations.end(), entries[4].loc), 1);
}

// A range erase resumes after each page from the key that ends it, so a page that ends inside a
// same-token bucket must resume at the right hash, neither skipping nor repeating an entry.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_range_erase_page_ends_inside_bucket) {
    auto schema = make_logstor_schema();
    struct accounting_subscriber : space_accounting_subscriber {
        std::vector<record_location> freed_locations;
        void on_add_record(record_location) noexcept override {}
        void on_free_record(record_location loc) noexcept override { freed_locations.push_back(loc); }
        void on_move_record(record_location, record_location) noexcept override {}
    } accounting;
    primary_index index(schema, accounting, nullptr, false);

    // A bucket is one LSA object and cannot hold a page of keys, so single-key tokens push the page end into it.
    constexpr size_t singles = 1000;
    constexpr size_t bucket_size = 100;
    static_assert(singles < primary_index::default_scan_batch_size);
    static_assert(singles + bucket_size > primary_index::default_scan_batch_size);

    auto single_location = [] (int64_t token) { return make_index_entry(uint32_t(10'000 + token), 0, 8, 1).location; };
    auto insert_single = [&] (int64_t token) {
        auto key = make_fixed_token_key(*schema, token, format("single-{}", token));
        BOOST_REQUIRE(index.insert(key, index_entry{.location = single_location(token), .timestamp = 1}).inserted());
        return key;
    };
    auto below = insert_single(0);
    for (int64_t t = 1; t <= int64_t(singles); ++t) {
        insert_single(t);
    }
    insert_same_token_keys(index, *schema, singles + 1, 0, bucket_size);
    auto above = insert_single(singles + 2);

    dht::token_range range(
            std::optional(interval_bound(dht::token::from_int64(1), true)),
            std::optional(interval_bound(dht::token::from_int64(singles + 1), true)));
    index.erase(range).get();

    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 2u);
    BOOST_REQUIRE(index.is_record_live(below, single_location(0)));
    BOOST_REQUIRE(index.is_record_live(above, single_location(singles + 2)));
    BOOST_REQUIRE_EQUAL(accounting.freed_locations.size(), singles + bucket_size);
    auto freed_once = [&] (record_location loc) {
        return std::ranges::count(accounting.freed_locations, loc) == 1;
    };
    for (int64_t t = 1; t <= int64_t(singles); ++t) {
        BOOST_REQUIRE(freed_once(single_location(t)));
    }
    for (size_t i = 0; i < bucket_size; ++i) {
        BOOST_REQUIRE(freed_once(make_index_entry(500 + i, i * 8, 8, 1).location));
    }
}

// The entry packs the location into bit-fields, so the largest location must come back intact.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_packed_location_limits) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);
    const auto key = make_primary_index_key(*schema, "pk0");
    const record_location largest{.segment = log_segment_id{uint32_t(max_indexed_segment_count - 1)},
            .offset = uint32_t(max_indexed_segment_size - indexed_offset_unit), .size = uint32_t(max_indexed_segment_size - 1)};

    BOOST_REQUIRE(index.insert(key, index_entry{.location = largest, .timestamp = 1}).inserted());
    BOOST_REQUIRE(index.is_record_live(key, largest));
    index.clear().get();
}

// The `memory_usage` of an index counts the nodes and entries of the B+tree, and its
// `entries_memory_usage` counts the entries alone, so the first has to be the larger of the two, and
// it has to follow the index up and back down. The tree frees its last leaf with its last key, so
// after clear(), and after the erase of the only key, the index holds nothing.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_memory_usage) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    // The tree builds its root on the first insert, so an untouched index holds nothing.
    BOOST_REQUIRE_EQUAL(index.get_usage().entries_memory_usage, 0u);
    BOOST_REQUIRE_EQUAL(index.get_usage().memory_usage, 0u);

    constexpr size_t key_count = 2000;
    std::vector<primary_index_key> keys;
    keys.reserve(key_count);
    for (size_t i = 0; i < key_count; ++i) {
        keys.push_back(make_primary_index_key(*schema, format("pk{:06d}", i)));
    }

    for (size_t i = 0; i < key_count; ++i) {
        BOOST_REQUIRE(index.insert(keys[i], index_entry{
                .location = record_location{.segment = log_segment_id{1}, .offset = uint32_t(i * 64), .size = 32},
                .timestamp = api::timestamp_type(i + 1)}).inserted());
    }
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, key_count);

    const size_t entries = index.get_usage().entries_memory_usage;
    const size_t allocated = index.get_usage().memory_usage;
    BOOST_REQUIRE_GT(entries, 0u);
    BOOST_REQUIRE_GT(allocated, entries);
    testlog.info("primary index over {} keys: entries {} bytes, allocated {} bytes", key_count, entries, allocated);

    for (size_t i = 0; i < key_count / 2; ++i) {
        BOOST_REQUIRE(index.erase(keys[i],
                record_location{.segment = log_segment_id{1}, .offset = uint32_t(i * 64), .size = 32}));
    }
    BOOST_REQUIRE_LT(index.get_usage().entries_memory_usage, entries);
    BOOST_REQUIRE_LT(index.get_usage().memory_usage, allocated);
    BOOST_REQUIRE_GT(index.get_usage().memory_usage, index.get_usage().entries_memory_usage);

    index.clear().get();
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 0u);
    BOOST_REQUIRE_EQUAL(index.get_usage().entries_memory_usage, 0u);
    BOOST_REQUIRE_EQUAL(index.get_usage().memory_usage, 0u);

    primary_index one_key(schema, noop_space_accounting, nullptr, false);
    const auto location = record_location{.segment = log_segment_id{1}, .offset = 0, .size = 32};
    BOOST_REQUIRE(one_key.insert(keys[0], index_entry{.location = location, .timestamp = 1}).inserted());
    BOOST_REQUIRE_GT(one_key.get_usage().memory_usage, 0u);
    BOOST_REQUIRE(one_key.erase(keys[0], location));
    BOOST_REQUIRE_EQUAL(one_key.get_usage().memory_usage, 0u);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_cache_invalidation_and_eviction) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key0 = make_primary_index_key(*schema, "pk0");
    auto key1 = make_primary_index_key(*schema, "pk1");
    auto key2 = make_primary_index_key(*schema, "pk2");
    auto key3 = make_primary_index_key(*schema, "pk3");

    BOOST_REQUIRE(!index.insert(key0, make_index_entry(1, 0, 10, 1)).previous_entry);
    BOOST_REQUIRE(!index.insert(key1, make_index_entry(1, 16, 10, 1)).previous_entry);
    BOOST_REQUIRE(!index.insert(key2, make_index_entry(1, 32, 10, 1)).previous_entry);
    BOOST_REQUIRE(!index.insert(key3, make_index_entry(1, 48, 10, 1)).previous_entry);

    auto mut0 = make_mutation(schema, "pk0", "v0");
    auto mut1 = make_mutation(schema, "pk1", "v1");
    auto mut2 = make_mutation(schema, "pk2", "v2");
    auto mut3 = make_mutation(schema, "pk3", "v3");

    populate(index, key0, mut0);
    populate(index, key1, mut1);
    populate(index, key2, mut2);

    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_insertions, 3);
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_evictions, 0);
    BOOST_REQUIRE(lookup_exists(index, key0, schema));
    BOOST_REQUIRE(lookup_exists(index, key1, schema));
    BOOST_REQUIRE(lookup_exists(index, key2, schema));

    assert_that(schema, lookup(index, key0, schema)).is_equal_to(mut0.partition());

    auto outcome1 = index.insert(key1, make_index_entry(2, 16, 12, 2));
    BOOST_REQUIRE(outcome1.inserted());
    BOOST_REQUIRE(outcome1.previous_entry);
    BOOST_REQUIRE(!lookup_exists(index, key1, schema));

    auto outcome2 = index.insert(key2, make_index_entry(2, 32, 12, 2));
    BOOST_REQUIRE(outcome2.inserted());
    BOOST_REQUIRE(outcome2.previous_entry);
    BOOST_REQUIRE(!lookup_exists(index, key2, schema));

    auto outcome0 = index.insert(key0, make_index_entry(3, 0, 14, 0));
    BOOST_REQUIRE(outcome0.result == primary_index::insert_result::superseded);
    BOOST_REQUIRE(outcome0.previous_entry);
    BOOST_REQUIRE(lookup_exists(index, key0, schema));

    BOOST_REQUIRE(index.erase(key1, make_index_entry(1, 16, 10, 1).location) == false);
    BOOST_REQUIRE(index.erase(key1, make_index_entry(2, 16, 12, 2).location));
    BOOST_REQUIRE(!lookup_location(index, key1, *schema));

    populate(index, key2, mut2);
    populate(index, key3, mut3);

    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_insertions, 5);
    BOOST_REQUIRE(lookup_exists(index, key0, schema));
    BOOST_REQUIRE(lookup_exists(index, key2, schema));
    BOOST_REQUIRE(lookup_exists(index, key3, schema));

    BOOST_REQUIRE(lookup_exists(index, key2, schema));
    BOOST_REQUIRE(lookup_exists(index, key3, schema));

    auto evictions_before = cache.shared_tracker.get_stats().partition_evictions;
    BOOST_REQUIRE(evict_one(cache));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_evictions, evictions_before + 1);

    auto cached_after_eviction = int(lookup_exists(index, key0, schema))
        + int(lookup_location(index, key2, *schema) && lookup_exists(index, key2, schema))
        + int(lookup_exists(index, key3, schema));
    BOOST_REQUIRE_EQUAL(cached_after_eviction, 2);

    populate(index, key0, mut0);
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_insertions, 6);
    assert_that(schema, lookup(index, key0, schema)).is_equal_to(mut0.partition());

    BOOST_REQUIRE(index.erase(key2, make_index_entry(2, 32, 12, 2).location));
    BOOST_REQUIRE(!lookup_location(index, key2, *schema));

    BOOST_REQUIRE(lookup_location(index, key0, *schema));
    BOOST_REQUIRE(lookup_location(index, key3, *schema));

    index.clear().get();
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 0u);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_drain_cache_preserves_index_entries) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key0 = make_primary_index_key(*schema, "pk0");
    auto key1 = make_primary_index_key(*schema, "pk1");

    BOOST_REQUIRE(!index.insert(key0, make_index_entry(1, 0, 10, 1)).previous_entry);
    BOOST_REQUIRE(!index.insert(key1, make_index_entry(1, 16, 10, 1)).previous_entry);

    auto mut0 = make_mutation(schema, "pk0", "v0");
    auto mut1 = make_mutation(schema, "pk1", "v1");
    populate(index, key0, mut0);
    populate(index, key1, mut1);

    BOOST_REQUIRE(lookup_exists(index, key0, schema));
    BOOST_REQUIRE(lookup_exists(index, key1, schema));

    index.drain_cache().get();

    BOOST_REQUIRE(lookup_location(index, key0, *schema));
    BOOST_REQUIRE(lookup_location(index, key1, *schema));
    BOOST_REQUIRE(!lookup_exists(index, key0, schema));
    BOOST_REQUIRE(!lookup_exists(index, key1, schema));
}

// Checks that the destructor of the index evicts the cached partitions of its entries, so that an
// index can be destroyed without drain_cache() first.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_destructor_evicts_cached_partitions) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    std::optional<primary_index> index(std::in_place, schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key0 = make_primary_index_key(*schema, "pk0");
    auto key1 = make_primary_index_key(*schema, "pk1");
    BOOST_REQUIRE(index->insert(key0, make_index_entry(1, 0, 10, 1)).inserted());
    BOOST_REQUIRE(index->insert(key1, make_index_entry(1, 16, 10, 1)).inserted());
    populate(*index, key0, make_mutation(schema, "pk0", "v0"));
    populate(*index, key1, make_mutation(schema, "pk1", "v1"));

    const auto& stats = cache.shared_tracker.get_stats();
    BOOST_REQUIRE_EQUAL(stats.partitions, 2u);
    const auto removals_before = stats.partition_removals;

    index.reset();

    BOOST_REQUIRE_EQUAL(stats.partitions, 0u);
    BOOST_REQUIRE_EQUAL(stats.partition_removals, removals_before + 2);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_cache_survives_index_rebalancing) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    constexpr int64_t fixed_token = 7;
    auto hot_keys = insert_same_token_keys(index, *schema, fixed_token, 0, 24);

    std::vector<mutation> hot_mutations;
    hot_mutations.reserve(hot_keys.size());
    for (size_t i = 0; i < hot_keys.size(); ++i) {
        auto m = make_mutation(schema, format("fixed-pk-{:06d}", i), format("v{}", i));
        populate(index, hot_keys[i], m);
        hot_mutations.push_back(std::move(m));
    }

    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_insertions, hot_keys.size());

    // Touch all cached entries first, then insert and erase keys of the same token, so that the
    // tree splits and merges nodes around the cached entries.
    for (size_t i = 0; i < hot_keys.size(); ++i) {
        assert_that(schema, lookup(index, hot_keys[i], schema)).is_equal_to(hot_mutations[i].partition());
    }

    auto grown_keys = insert_same_token_keys(index, *schema, fixed_token, 10'000, 96);
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, hot_keys.size() + grown_keys.size());

    for (int i = 0; i < 48; ++i) {
        BOOST_REQUIRE(index.erase(grown_keys[i], make_index_entry(500 + i, i * 8, 8, 1).location));
    }

    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, hot_keys.size() + grown_keys.size() - 48);

    for (size_t i = 0; i < hot_keys.size(); ++i) {
        BOOST_REQUIRE(lookup_exists(index, hot_keys[i], schema));
        assert_that(schema, lookup(index, hot_keys[i], schema)).is_equal_to(hot_mutations[i].partition());
    }

    auto evictions_before = cache.shared_tracker.get_stats().partition_evictions;
    for (size_t i = 0; i < hot_keys.size(); ++i) {
        BOOST_REQUIRE(evict_one(cache));
    }
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_evictions, evictions_before + hot_keys.size());

    auto insertions_before_repopulate = cache.shared_tracker.get_stats().partition_insertions;
    for (size_t i = 0; i < hot_keys.size(); ++i) {
        populate(index, hot_keys[i], hot_mutations[i]);
    }
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_insertions, insertions_before_repopulate + hot_keys.size());

    for (size_t i = 0; i < hot_keys.size(); ++i) {
        BOOST_REQUIRE(lookup_location(index, hot_keys[i], *schema));
        assert_that(schema, lookup(index, hot_keys[i], schema)).is_equal_to(hot_mutations[i].partition());
    }

    BOOST_REQUIRE(lookup_location(index, grown_keys.back(), *schema));
    index.drain_cache().get();
}

// The index holds each key as an element of its own in the tree, so the keys of one token have no
// limit. The test puts on one token more keys than one LSA object can hold as one array of
// entries, and a few keys on the tokens before and after it.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_takes_many_keys_of_one_token) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    constexpr int64_t token = 1000;
    constexpr int key_count = 10000;
    const auto location_of = [] (int i) { return make_index_entry(500 + i, uint32_t(i) * 8, 8, 1).location; };
    const auto token_range = dht::token_range::make_singular(dht::token::from_int64(token));

    auto keys = insert_same_token_keys(index, *schema, token, 0, key_count);
    auto keys_before = insert_same_token_keys(index, *schema, token - 1, 20000, 3);
    auto keys_after = insert_same_token_keys(index, *schema, token + 1, 30000, 3);
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, size_t(key_count) + 6);

    for (int i = 0; i < key_count; ++i) {
        BOOST_REQUIRE(lookup_location(index, keys[i], *schema) == location_of(i));
    }
    BOOST_REQUIRE(!lookup_location(index, make_fixed_token_key(*schema, token, "absent"), *schema));

    // A scan of the token visits all its keys in index order, and no key of another token. A batch
    // holds at most the number of entries that the scan asks for, also inside the run.
    const auto scan_token = [&] {
        constexpr size_t max_entries = 64;
        size_t visited = 0;
        size_t batch_entries = 0;
        std::optional<primary_index_key> last;
        auto scan = index.scan(token_range);
        while (auto batch = scan.next_batch(max_entries, [&] (const primary_index::scanned_entry& e) {
            BOOST_REQUIRE_EQUAL(e.key().token(), dht::token::from_int64(token));
            if (last) {
                BOOST_REQUIRE((*last <=> e.key()) < 0);
            }
            last = e.key();
            ++visited;
            ++batch_entries;
        })) {
            BOOST_REQUIRE_LE(batch_entries, max_entries);
            BOOST_REQUIRE_EQUAL(batch->ends_inside_run, visited < size_t(index.get_usage().key_count) - 6);
            batch_entries = 0;
        }
        return visited;
    };
    BOOST_REQUIRE_EQUAL(scan_token(), size_t(key_count));

    // An overwrite changes the entry of its key only, and an older entry changes nothing.
    const auto new_location = make_index_entry(9000, 0, 16, 2).location;
    auto overwritten = index.insert(keys[7], make_index_entry(9000, 0, 16, 2));
    BOOST_REQUIRE(overwritten.inserted());
    BOOST_REQUIRE(overwritten.previous_entry && overwritten.previous_entry->location == location_of(7));
    BOOST_REQUIRE(!index.insert(keys[7], make_index_entry(9001, 0, 16, 1)).inserted());
    BOOST_REQUIRE(lookup_location(index, keys[7], *schema) == new_location);
    BOOST_REQUIRE(lookup_location(index, keys[6], *schema) == location_of(6));
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, size_t(key_count) + 6);

    // Erases every other key, and compacts the region, which moves the nodes that hold the keys.
    for (int i = 1; i < key_count; i += 2) {
        BOOST_REQUIRE(index.erase(keys[i], i == 7 ? new_location : location_of(i)));
    }
    logalloc::shard_tracker().full_compaction();
    for (int i = 0; i < key_count; ++i) {
        if (i % 2 == 1) {
            BOOST_REQUIRE(!lookup_location(index, keys[i], *schema));
        } else {
            BOOST_REQUIRE(lookup_location(index, keys[i], *schema) == location_of(i));
        }
    }
    BOOST_REQUIRE_EQUAL(scan_token(), size_t(key_count / 2));

    // An erase of the token takes all its keys, and leaves the keys of the tokens next to it.
    index.erase(token_range).get();
    BOOST_REQUIRE_EQUAL(scan_token(), 0u);
    BOOST_REQUIRE_EQUAL(index.get_usage().key_count, 6u);
    for (const auto& key : keys_before) {
        BOOST_REQUIRE(lookup_location(index, key, *schema));
    }
    for (const auto& key : keys_after) {
        BOOST_REQUIRE(lookup_location(index, key, *schema));
    }
}

// Returns a visit that counts the entries of a batch into `count`, for the scan tests that look
// only at what a batch covered.
static auto count_visit(size_t& count) {
    return [&count] (const primary_index::scanned_entry&) { ++count; };
}

// A range that holds no token has no bounds, and the index reads nothing in it and erases nothing
// in it, also when the index holds a key at the token that the range ends at or starts after.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_range_that_holds_no_token) {
    const auto raw_token_range = [] (int64_t first, bool first_inclusive, int64_t last, bool last_inclusive) {
        return dht::token_range::make({dht::token::from_int64(first), first_inclusive}, {dht::token::from_int64(last), last_inclusive});
    };
    BOOST_REQUIRE(!raw_token_bounds::of(raw_token_range(10, false, 11, false)));
    BOOST_REQUIRE(!raw_token_bounds::of(raw_token_range(20, true, 10, true)));
    BOOST_REQUIRE(!raw_token_bounds::of(dht::token_range::make_starting_with({dht::token::from_int64(std::numeric_limits<int64_t>::max()), false})));
    BOOST_REQUIRE(!raw_token_bounds::of(dht::token_range::make_ending_with({dht::token::from_int64(std::numeric_limits<int64_t>::min()), false})));
    const auto bounds = raw_token_bounds::of(raw_token_range(10, false, 20, false));
    BOOST_REQUIRE(bounds);
    BOOST_REQUIRE_EQUAL(bounds->first, 11);
    BOOST_REQUIRE_EQUAL(bounds->last, 19);

    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);
    std::vector<primary_index_key> keys;
    for (int i = 0; i < 5; ++i) {
        keys.push_back(make_primary_index_key(*schema, fmt::format("pk{}", i)));
    }
    std::ranges::sort(keys, {}, [] (const primary_index_key& key) { return key.token().raw(); });
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto outcome = index.insert(keys[i], index_entry{
                .location = {.segment = log_segment_id{uint32_t(i)}, .offset = 0, .size = 8},
                .timestamp = api::timestamp_type(1)});
        BOOST_REQUIRE(outcome.inserted());
    }

    // Each range holds no token, and the index holds a key at both of its bounds.
    const auto middle = keys[2].token().raw();
    const auto empty_ranges = std::array{
        raw_token_range(middle, false, middle, false),
        raw_token_range(keys[3].token().raw(), true, keys[1].token().raw(), true),
    };
    for (const auto& range : empty_ranges) {
        BOOST_REQUIRE(!raw_token_bounds::of(range));
        size_t visited = 0;
        BOOST_REQUIRE(!index.scan(range).next_batch(keys.size(), count_visit(visited)));
        BOOST_REQUIRE_EQUAL(visited, 0u);
        index.erase(range).get();
        for (const auto& key : keys) {
            BOOST_REQUIRE(lookup_location(index, key, *schema).has_value());
        }
    }
}

// A batch takes whole token runs while they fit, and stops before a run that does not fit.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_scan_ends_a_batch_between_token_runs) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    insert_same_token_keys(index, *schema, 7, 0, 2);
    insert_same_token_keys(index, *schema, 11, 100, 3);
    insert_same_token_keys(index, *schema, 19, 200, 2);

    auto scan = index.scan();
    size_t visited = 0;

    auto batch0 = scan.next_batch(3, count_visit(visited));
    BOOST_REQUIRE(batch0);
    BOOST_REQUIRE_EQUAL(batch0->first_token, dht::token::from_int64(7));
    BOOST_REQUIRE(!batch0->ends_inside_run);
    BOOST_REQUIRE_EQUAL(batch0->last_token, dht::token::from_int64(7));
    BOOST_REQUIRE_EQUAL(visited, 2u);

    visited = 0;
    auto batch1 = scan.next_batch(3, count_visit(visited));
    BOOST_REQUIRE(batch1);
    BOOST_REQUIRE_EQUAL(batch1->first_token, dht::token::from_int64(11));
    BOOST_REQUIRE(!batch1->ends_inside_run);
    BOOST_REQUIRE_EQUAL(batch1->last_token, dht::token::from_int64(11));
    BOOST_REQUIRE_EQUAL(visited, 3u);

    visited = 0;
    auto batch2 = scan.next_batch(3, count_visit(visited));
    BOOST_REQUIRE(batch2);
    BOOST_REQUIRE_EQUAL(batch2->first_token, dht::token::from_int64(19));
    BOOST_REQUIRE(!batch2->ends_inside_run);
    BOOST_REQUIRE_EQUAL(batch2->last_token, dht::token::from_int64(19));
    BOOST_REQUIRE_EQUAL(visited, 2u);

    BOOST_REQUIRE(!scan.next_batch(3, count_visit(visited)));
}

// A token run that is longer than a batch is split into batches of the size that the scan asks
// for, and the batch that holds the rest of the run takes the next run too, when the run fits.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_scan_splits_a_token_run_longer_than_a_batch) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    insert_same_token_keys(index, *schema, 23, 0, 5);
    insert_same_token_keys(index, *schema, 29, 100, 1);

    auto scan = index.scan();
    std::vector<primary_index_key> visited_keys;
    auto collect_keys = [&] (const primary_index::scanned_entry& e) { visited_keys.push_back(e.key()); };

    auto batch0 = scan.next_batch(2, collect_keys);
    BOOST_REQUIRE(batch0);
    BOOST_REQUIRE_EQUAL(batch0->first_token, dht::token::from_int64(23));
    BOOST_REQUIRE_EQUAL(batch0->last_token, dht::token::from_int64(23));
    BOOST_REQUIRE(batch0->ends_inside_run);
    BOOST_REQUIRE_EQUAL(visited_keys.size(), 2u);

    auto batch1 = scan.next_batch(2, collect_keys);
    BOOST_REQUIRE(batch1);
    BOOST_REQUIRE_EQUAL(batch1->first_token, dht::token::from_int64(23));
    BOOST_REQUIRE_EQUAL(batch1->last_token, dht::token::from_int64(23));
    BOOST_REQUIRE(batch1->ends_inside_run);
    BOOST_REQUIRE_EQUAL(visited_keys.size(), 4u);

    auto batch2 = scan.next_batch(2, collect_keys);
    BOOST_REQUIRE(batch2);
    BOOST_REQUIRE_EQUAL(batch2->first_token, dht::token::from_int64(23));
    BOOST_REQUIRE_EQUAL(batch2->last_token, dht::token::from_int64(29));
    BOOST_REQUIRE(!batch2->ends_inside_run);
    BOOST_REQUIRE_EQUAL(visited_keys.size(), 6u);

    BOOST_REQUIRE(!scan.next_batch(2, collect_keys));
    BOOST_REQUIRE(std::ranges::is_sorted(visited_keys));
    BOOST_REQUIRE(std::ranges::adjacent_find(visited_keys) == visited_keys.end());
}

// A key that is inserted into a token run between two batches is visited by the later batch only
// when the earlier batch ended inside the run. After a batch that ends with the whole run, the scan
// starts after the token, because a reader sorts the keys of a run only as a whole.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_scan_resumes_after_a_whole_token_run) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    insert_same_token_keys(index, *schema, 7, 0, 3);
    insert_same_token_keys(index, *schema, 11, 100, 5);
    insert_same_token_keys(index, *schema, 13, 200, 1);
    // The keys that the test inserts between the batches sort after all the keys of their run.
    const auto late_key = [] (int64_t token) {
        return primary_index_key(dht::raw_token(token), key_hash{std::numeric_limits<uint64_t>::max(), 0});
    };

    auto scan = index.scan();
    size_t visited = 0;
    auto batch0 = scan.next_batch(4, count_visit(visited));
    BOOST_REQUIRE(batch0);
    BOOST_REQUIRE_EQUAL(batch0->last_token, dht::token::from_int64(7));
    BOOST_REQUIRE(!batch0->ends_inside_run);
    BOOST_REQUIRE_EQUAL(visited, 3u);

    BOOST_REQUIRE(index.insert(late_key(7), make_index_entry(900, 0, 8, 1)).inserted());
    visited = 0;
    auto batch1 = scan.next_batch(4, count_visit(visited));
    BOOST_REQUIRE(batch1);
    BOOST_REQUIRE_EQUAL(batch1->first_token, dht::token::from_int64(11));
    BOOST_REQUIRE(batch1->ends_inside_run);
    BOOST_REQUIRE_EQUAL(visited, 4u);

    BOOST_REQUIRE(index.insert(late_key(11), make_index_entry(901, 0, 8, 1)).inserted());
    visited = 0;
    auto batch2 = scan.next_batch(4, count_visit(visited));
    BOOST_REQUIRE(batch2);
    BOOST_REQUIRE_EQUAL(batch2->first_token, dht::token::from_int64(11));
    BOOST_REQUIRE_EQUAL(batch2->last_token, dht::token::from_int64(13));
    BOOST_REQUIRE(!batch2->ends_inside_run);
    BOOST_REQUIRE_EQUAL(visited, 3u);

    BOOST_REQUIRE(!scan.next_batch(4, count_visit(visited)));
}

SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_count_keys_in_token_range) {
    auto schema = make_logstor_schema();
    primary_index index(schema, noop_space_accounting, nullptr, false);

    // Each token holds one key, except token 100, which holds three keys.
    constexpr int64_t token_count = 3000;
    for (int64_t t = 1; t <= token_count; ++t) {
        insert_same_token_keys(index, *schema, t, t * 10, t == 100 ? 3 : 1);
    }
    const uint64_t total = token_count + 2;

    auto t = [] (int64_t v) { return dht::token::from_int64(v); };
    auto count = [&] (dht::token_range tr) { return index.count_keys_in_token_range(tr, total).value(); };

    BOOST_REQUIRE_EQUAL(count(dht::token_range::make_open_ended_both_sides()), total);
    // The count stops at the limit, also in the middle of a token run.
    BOOST_REQUIRE(!index.count_keys_in_token_range(dht::token_range::make_open_ended_both_sides(), total - 1));
    BOOST_REQUIRE(!index.count_keys_in_token_range(dht::token_range::make({t(99), true}, {t(101), true}), 3));
    BOOST_REQUIRE(index.count_keys_in_token_range(dht::token_range::make({t(99), true}, {t(101), true}), 5) == 5u);
    BOOST_REQUIRE(index.count_keys_in_token_range(dht::token_range::make({t(token_count + 1), true}, {t(token_count + 10), true}), 0) == 0u);
    BOOST_REQUIRE_EQUAL(count(dht::token_range::make({t(100), true}, {t(100), true})), 3u);
    BOOST_REQUIRE_EQUAL(count(dht::token_range::make({t(99), true}, {t(101), true})), 5u);
    BOOST_REQUIRE_EQUAL(count(dht::token_range::make({t(99), false}, {t(101), false})), 3u);
    BOOST_REQUIRE_EQUAL(count(dht::token_range::make({t(100), false}, {t(102), true})), 2u);
    BOOST_REQUIRE_EQUAL(count(dht::token_range::make_starting_with({t(2001), true})), 1000u);
    BOOST_REQUIRE_EQUAL(count(dht::token_range::make_ending_with({t(1000), false})), 999u + 2);
    BOOST_REQUIRE_EQUAL(count(dht::token_range::make({t(token_count + 1), true}, {t(token_count + 10), true})), 0u);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_cache_survives_lsa_compaction_before_exchange) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    constexpr int64_t fixed_token = 19;
    auto keys = insert_same_token_keys(index, *schema, fixed_token, 20'000, 8);

    std::vector<mutation> mutations;
    mutations.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto m = make_mutation(schema, format("fixed-pk-{:06d}", 20'000 + i), format("compaction-v{}", i));
        populate(index, keys[i], m);
        mutations.push_back(std::move(m));
    }

    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_insertions, keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        assert_that(schema, lookup(index, keys[i], schema)).is_equal_to(mutations[i].partition());
    }

    // Create fragmentation so full_compaction() has live cached objects to move.
    auto evictions_before = cache.shared_tracker.get_stats().partition_evictions;
    BOOST_REQUIRE(evict_one(cache));
    BOOST_REQUIRE(evict_one(cache));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_evictions, evictions_before + 2);

    cache.shared_tracker.region().full_compaction();

    for (size_t i = 2; i < keys.size(); ++i) {
        BOOST_REQUIRE(lookup_exists(index, keys[i], schema));
        assert_that(schema, lookup(index, keys[i], schema)).is_equal_to(mutations[i].partition());
    }

    auto replace_outcome = index.insert(keys[2], make_index_entry(900, 0, 32, 2));
    BOOST_REQUIRE(replace_outcome.inserted());
    BOOST_REQUIRE(replace_outcome.previous_entry);
    BOOST_REQUIRE(!lookup_exists(index, keys[2], schema));

    auto replacement = make_mutation(schema, "fixed-pk-020002", "compaction-replaced");
    populate(index, keys[2], replacement);
    assert_that(schema, lookup(index, keys[2], schema)).is_equal_to(replacement.partition());
    index.drain_cache().get();
}

// LSA compaction of the index region moves the entries. This test checks that the tree stays valid,
// and that each entry and its cached partition stay linked when either of them moves. The keys span
// several segments of the region, every other key is erased so that the segments have holes, and
// then every region of the shard is compacted fully, which moves the cache region too. A full
// compaction inside the visit of a scan must leave the index region as it is, because the scan
// holds the lock of the region.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_survives_lsa_compaction) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    constexpr int key_count = 6000;
    constexpr int cached_every = 16;
    const auto location_of = [] (int i) { return make_index_entry(1, uint32_t(i) * 8, 8, 1).location; };

    // Inserts enough keys to fill several segments of the index region, and caches the partition of
    // one key in `cached_every`, so that the compaction also moves entries that link to a cached
    // partition.
    std::vector<primary_index_key> keys;
    keys.reserve(key_count);
    std::vector<mutation> mutations;
    for (int i = 0; i < key_count; ++i) {
        keys.push_back(make_primary_index_key(*schema, format("pk-{:06d}", i)));
        BOOST_REQUIRE(index.insert(keys[i], make_index_entry(1, uint32_t(i) * 8, 8, 1)).inserted());
    }
    for (int i = 0; i < key_count; i += cached_every) {
        auto m = make_mutation(schema, format("pk-{:06d}", i), format("v{}", i));
        populate(index, keys[i], m);
        mutations.push_back(std::move(m));
    }
    BOOST_REQUIRE_GT(index.region_occupancy().total_space(), 2 * logalloc::segment_size);

    // Erases every other key, so that each segment of the region has holes, and the compaction has
    // to move the kept entries. `kept_locations` holds what the index must give back after the
    // compaction.
    std::map<primary_index_key, record_location> kept_locations;
    for (int i = 0; i < key_count; ++i) {
        if (i % 2 == 1) {
            BOOST_REQUIRE(index.erase(keys[i], location_of(i)));
        } else {
            kept_locations.emplace(keys[i], location_of(i));
        }
    }
    const size_t before_compaction = index.region_occupancy().total_space();

    // The scan holds the lock of the index region during its visits, so a full compaction inside a
    // visit must leave the region as it is. The compaction can still move the cached partitions,
    // because the scan does not lock the cache region.
    bool compacted_in_visit = false;
    auto locked_scan = index.scan();
    locked_scan.next_batch(1, [&] (const primary_index::scanned_entry&) {
        if (!compacted_in_visit) {
            compacted_in_visit = true;
            logalloc::shard_tracker().full_compaction();
            BOOST_REQUIRE_EQUAL(index.region_occupancy().total_space(), before_compaction);
        }
    });
    BOOST_REQUIRE(compacted_in_visit);

    // Without the lock, the full compaction moves the kept entries out of the segments with holes
    // and frees those segments, so the region gets smaller.
    logalloc::shard_tracker().full_compaction();
    BOOST_REQUIRE_LT(index.region_occupancy().total_space(), before_compaction);

    // After the compaction, a lookup must find each key as the test left it:
    // - An erased key is absent.
    // - A cached key gives its cached partition, so the moved entry and its cached partition are
    //   still linked.
    // - Any other kept key gives its location.

    for (int i = 0; i < key_count; ++i) {
        if (i % 2 == 1) {
            BOOST_REQUIRE(!lookup_location(index, keys[i], *schema));
        } else if (i % cached_every == 0) {
            assert_that(schema, lookup(index, keys[i], schema)).is_equal_to(mutations[i / cached_every].partition());
        } else {
            auto result = index.lookup_for_read(keys[i], *schema, use_cache::yes);
            BOOST_REQUIRE(result);
            auto* found = std::get_if<primary_index::guarded_location>(&*result);
            BOOST_REQUIRE(found);
            BOOST_REQUIRE(found->location == location_of(i));
        }
    }

    // A scan visits every kept key, in index order, with its location.
    size_t visited = 0;
    std::optional<primary_index_key> last;
    auto scan = index.scan();
    while (scan.next_batch(256, [&] (const primary_index::scanned_entry& e) {
        if (last) {
            BOOST_REQUIRE((*last <=> e.key()) < 0);
        }
        last = e.key();
        auto kept = kept_locations.find(e.key());
        BOOST_REQUIRE(kept != kept_locations.end());
        BOOST_REQUIRE(e.entry().location == kept->second);
        ++visited;
    })) {
    }
    BOOST_REQUIRE_EQUAL(visited, size_t(key_count / 2));

    // The moved entries still evict their cached partitions, on an erase and on a drain.
    const auto removals_before = cache.shared_tracker.get_stats().partition_removals;
    BOOST_REQUIRE(index.erase(keys[0], location_of(0)));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_removals, removals_before + 1);
    BOOST_REQUIRE(lookup_exists(index, keys[cached_every], schema));
    index.drain_cache().get();
    BOOST_REQUIRE(!lookup_exists(index, keys[cached_every], schema));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_removals, removals_before + size_t(key_count / cached_every));
}

#ifdef SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION
// An insert of a new key that meets an allocation failure must either throw and leave the index as
// it was, or recover from the failure and insert the key.
// This test injects a failure at each allocation of the insert of each key in turn. Each pass starts
// from a new index that holds the earlier keys, so that each pass inserts a new key into the same
// tree, and no state that an earlier failure left, such as a larger allocation reserve, goes to the
// next pass.
SEASTAR_THREAD_TEST_CASE(test_logstor_primary_index_insert_survives_allocation_failures) {
    auto schema = make_logstor_schema();
    auto& injector = memory::local_failure_injector();

    constexpr int key_count = 200;
    const auto entry_of = [] (int i) { return make_index_entry(1, uint32_t(i) * 8, 8, 1); };

    std::vector<primary_index_key> keys;
    keys.reserve(key_count);
    for (int i = 0; i < key_count; ++i) {
        keys.push_back(make_primary_index_key(*schema, fmt::format("pk-{:06d}", i)));
    }

    // The most allocations that one insert made. If no insert makes more than one allocation, the
    // test does not reach the allocations of a node split.
    uint64_t max_allocations = 0;
    for (int i = 0; i < key_count; ++i) {
        for (uint64_t fail_at = 0; ; ++fail_at) {
            primary_index index(schema, noop_space_accounting, nullptr, false);
            for (int j = 0; j < i; ++j) {
                BOOST_REQUIRE(index.insert(keys[j], entry_of(j)).inserted());
            }

            // Only the insert runs with the injector armed, because the checks below can allocate.
            bool inserted = false;
            bool threw = false;
            injector.fail_after(fail_at);
            try {
                inserted = index.insert(keys[i], entry_of(i)).inserted();
            } catch (const std::bad_alloc&) {
                threw = true;
            }
            injector.cancel();
            const bool failed = injector.failed();
            BOOST_REQUIRE(failed || !threw);
            BOOST_REQUIRE(threw || inserted);

            const int kept = threw ? i : i + 1;
            BOOST_REQUIRE_EQUAL(index.get_usage().key_count, size_t(kept));
            for (int j = 0; j < kept; ++j) {
                auto location = lookup_location(index, keys[j], *schema);
                BOOST_REQUIRE(location);
                BOOST_REQUIRE(*location == entry_of(j).location);
            }
            if (threw) {
                BOOST_REQUIRE(!lookup_location(index, keys[i], *schema));
            }
            index.clear().get();

            if (!failed) {
                max_allocations = std::max(max_allocations, fail_at);
                break;
            }
        }
    }
    BOOST_TEST_MESSAGE(fmt::format("The most allocations of one insert: {}", max_allocations));
    BOOST_REQUIRE_GE(max_allocations, 2u);
}
#endif

SEASTAR_THREAD_TEST_CASE(test_logstor_cache_upgrades_cached_partition_after_schema_change) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);

    auto original = make_mutation(schema, "pk0", "v0");
    populate(index, key, original);
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_insertions, 1);

    auto new_schema = schema_builder(schema).with_column("v2", utf8_type).build();

    auto hits_before = cache.shared_tracker.get_stats().partition_hits;
    BOOST_REQUIRE(lookup_exists(index, key, new_schema));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_hits, hits_before + 1);

    auto cached = lookup(index, key, new_schema);
    auto expected = original;
    expected.upgrade(new_schema);
    assert_that(new_schema, cached).is_equal_to(expected.partition());
    index.drain_cache().get();
}

static mutation to_mutation(schema_ptr schema, sstring pk, single_row_partition&& partition) {
    auto dk = make_decorated_key(*schema, std::move(pk));
    return to_mutation(std::move(schema), std::move(dk), std::move(partition));
}

// to_single_row_partition() takes the one row out of a mutation and to_mutation() puts it back: the
// round trip is the identity for every shape a partition takes.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_row_partition_round_trips_every_partition_shape) {
    auto schema = make_logstor_schema();
    const auto ts = api::timestamp_type(7);
    const auto now = gc_clock::now();
    const auto& v_def = *schema->get_column_definition("v");

    // The shapes a logstor partition takes: a live row, a row with a tombstone older than its marker,
    // a row whose marker and cell expire, a row whose marker is dead, and a partition that is only a
    // tombstone.
    std::vector<mutation> ms;

    ms.push_back(make_mutation(schema, "live", "v0"));

    auto shadowed = make_mutation(schema, "shadowed", "v0");
    shadowed.partition().clustered_row(*schema, clustering_key::make_empty()).apply(row_tombstone(tombstone(api::timestamp_type(0), now)));
    ms.push_back(std::move(shadowed));

    mutation expiring(schema, make_decorated_key(*schema, "expiring"));
    {
        auto& row = expiring.partition().clustered_row(*schema, clustering_key::make_empty());
        row.apply(row_marker(ts, std::chrono::hours(1), now + std::chrono::hours(1)));
        row.cells().apply(*schema, v_def, atomic_cell::make_live(*v_def.type, ts, serialized(sstring("v0")),
                now + std::chrono::hours(1), std::chrono::hours(1)));
    }
    ms.push_back(std::move(expiring));

    mutation dead_marker(schema, make_decorated_key(*schema, "dead"));
    dead_marker.partition().clustered_row(*schema, clustering_key::make_empty()).apply(row_marker(tombstone(ts, now)));
    ms.push_back(std::move(dead_marker));

    mutation deleted(schema, make_decorated_key(*schema, "deleted"));
    deleted.partition().apply(tombstone(ts, now));
    ms.push_back(std::move(deleted));

    for (const auto& m : ms) {
        auto partition = to_single_row_partition(mutation(m));
        BOOST_REQUIRE(partition.partition_tombstone == m.partition().partition_tombstone());
        BOOST_REQUIRE_EQUAL(partition.row.has_value(), !m.partition().clustered_rows().empty());
        assert_that(to_mutation(schema, m.decorated_key(), std::move(partition))).is_equal_to(m);
    }
}

// A partition of a shape a logstor schema cannot produce is an internal error, not a fallback.
SEASTAR_THREAD_TEST_CASE(test_logstor_single_row_partition_rejects_a_partition_of_another_shape) {
    const auto abort_ie = set_abort_on_internal_error(false);
    auto reset_abort_ie = defer([abort_ie] noexcept {
        set_abort_on_internal_error(abort_ie);
    });
    auto schema = make_logstor_schema();
    auto m = make_mutation(schema, "pk0", "v0");
    m.partition().ensure_last_dummy(*schema);
    BOOST_REQUIRE_THROW(to_single_row_partition(std::move(m)), std::runtime_error);
}

// Reads the partition of `pk` as a point read does: by the hash of the key, asking for the key
// itself.
static std::optional<single_row_partition> read_partition(primary_index& index, sstring pk, const schema& schema) {
    auto dk = make_decorated_key(schema, std::move(pk));
    auto result = index.lookup_for_read(primary_index_key(dk), schema, use_cache::yes);
    BOOST_REQUIRE(result);
    if (auto* cached = std::get_if<keyed_single_row_partition>(&*result)) {
        BOOST_REQUIRE(cached->key.equal(schema, dk));
        return std::move(cached->partition);
    }
    return std::nullopt;
}

SEASTAR_THREAD_TEST_CASE(test_logstor_cache_read_partition_hands_out_the_row) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);

    // A row with a marker, a live cell and a row tombstone older than both, so that every part of
    // a row is there to be handed out.
    auto m = make_mutation(schema, "pk0", "v0");
    m.partition().clustered_row(*schema, clustering_key::make_empty()).apply(row_tombstone(tombstone(api::timestamp_type(0), gc_clock::now())));
    populate(index, key, m);

    const auto hits_before = cache.shared_tracker.get_stats().partition_hits;
    auto partition = read_partition(index, "pk0", *schema);
    BOOST_REQUIRE(partition);
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_hits, hits_before + 1);
    BOOST_REQUIRE(!partition->partition_tombstone);
    BOOST_REQUIRE(partition->row);
    BOOST_REQUIRE(partition->row->marker().is_live());
    BOOST_REQUIRE_EQUAL(partition->row->cells().size(), 1);
    assert_that(to_mutation(schema, "pk0", std::move(*partition))).is_equal_to(m);
    assert_that(to_mutation(schema, "pk0", *read_partition(index, "pk0", *schema))).is_equal_to(lookup_mutation(index, key, schema));
    index.drain_cache().get();
}

SEASTAR_THREAD_TEST_CASE(test_logstor_cache_read_partition_of_a_tombstone_has_no_row) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);

    auto deleted = make_mutation(schema, "pk0", "v0");
    deleted.partition() = mutation_partition(*schema);
    deleted.partition().apply(tombstone(api::timestamp_type(2), gc_clock::now()));
    populate(index, key, deleted);

    auto partition = read_partition(index, "pk0", *schema);
    BOOST_REQUIRE(partition);
    BOOST_REQUIRE(partition->partition_tombstone == deleted.partition().partition_tombstone());
    BOOST_REQUIRE(!partition->row);
    assert_that(to_mutation(schema, "pk0", std::move(*partition))).is_equal_to(deleted);
    index.drain_cache().get();
}

SEASTAR_THREAD_TEST_CASE(test_logstor_cache_read_partition_counts_a_miss) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);

    const auto misses_before = cache.shared_tracker.get_stats().partition_misses;
    BOOST_REQUIRE(!read_partition(index, "pk0", *schema));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_misses, misses_before + 1);
}

SEASTAR_THREAD_TEST_CASE(test_logstor_cache_read_partition_upgrades_the_entry) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);

    auto original = make_mutation(schema, "pk0", "v0");
    populate(index, key, original);

    auto new_schema = schema_builder(schema).with_column("v2", utf8_type).build();
    auto partition = read_partition(index, "pk0", *new_schema);
    BOOST_REQUIRE(partition);
    auto expected = original;
    expected.upgrade(new_schema);
    assert_that(to_mutation(new_schema, "pk0", std::move(*partition))).is_equal_to(expected);
    // The entry was upgraded in place, so a read under the new schema finds it there already.
    assert_that(lookup_mutation(index, key, new_schema)).is_equal_to(expected);
    index.drain_cache().get();
}

// peek() is the dump's read of the cache: the snapshot is what the cache holds, upgraded to the
// schema asked for, and it counts as neither a hit nor a miss.
SEASTAR_THREAD_TEST_CASE(test_logstor_cache_peek_snapshots_without_counting) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);
    auto m = make_mutation(schema, "pk0", "v0");
    populate(index, key, m);

    const auto stats_before = cache.shared_tracker.get_stats();
    auto snapshot = index.lookup_for_dump(key, schema);
    BOOST_REQUIRE(snapshot && snapshot->cached_mutation);
    assert_that(*snapshot->cached_mutation).is_equal_to(m);

    auto new_schema = schema_builder(schema).with_column("v2", utf8_type).build();
    auto upgraded = index.lookup_for_dump(key, new_schema);
    BOOST_REQUIRE(upgraded && upgraded->cached_mutation);
    auto expected = m;
    expected.upgrade(new_schema);
    assert_that(*upgraded->cached_mutation).is_equal_to(expected);

    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_hits, stats_before.partition_hits);
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_misses, stats_before.partition_misses);
    index.drain_cache().get();
}

// Returns the cached partition of a key, and reads it the way a scan reads it, inside the visit of
// the entry and through the batch of its token.
static std::optional<keyed_single_row_partition> scan_read_cached(primary_index& index, const primary_index_key& key,
        const schema& s) {
    std::optional<keyed_single_row_partition> cached;
    bool found = false;
    auto scan = index.scan(dht::token_range::make_singular(key.token()));
    while (!found && scan.next_batch(16, [&] (const primary_index::scanned_entry& entry) {
        if ((entry.key() <=> key) == 0) {
            found = true;
            cached = entry.read_cached(s);
        }
    })) {
    }
    BOOST_REQUIRE(found);
    return cached;
}

// The scan's read of the cache: the key comes too, since the scan holds only the entry, and it
// counts as a hit or a miss like a point read does.
SEASTAR_THREAD_TEST_CASE(test_logstor_cache_read_cached_hands_out_the_key_too) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);

    const auto stats_before = cache.shared_tracker.get_stats();
    BOOST_REQUIRE(!scan_read_cached(index, key, *schema));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_misses, stats_before.partition_misses + 1);

    auto m = make_mutation(schema, "pk0", "v0");
    populate(index, key, m);
    auto cached = scan_read_cached(index, key, *schema);
    BOOST_REQUIRE(cached);
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_hits, stats_before.partition_hits + 1);
    BOOST_REQUIRE(cached->key.equal(*schema, m.decorated_key()));
    assert_that(to_mutation(schema, std::move(cached->key), std::move(cached->partition))).is_equal_to(m);

    index.drain_cache().get();
}

// With the cache disabled, a populate caches nothing and a lookup neither hits nor counts a miss.
SEASTAR_THREAD_TEST_CASE(test_logstor_cache_disabled_index_does_not_read_or_populate) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, false);

    auto key = make_primary_index_key(*schema, "pk0");
    BOOST_REQUIRE(!index.insert(key, make_index_entry(1, 0, 10, 1)).previous_entry);

    auto m = make_mutation(schema, "pk0", "v0");
    auto where = lookup_guarded_location(index, key, *schema);
    BOOST_REQUIRE(where);
    BOOST_REQUIRE(!index.populate_cache(where->guard, key, where->location, schema, m.key(), to_single_row_partition(mutation(m))));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.partitions(), 0);
    BOOST_REQUIRE(!lookup_exists(index, key, schema));
    BOOST_REQUIRE(!scan_read_cached(index, key, *schema));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.get_stats().partition_misses, 0);
}

// Partitions cached before the cache is disabled are not read, but an overwrite, an erase and the
// drain still evict them, so a read after the cache is enabled again does not get old data.
SEASTAR_THREAD_TEST_CASE(test_logstor_cache_disabled_index_still_evicts) {
    auto schema = make_logstor_schema();
    shared_logstor_cache cache;
    primary_index index(schema, noop_space_accounting, &cache.logstor_tracker, true);

    auto key0 = make_primary_index_key(*schema, "pk0");
    auto key1 = make_primary_index_key(*schema, "pk1");
    auto key2 = make_primary_index_key(*schema, "pk2");
    BOOST_REQUIRE(!index.insert(key0, make_index_entry(1, 0, 10, 1)).previous_entry);
    BOOST_REQUIRE(!index.insert(key1, make_index_entry(1, 16, 10, 1)).previous_entry);
    BOOST_REQUIRE(!index.insert(key2, make_index_entry(1, 32, 10, 1)).previous_entry);
    auto m0 = make_mutation(schema, "pk0", "v0");
    auto m1 = make_mutation(schema, "pk1", "v1");
    auto m2 = make_mutation(schema, "pk2", "v2");
    populate(index, key0, m0);
    populate(index, key1, m1);
    populate(index, key2, m2);

    index.set_cache_enabled(false);
    BOOST_REQUIRE(!lookup_exists(index, key0, schema));
    BOOST_REQUIRE(!scan_read_cached(index, key0, *schema));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.partitions(), 3);

    // An overwrite or an erase while the cache is disabled evicts, so the old partition is not
    // read when the cache is enabled again.
    BOOST_REQUIRE(index.insert(key0, make_index_entry(2, 0, 10, 2)).inserted());
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.partitions(), 2);
    BOOST_REQUIRE(index.erase(key1, make_index_entry(1, 16, 10, 1).location));
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.partitions(), 1);

    index.set_cache_enabled(true);
    BOOST_REQUIRE(!lookup_exists(index, key0, schema));
    assert_that(schema, lookup(index, key2, schema)).is_equal_to(m2.partition());

    // The drain on stop does not depend on the flag.
    index.set_cache_enabled(false);
    index.drain_cache().get();
    BOOST_REQUIRE_EQUAL(cache.shared_tracker.partitions(), 0);
}

BOOST_AUTO_TEST_SUITE_END()
