/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include "utils/assert.hh"
#include <fmt/ranges.h>

#include <boost/test/unit_test.hpp>
#include "query/query-result-set.hh"
#include "query/query-result-writer.hh"

#include "test/lib/scylla_test_case.hh"
#include <seastar/testing/thread_test_case.hh>
#include "test/lib/mutation_assertions.hh"
#include "test/lib/result_set_assertions.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "test/lib/test_utils.hh"
#include "types/map.hh"
#include "mutation/collection_mutation.hh"
#include "test/lib/log.hh"
#include "test/lib/random_utils.hh"

#include "replica/querier.hh"
#include "mutation_query.hh"
#include <seastar/core/do_with.hh>
#include <seastar/core/thread.hh>
#include "schema/schema_builder.hh"
#include "partition_slice_builder.hh"
#include "readers/from_mutations.hh"
#include "mutation/mutation_rebuilder.hh"
#include "mutation/frozen_mutation_consumer.hh"
#include "readers/mutation_source.hh"

using namespace std::literals::chrono_literals;

static schema_ptr make_schema() {
    return schema_builder(this_smp_shard_count(), "ks", "cf")
        .with_column("pk", bytes_type, column_kind::partition_key)
        .with_column("ck", bytes_type, column_kind::clustering_key)
        .with_column("s1", bytes_type, column_kind::static_column)
        .with_column("s2", bytes_type, column_kind::static_column)
        .with_column("v1", bytes_type, column_kind::regular_column)
        .with_column("v2", bytes_type, column_kind::regular_column)
        .build();
}

struct mutation_less_cmp {
    bool operator()(const mutation& m1, const mutation& m2) const {
        SCYLLA_ASSERT(m1.schema() == m2.schema());
        return m1.decorated_key().less_compare(*m1.schema(), m2.decorated_key());
    }
};
static mutation_source make_source(utils::chunked_vector<mutation> mutations) {
    return mutation_source([mutations = std::move(mutations)] (schema_ptr s, reader_permit permit, const dht::partition_range& range, const query::partition_slice& slice,
            tracing::trace_state_ptr, streamed_mutation::forwarding fwd, mutation_reader::forwarding fwd_mr) {
        SCYLLA_ASSERT(range.is_full()); // slicing not implemented yet
        for (auto&& m : mutations) {
            if (slice.is_reversed()) {
                SCYLLA_ASSERT(m.schema()->make_reversed()->version() == s->version());
            } else {
                SCYLLA_ASSERT(m.schema() == s);
            }
        }
        return make_mutation_reader_from_mutations(s, std::move(permit), mutations, slice, fwd);
    });
}

static query::partition_slice make_full_slice(const schema& s) {
    return partition_slice_builder(s).build();
}

static auto inf32 = std::numeric_limits<unsigned>::max();

static query::result_memory_accounter make_accounter() {
    return query::result_memory_accounter{ query::result_memory_limiter::unlimited_result_size };
}

// Called from a seastar thread
query::result_set to_result_set(const reconcilable_result& r, schema_ptr s, const query::partition_slice& slice) {
    return query::result_set::from_raw_result(s, slice, to_data_query_result(r, s, slice, inf32, inf32).get());
}

static reconcilable_result mutation_query(schema_ptr s, reader_permit permit, const mutation_source& source, const dht::partition_range& range,
        const query::partition_slice& slice, uint64_t row_limit, uint32_t partition_limit, gc_clock::time_point query_time) {

    auto querier = replica::querier(source, s, std::move(permit), range, slice, {}, tombstone_gc_state::for_tests());
    auto close_querier = deferred_close(querier);
    auto rrb = reconcilable_result_builder(*s, slice, make_accounter());
    return querier.consume_page(std::move(rrb), slice, row_limit, partition_limit, query_time).get();
}

SEASTAR_TEST_CASE(test_reading_from_single_partition) {
    return seastar::async([] {
        auto s = make_schema();
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto now = gc_clock::now();

        mutation m1(s, partition_key::from_single_value(*s, "key1"));
        m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("A")), "v1", data_value(bytes("A:v")), 1);
        m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("B")), "v1", data_value(bytes("B:v")), 1);
        m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("C")), "v1", data_value(bytes("C:v")), 1);
        m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("D")), "v1", data_value(bytes("D:v")), 1);

        auto src = make_source({m1});

        // Test full slice, but with row limit
        {
            auto slice = make_full_slice(*s);

            reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, 2, query::max_partitions, now);

            // FIXME: use mutation assertions
            assert_that(to_result_set(result, s, slice))
                .has_size(2)
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("A")))
                    .with_column("v1", data_value(bytes("A:v"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("B")))
                    .with_column("v1", data_value(bytes("B:v"))));
        }

        // Test slicing in the middle
        {
            auto slice = partition_slice_builder(*s).
                with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*s, bytes("B"))))
                .build();

            reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, query::max_rows, query::max_partitions, now);

            assert_that(to_result_set(result, s, slice))
                .has_only(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("B")))
                    .with_column("v1", data_value(bytes("B:v"))));
        }
    });
}

SEASTAR_TEST_CASE(test_cells_are_expired_according_to_query_timestamp) {
    return seastar::async([] {
        auto s = make_schema();
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto now = gc_clock::now();

        mutation m1(s, partition_key::from_single_value(*s, "key1"));

        m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("A")),
            *s->get_column_definition("v1"),
            atomic_cell::make_live(*s->get_column_definition("v1")->type, 
                                   api::timestamp_type(1), bytes("A:v1"), now + 1s, 1s));

        m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("B")),
            *s->get_column_definition("v1"),
            atomic_cell::make_live(*s->get_column_definition("v1")->type, 
                                   api::timestamp_type(1), bytes("B:v1")));

        auto src = make_source({m1});

        // Not expired yet
        {
            auto slice = make_full_slice(*s);

            reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, 1, query::max_partitions, now);

            assert_that(to_result_set(result, s, slice))
                .has_only(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("A")))
                    .with_column("v1", data_value(bytes("A:v1"))));
        }

        // Expired
        {
            auto slice = make_full_slice(*s);

            reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, 1, query::max_partitions, now + 2s);

            assert_that(to_result_set(result, s, slice))
                .has_only(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("B")))
                    .with_column("v1", data_value(bytes("B:v1"))));
        }
    });
}

SEASTAR_TEST_CASE(test_reverse_ordering_is_respected) {
    return seastar::async([] {
        auto table_schema = make_schema();
        auto query_schema = table_schema->make_reversed();
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto now = gc_clock::now();

        mutation m1(table_schema, partition_key::from_single_value(*table_schema, "key1"));

        m1.set_clustered_cell(clustering_key::from_single_value(*table_schema, bytes("A")), "v1", data_value(bytes("A_v1")), 1);
        m1.set_clustered_cell(clustering_key::from_single_value(*table_schema, bytes("B")), "v1", data_value(bytes("B_v1")), 1);
        m1.set_clustered_cell(clustering_key::from_single_value(*table_schema, bytes("C")), "v1", data_value(bytes("C_v1")), 1);
        m1.set_clustered_cell(clustering_key::from_single_value(*table_schema, bytes("D")), "v1", data_value(bytes("D_v1")), 1);
        m1.set_clustered_cell(clustering_key::from_single_value(*table_schema, bytes("E")), "v1", data_value(bytes("E_v1")), 1);

        auto src = make_source({m1});

        {
            auto slice = partition_slice_builder(*query_schema)
                .reversed()
                .build();

            reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 3, query::max_partitions, now);

            assert_that(to_result_set(result, query_schema, slice))
                .has_size(3)
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("E")))
                    .with_column("v1", data_value(bytes("E_v1"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("D")))
                    .with_column("v1", data_value(bytes("D_v1"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("C")))
                    .with_column("v1", data_value(bytes("C_v1"))));
        }

        {
            auto slice = partition_slice_builder(*query_schema)
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("E"))))
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("D"))))
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("C"))))
                .reversed()
                .build();

            reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 3, query::max_partitions, now);

            assert_that(to_result_set(result, query_schema, slice))
                .has_size(3)
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("E")))
                    .with_column("v1", data_value(bytes("E_v1"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("D")))
                    .with_column("v1", data_value(bytes("D_v1"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("C")))
                    .with_column("v1", data_value(bytes("C_v1"))));
        }

        {
            auto slice = partition_slice_builder(*query_schema)
                .with_range(query::clustering_range(
                    {clustering_key_prefix::from_single_value(*query_schema, bytes("E"))},
                    {clustering_key_prefix::from_single_value(*query_schema, bytes("C"))}
                    ))
                .reversed()
                .build();

            {
                reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 10, query::max_partitions, now);

                assert_that(to_result_set(result, query_schema, slice))
                    .has_size(3)
                    .has(a_row()
                        .with_column("pk", data_value(bytes("key1")))
                        .with_column("ck", data_value(bytes("E")))
                        .with_column("v1", data_value(bytes("E_v1"))))
                    .has(a_row()
                        .with_column("pk", data_value(bytes("key1")))
                        .with_column("ck", data_value(bytes("D")))
                        .with_column("v1", data_value(bytes("D_v1"))))
                    .has(a_row()
                        .with_column("pk", data_value(bytes("key1")))
                        .with_column("ck", data_value(bytes("C")))
                        .with_column("v1", data_value(bytes("C_v1"))));
            }

            {
                reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 1, query::max_partitions, now);

                assert_that(to_result_set(result, query_schema, slice))
                    .has_size(1)
                    .has(a_row()
                        .with_column("pk", data_value(bytes("key1")))
                        .with_column("ck", data_value(bytes("E")))
                        .with_column("v1", data_value(bytes("E_v1"))));
            }

            {
                reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 2, query::max_partitions, now);

                assert_that(to_result_set(result, query_schema, slice))
                    .has_size(2)
                    .has(a_row()
                        .with_column("pk", data_value(bytes("key1")))
                        .with_column("ck", data_value(bytes("E")))
                        .with_column("v1", data_value(bytes("E_v1"))))
                    .has(a_row()
                        .with_column("pk", data_value(bytes("key1")))
                        .with_column("ck", data_value(bytes("D")))
                        .with_column("v1", data_value(bytes("D_v1"))));
            }
        }

        {
            auto slice = partition_slice_builder(*query_schema)
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("E"))))
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("D"))))
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("C"))))
                .reversed()
                .build();

            reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 2, query::max_partitions, now);

            assert_that(to_result_set(result, query_schema, slice))
                .has_size(2)
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("E")))
                    .with_column("v1", data_value(bytes("E_v1"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("D")))
                    .with_column("v1", data_value(bytes("D_v1"))));
        }

        {
            auto slice = partition_slice_builder(*query_schema)
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("E"))))
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("C"))))
                .reversed()
                .build();

            reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 3, query::max_partitions, now);

            assert_that(to_result_set(result, query_schema, slice))
                .has_size(2)
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("E")))
                    .with_column("v1", data_value(bytes("E_v1"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("C")))
                    .with_column("v1", data_value(bytes("C_v1"))));
        }

        {
            auto slice = partition_slice_builder(*query_schema)
                .with_range(query::clustering_range::make_singular(
                    clustering_key_prefix::from_single_value(*query_schema, bytes("B"))))
                .reversed()
                .build();

            reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, 3, query::max_partitions, now);

            assert_that(to_result_set(result, query_schema, slice))
                .has_only(a_row()
                    .with_column("pk", data_value(bytes("key1")))
                    .with_column("ck", data_value(bytes("B")))
                    .with_column("v1", data_value(bytes("B_v1"))));
        }
    });
}

SEASTAR_TEST_CASE(test_query_when_partition_tombstone_covers_live_cells) {
    return seastar::async([] {
        auto s = make_schema();
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto now = gc_clock::now();

        mutation m1(s, partition_key::from_single_value(*s, "key1"));

        m1.partition().apply(tombstone(api::timestamp_type(1), now));
        m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("A")), "v1", data_value(bytes("A:v")), 1);

        auto src = make_source({m1});
        auto slice = make_full_slice(*s);

        reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, query::max_rows, query::max_partitions, now);

        assert_that(to_result_set(result, s, slice))
            .is_empty();
    });
}

SEASTAR_TEST_CASE(test_partitions_with_only_expired_tombstones_are_dropped) {
    return seastar::async([] {
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("pk", bytes_type, column_kind::partition_key)
            .with_column("v", bytes_type, column_kind::regular_column)
            .set_gc_grace_seconds(0)
            .build();

        tests::reader_concurrency_semaphore_wrapper semaphore;

        auto now = gc_clock::now();

        auto new_key = [s] {
            static int ctr = 0;
            return partition_key::from_singular(*s, data_value(to_bytes(format("key{:d}", ctr++))));
        };

        auto make_ring = [&] (int n) {
            utils::chunked_vector<mutation> ring;
            while (n--) {
                ring.push_back(mutation(s, new_key()));
            }
            std::sort(ring.begin(), ring.end(), mutation_decorated_key_less_comparator());
            return ring;
        };

        utils::chunked_vector<mutation> ring = make_ring(4);

        ring[0].set_clustered_cell(clustering_key::make_empty(), "v", data_value(bytes("v")), api::new_timestamp());

        {
            auto ts = api::new_timestamp();
            ring[1].partition().apply(tombstone(ts, now));
            ring[1].set_clustered_cell(clustering_key::make_empty(), "v", data_value(bytes("v")), ts);
        }

        ring[2].partition().apply(tombstone(api::new_timestamp(), now));
        ring[3].set_clustered_cell(clustering_key::make_empty(), "v", data_value(bytes("v")), api::new_timestamp());

        auto src = make_source(ring);
        auto slice = make_full_slice(*s);

        auto query_time = now + std::chrono::seconds(1);

        reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, query::max_rows, query::max_partitions, query_time);

        BOOST_REQUIRE_EQUAL(result.partitions().size(), 2);
        BOOST_REQUIRE_EQUAL(result.row_count(), 2);
    });
}

SEASTAR_TEST_CASE(test_result_row_count) {
    return seastar::async([] {
            auto s = make_schema();
            tests::reader_concurrency_semaphore_wrapper semaphore;
            auto now = gc_clock::now();
            auto slice = partition_slice_builder(*s).build();

            mutation m1(s, partition_key::from_single_value(*s, "key1"));

            auto src = make_source({m1});

            auto r = to_data_query_result(mutation_query(s, semaphore.make_permit(), make_source({m1}), query::full_partition_range, slice, 10000, query::max_partitions, now),
                    s, slice, inf32, inf32).get();
            BOOST_REQUIRE_EQUAL(r.row_count().value(), 0);

            m1.set_static_cell("s1", data_value(bytes("S_v1")), 1);
            r = to_data_query_result(mutation_query(s, semaphore.make_permit(), make_source({m1}), query::full_partition_range, slice, 10000, query::max_partitions, now),
                    s, slice, inf32, inf32).get();
            BOOST_REQUIRE_EQUAL(r.row_count().value(), 1);

            m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("A")), "v1", data_value(bytes("A_v1")), 1);
            r = to_data_query_result(mutation_query(s, semaphore.make_permit(), make_source({m1}), query::full_partition_range, slice, 10000, query::max_partitions, now),
                    s, slice, inf32, inf32).get();
            BOOST_REQUIRE_EQUAL(r.row_count().value(), 1);

            m1.set_clustered_cell(clustering_key::from_single_value(*s, bytes("B")), "v1", data_value(bytes("B_v1")), 1);
            r = to_data_query_result(mutation_query(s, semaphore.make_permit(), make_source({m1}), query::full_partition_range, slice, 10000, query::max_partitions, now),
                    s, slice, inf32, inf32).get();
            BOOST_REQUIRE_EQUAL(r.row_count().value(), 2);

            mutation m2(s, partition_key::from_single_value(*s, "key2"));
            m2.set_static_cell("s1", data_value(bytes("S_v1")), 1);
            r = to_data_query_result(mutation_query(s, semaphore.make_permit(), make_source({m1, m2}), query::full_partition_range, slice, 10000, query::max_partitions, now),
                    s, slice, inf32, inf32).get();
            BOOST_REQUIRE_EQUAL(r.row_count().value(), 3);
    });
}

SEASTAR_TEST_CASE(test_partition_limit) {
    return seastar::async([] {
        auto s = make_schema();
        tests::reader_concurrency_semaphore_wrapper semaphore;
        auto now = gc_clock::now();

        mutation m1(s, partition_key::from_single_value(*s, "key1"));
        m1.partition().apply(tombstone(api::timestamp_type(1), now));
        mutation m2(s, partition_key::from_single_value(*s, "key2"));
        m2.set_clustered_cell(clustering_key::from_single_value(*s, bytes("A")), "v1", data_value(bytes("A:v")), 1);
        mutation m3(s, partition_key::from_single_value(*s, "key3"));
        m3.set_clustered_cell(clustering_key::from_single_value(*s, bytes("B")), "v1", data_value(bytes("B:v")), 1);

        utils::chunked_vector<mutation> muts = {m1, m2, m3};
        std::sort(muts.begin(), muts.end(), mutation_decorated_key_less_comparator{});

        auto src = make_source(muts);
        auto slice = make_full_slice(*s);

        {
            reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, query::max_rows, 10, now);

            assert_that(to_result_set(result, s, slice))
                .has_size(2)
                .has(a_row()
                    .with_column("pk", data_value(bytes("key3")))
                    .with_column("ck", data_value(bytes("B")))
                    .with_column("v1", data_value(bytes("B:v"))))
                .has(a_row()
                    .with_column("pk", data_value(bytes("key2")))
                    .with_column("ck", data_value(bytes("A")))
                    .with_column("v1", data_value(bytes("A:v"))));
        }

        {
            reconcilable_result result = mutation_query(s, semaphore.make_permit(), src, query::full_partition_range, slice, query::max_rows, 1, now);

            assert_that(to_result_set(result, s, slice))
                .has_size(1)
                .has(a_row()
                    .with_column("pk", data_value(bytes("key3")))
                    .with_column("ck", data_value(bytes("B")))
                    .with_column("v1", data_value(bytes("B:v"))));
        }
    });
}

static void data_query(schema_ptr s, reader_permit permit, const mutation_source& source, const dht::partition_range& range,
        const query::partition_slice& slice, query::result::builder& builder) {
    auto querier = replica::querier(source, s, std::move(permit), range, slice, {}, tombstone_gc_state::no_gc());
    auto close_querier = deferred_close(querier);
    auto qrb = query_result_builder(*s, builder);
    querier.consume_page(std::move(qrb), slice, std::numeric_limits<uint32_t>::max(), std::numeric_limits<uint32_t>::max(), gc_clock::now()).get();
}

SEASTAR_THREAD_TEST_CASE(test_result_size_calculation) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    random_mutation_generator gen(random_mutation_generator::generate_counters::no);
    utils::chunked_vector<mutation> mutations = gen(1);
    schema_ptr s = gen.schema();
    mutation_source source = make_source(std::move(mutations));
    query::result_memory_limiter l(std::numeric_limits<ssize_t>::max());
    query::partition_slice slice = make_full_slice(*s);
    slice.options.set<query::partition_slice::option::allow_short_read>();

    query::result::builder digest_only_builder(slice, query::result_options{query::result_request::only_digest, query::digest_algorithm::xxHash},
            l.new_digest_read(query::max_result_size(query::result_memory_limiter::maximum_result_size), query::short_read::yes).get(), query::max_tombstones);
    data_query(s, semaphore.make_permit(), source, query::full_partition_range, slice, digest_only_builder);

    query::result::builder result_and_digest_builder(slice, query::result_options{query::result_request::result_and_digest, query::digest_algorithm::xxHash},
            l.new_data_read(query::max_result_size(query::result_memory_limiter::maximum_result_size), query::short_read::yes).get(), query::max_tombstones);
    data_query(s, semaphore.make_permit(), source, query::full_partition_range, slice, result_and_digest_builder);

    BOOST_REQUIRE_EQUAL(digest_only_builder.memory_accounter().used_memory(), result_and_digest_builder.memory_accounter().used_memory());
}

// A partition which holds only a tombstone returns nothing, but its key is
// part of the digest, under both algorithms. So the digest of a replica which
// holds the tombstone differs from the digest of a replica which holds
// nothing, and a coordinator repairs the second replica.
//
// With xxHash, that key is also all that the digest covers of a partition
// which returns only its static row, when the query selects no static
// column. So a replica which returns the static-only row and a replica which
// returns nothing have the same digest. xxHash_v2 also covers what proves
// that the static row is live, so its digests differ.
SEASTAR_THREAD_TEST_CASE(test_digest_of_partition_without_rows) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    auto s = make_schema();
    auto now = gc_clock::now();
    auto pk = partition_key::from_single_value(*s, "key1");
    auto ck = clustering_key::from_single_value(*s, "A");

    mutation dead_row(s, pk);
    dead_row.partition().apply_delete(*s, ck, tombstone(api::timestamp_type(2), now));
    mutation with_static_cell = dead_row;
    with_static_cell.set_static_cell("s1", data_value(bytes("s1:v")), api::timestamp_type(1));
    mutation range_tombstone_only(s, pk);
    range_tombstone_only.partition().apply_row_tombstone(*s, range_tombstone(
            position_in_partition_view::before_all_clustered_rows(), position_in_partition_view::after_all_clustered_rows(),
            tombstone(api::timestamp_type(2), now)));
    mutation partition_tombstone_only(s, pk);
    partition_tombstone_only.partition().apply(tombstone(api::timestamp_type(2), now));

    auto slice = partition_slice_builder(*s).with_no_static_columns().with_regular_column("v1").build();
    auto digest = [&] (utils::chunked_vector<mutation> ms, query::digest_algorithm algo) {
        query::result_memory_limiter l(std::numeric_limits<ssize_t>::max());
        query::result::builder builder(slice, query::result_options{query::result_request::result_and_digest, algo},
                l.new_data_read(query::max_result_size(query::result_memory_limiter::maximum_result_size), query::short_read::no).get(),
                query::max_tombstones);
        data_query(s, semaphore.make_permit(), make_source(std::move(ms)), query::full_partition_range, slice, builder);
        auto result = builder.build();
        result.ensure_counts();
        return std::pair(*result.digest(), *result.row_count());
    };

    for (auto algo : {query::digest_algorithm::xxHash, query::digest_algorithm::xxHash_v2}) {
        const auto [empty, empty_rows] = digest({}, algo);
        BOOST_REQUIRE_EQUAL(empty_rows, 0);
        for (const auto& m : {dead_row, range_tombstone_only, partition_tombstone_only}) {
            const auto [with_tombstone, with_tombstone_rows] = digest({m}, algo);
            BOOST_REQUIRE_EQUAL(with_tombstone_rows, 0);
            BOOST_REQUIRE(with_tombstone != empty);
        }
    }

    const auto [xx_static, xx_static_rows] = digest({with_static_cell}, query::digest_algorithm::xxHash);
    const auto [xx_dead, xx_dead_rows] = digest({dead_row}, query::digest_algorithm::xxHash);
    BOOST_REQUIRE_EQUAL(xx_static_rows, 1);
    BOOST_REQUIRE_EQUAL(xx_dead_rows, 0);
    BOOST_REQUIRE(xx_static == xx_dead);

    const auto [with_static, with_static_rows] = digest({with_static_cell}, query::digest_algorithm::xxHash_v2);
    const auto [without_static, without_static_rows] = digest({dead_row}, query::digest_algorithm::xxHash_v2);
    BOOST_REQUIRE_EQUAL(with_static_rows, 1);
    BOOST_REQUIRE_EQUAL(without_static_rows, 0);
    BOOST_REQUIRE(with_static != without_static);
}

// Two replicas each hold a live version of a row, and the merged row is dead,
// because each replica also holds a tombstone of what makes the row live on
// the other one. The query selects none of it. The xxHash digests of the two
// pages match, so a coordinator would return the dead row.
// xxHash_v2 covers what proves that a row is live, so its digests differ.
//
// xxHash_v2 covers no more than that. After the selected cells, it covers
// the first of these which applies: nothing if a selected cell is live, the
// marker if it is live, and else the live cells of the row.
SEASTAR_THREAD_TEST_CASE(test_digest_covers_liveness) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    auto s = make_schema();
    auto now = gc_clock::now();
    auto pk = partition_key::from_single_value(*s, "key1");
    auto ck = clustering_key::from_single_value(*s, "A");
    const auto& s1 = *s->get_column_definition("s1");
    const auto& s2 = *s->get_column_definition("s2");
    const auto& v1 = *s->get_column_definition("v1");
    const auto& v2 = *s->get_column_definition("v2");
    auto live = [] (api::timestamp_type ts) { return atomic_cell::make_live(*bytes_type, ts, bytes("v")); };
    auto dead = [&] (api::timestamp_type ts) { return atomic_cell::make_dead(ts, now); };
    // A cell whose TTL has expired.
    auto expired = [&] (api::timestamp_type ts) {
        return atomic_cell::make_live(*bytes_type, ts, bytes("v"), now - gc_clock::duration(10), gc_clock::duration(1));
    };
    // Writes a marker whose TTL has expired.
    auto insert_expired = [&] (mutation& m, api::timestamp_type ts) {
        m.partition().apply_insert(*m.schema(), ck, ts, gc_clock::duration(1), now - gc_clock::duration(10));
    };

    // The digest and the number of rows of the page which a replica with
    // mutation `m` returns.
    auto digest = [&] (const mutation& m, const query::partition_slice& slice, query::digest_algorithm algo) {
        query::result_memory_limiter l(std::numeric_limits<ssize_t>::max());
        query::result::builder builder(slice, query::result_options{query::result_request::result_and_digest, algo},
                l.new_data_read(query::max_result_size(query::result_memory_limiter::maximum_result_size), query::short_read::no).get(),
                query::max_tombstones);
        data_query(m.schema(), semaphore.make_permit(), make_source({m}), query::full_partition_range, slice, builder);
        auto result = builder.build();
        result.ensure_counts();
        return std::pair(*result.digest(), *result.row_count());
    };
    // Whether the digests of the pages of two replicas match. Each page
    // must have one row.
    auto digests_match = [&] (const mutation& m0, const mutation& m1, const query::partition_slice& slice, query::digest_algorithm algo) {
        const auto [d0, rows0] = digest(m0, slice, algo);
        const auto [d1, rows1] = digest(m1, slice, algo);
        BOOST_REQUIRE_EQUAL(rows0, 1);
        BOOST_REQUIRE_EQUAL(rows1, 1);
        return d0 == d1;
    };
    const auto old_algo = query::digest_algorithm::xxHash;
    const auto new_algo = query::digest_algorithm::xxHash_v2;

    const auto no_columns = partition_slice_builder(*s).with_no_static_columns().with_no_regular_columns().build();
    const auto only_v1 = partition_slice_builder(*s).with_no_static_columns().with_regular_column("v1").build();
    const auto only_s1 = partition_slice_builder(*s).with_static_column("s1").with_no_regular_columns().build();

    // The row is live through a different unselected cell on each replica.
    {
        mutation m0(s, pk);
        m0.set_clustered_cell(ck, v1, live(1));
        m0.set_clustered_cell(ck, v2, dead(4));
        mutation m1(s, pk);
        m1.set_clustered_cell(ck, v1, dead(3));
        m1.set_clustered_cell(ck, v2, live(2));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, old_algo));
        BOOST_REQUIRE(!digests_match(m0, m1, no_columns, new_algo));
    }

    // The row is live through its marker on replica 0, and through an
    // unselected cell on replica 1, which holds a later expired marker.
    {
        mutation m0(s, pk);
        m0.partition().apply_insert(*s, ck, 1);
        m0.set_clustered_cell(ck, v2, dead(4));
        mutation m1(s, pk);
        insert_expired(m1, 2);
        m1.set_clustered_cell(ck, v2, live(3));
        BOOST_REQUIRE(digests_match(m0, m1, only_v1, old_algo));
        BOOST_REQUIRE(!digests_match(m0, m1, only_v1, new_algo));
    }

    // A selected cell which has expired proves nothing. Both replicas hold
    // it. The row is live through an unselected cell on replica 0, which
    // holds a later expired marker, and through its marker on replica 1.
    {
        mutation m0(s, pk);
        m0.set_clustered_cell(ck, v1, expired(1));
        m0.set_clustered_cell(ck, v2, live(2));
        insert_expired(m0, 5);
        mutation m1(s, pk);
        m1.set_clustered_cell(ck, v1, expired(1));
        m1.set_clustered_cell(ck, v2, dead(3));
        m1.partition().apply_insert(*s, ck, 4);
        BOOST_REQUIRE(digests_match(m0, m1, only_v1, old_algo));
        BOOST_REQUIRE(!digests_match(m0, m1, only_v1, new_algo));
    }

    // Both replicas hold the same live selected cell, which survives the
    // merge. The digest then covers neither the marker nor the unselected
    // cells.
    {
        mutation m0(s, pk);
        m0.set_clustered_cell(ck, v1, live(1));
        mutation with_unselected_cell = m0;
        with_unselected_cell.set_clustered_cell(ck, v2, live(2));
        mutation with_marker = m0;
        with_marker.partition().apply_insert(*s, ck, 2);
        for (auto algo : {old_algo, new_algo}) {
            BOOST_REQUIRE(digests_match(m0, with_unselected_cell, only_v1, algo));
            BOOST_REQUIRE(digests_match(m0, with_marker, only_v1, algo));
            BOOST_REQUIRE(digests_match(with_unselected_cell, with_marker, only_v1, algo));
        }
    }

    // Both replicas hold the same live marker, which survives the merge.
    // The digest then does not cover the unselected cells.
    {
        mutation m0(s, pk);
        m0.partition().apply_insert(*s, ck, 1);
        mutation m1 = m0;
        m1.set_clustered_cell(ck, v2, live(2));
        BOOST_REQUIRE(digests_match(m0, m1, only_v1, new_algo));
    }

    // Different live markers do not match.
    {
        mutation m0(s, pk);
        m0.partition().apply_insert(*s, ck, 1);
        mutation m1(s, pk);
        m1.partition().apply_insert(*s, ck, 2);
        BOOST_REQUIRE(digests_match(m0, m1, only_v1, old_algo));
        BOOST_REQUIRE(!digests_match(m0, m1, only_v1, new_algo));
    }

    // The row has neither a live selected cell nor a live marker. The digest
    // covers its live cells, so replicas with the same live cells match, and
    // any other live cell makes the digests differ.
    {
        mutation m0(s, pk);
        m0.set_clustered_cell(ck, v2, live(1));
        mutation m1 = m0;
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, new_algo));
        m1.set_clustered_cell(ck, v1, live(2));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, old_algo));
        BOOST_REQUIRE(!digests_match(m0, m1, no_columns, new_algo));
    }

    // The digest does not cover dead cells. A replica which has not purged a
    // cell tombstone yet matches a replica which has.
    {
        mutation m0(s, pk);
        m0.set_clustered_cell(ck, v2, live(1));
        mutation m1 = m0;
        m1.set_clustered_cell(ck, v1, dead(2));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, old_algo));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, new_algo));
    }

    // The static row is live through a different unselected cell on each
    // replica, and the partition has no clustering row.
    {
        mutation m0(s, pk);
        m0.set_static_cell(s1, live(1));
        m0.set_static_cell(s2, dead(4));
        mutation m1(s, pk);
        m1.set_static_cell(s1, dead(3));
        m1.set_static_cell(s2, live(2));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, old_algo));
        BOOST_REQUIRE(!digests_match(m0, m1, no_columns, new_algo));

        // The same holds for a query which restricts the clustering key, but
        // always returns the static content.
        const auto row_a_and_static_content = partition_slice_builder(*s).with_no_static_columns().with_no_regular_columns()
                .with_range(query::clustering_range::make_singular(ck))
                .with_option<query::partition_slice::option::always_return_static_content>().build();
        BOOST_REQUIRE(digests_match(m0, m1, row_a_and_static_content, old_algo));
        BOOST_REQUIRE(!digests_match(m0, m1, row_a_and_static_content, new_algo));

        // A partition which returns a clustering row does not return a
        // static-only row. Its digest does not cover the unselected static
        // cells, whether the query restricts the clustering key or not.
        m0.partition().apply_insert(*s, ck, 5);
        m1.partition().apply_insert(*s, ck, 5);
        const auto row_a = partition_slice_builder(*s).with_no_static_columns().with_no_regular_columns()
                .with_range(query::clustering_range::make_singular(ck)).build();
        BOOST_REQUIRE(digests_match(m0, m1, row_a, new_algo));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, new_algo));
    }

    // Both replicas hold the same live selected static cell, which survives
    // the merge. The digest of the static-only row then does not cover the
    // unselected static cells.
    {
        mutation m0(s, pk);
        m0.set_static_cell(s1, live(1));
        mutation m1 = m0;
        m1.set_static_cell(s2, live(2));
        BOOST_REQUIRE(digests_match(m0, m1, only_s1, old_algo));
        BOOST_REQUIRE(digests_match(m0, m1, only_s1, new_algo));
    }

    // The digest of a static-only row does not cover dead static cells.
    {
        mutation m0(s, pk);
        m0.set_static_cell(s1, live(1));
        mutation m1 = m0;
        m1.set_static_cell(s2, dead(2));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, old_algo));
        BOOST_REQUIRE(digests_match(m0, m1, no_columns, new_algo));
    }

    // A collection is live if it has a live element.
    {
        const auto map_type = map_type_impl::get_instance(bytes_type, bytes_type, true);
        auto cs = schema_builder(this_smp_shard_count(), "ks", "cf_with_collection")
            .with_column("pk", bytes_type, column_kind::partition_key)
            .with_column("ck", bytes_type, column_kind::clustering_key)
            .with_column("c1", map_type, column_kind::regular_column)
            .with_column("v1", bytes_type, column_kind::regular_column)
            .build();
        const auto& c1 = *cs->get_column_definition("c1");
        const auto& cv1 = *cs->get_column_definition("v1");
        auto map_with = [&] (atomic_cell element) {
            collection_mutation_writer w{tombstone()};
            const bytes key("k");
            w.push_back(managed_bytes_view(bytes_view(key)), atomic_cell_view(element));
            return std::move(w).finish();
        };
        auto live_element = [] (api::timestamp_type ts) {
            return atomic_cell::make_live(*bytes_type, ts, bytes("v"), atomic_cell::collection_member::yes);
        };
        const auto only_c1 = partition_slice_builder(*cs).with_no_static_columns().with_regular_column("c1").build();

        // Both replicas hold the same selected map with a live element. The
        // digest does not cover the unselected cell.
        {
            mutation m0(cs, pk);
            m0.set_clustered_cell(ck, c1, map_with(live_element(1)));
            mutation m1 = m0;
            m1.set_clustered_cell(ck, cv1, live(2));
            BOOST_REQUIRE(digests_match(m0, m1, only_c1, old_algo));
            BOOST_REQUIRE(digests_match(m0, m1, only_c1, new_algo));
        }

        // Both replicas hold the same selected map, whose only element is
        // dead. It proves nothing. The row is live through its marker on
        // replica 0, and through an unselected cell on replica 1, which
        // holds a later expired marker.
        {
            mutation m0(cs, pk);
            m0.set_clustered_cell(ck, c1, map_with(dead(1)));
            m0.partition().apply_insert(*cs, ck, 2);
            m0.set_clustered_cell(ck, cv1, dead(5));
            mutation m1(cs, pk);
            m1.set_clustered_cell(ck, c1, map_with(dead(1)));
            insert_expired(m1, 3);
            m1.set_clustered_cell(ck, cv1, live(4));
            BOOST_REQUIRE(digests_match(m0, m1, only_c1, old_algo));
            BOOST_REQUIRE(!digests_match(m0, m1, only_c1, new_algo));
        }

        // The row is live through the same live element of an unselected map
        // on both replicas. The digest covers the live element, and not the
        // dead element which only replica 1 holds.
        {
            const auto no_cs_columns = partition_slice_builder(*cs).with_no_static_columns().with_no_regular_columns().build();
            const bytes k("k");
            const bytes l("l");
            mutation m0(cs, pk);
            m0.set_clustered_cell(ck, c1, map_with(live_element(1)));
            mutation m1(cs, pk);
            collection_mutation_writer w{tombstone()};
            const auto element = live_element(1);
            const auto dead_element = dead(2);
            w.push_back(managed_bytes_view(bytes_view(k)), atomic_cell_view(element));
            w.push_back(managed_bytes_view(bytes_view(l)), atomic_cell_view(dead_element));
            m1.set_clustered_cell(ck, c1, std::move(w).finish());
            BOOST_REQUIRE(digests_match(m0, m1, no_cs_columns, old_algo));
            BOOST_REQUIRE(digests_match(m0, m1, no_cs_columns, new_algo));

            // A different live element makes the digests differ.
            mutation m2(cs, pk);
            m2.set_clustered_cell(ck, c1, map_with(live_element(3)));
            BOOST_REQUIRE(digests_match(m0, m2, no_cs_columns, old_algo));
            BOOST_REQUIRE(!digests_match(m0, m2, no_cs_columns, new_algo));
        }
    }
}

namespace {

// A part of `other`, as a mutation of the partition of `base`: some cells,
// the marker or the tombstone of one clustering row, some static cells, a
// range tombstone, or the partition tombstone. It may be empty.
mutation random_part_of(const mutation& base, const mutation& other) {
    const auto& s = *base.schema();
    mutation part(base.schema(), base.decorated_key());
    // Copies each cell of `src` with a probability of 1 / `one_in`.
    auto copy_some_cells = [&] (column_kind kind, const row& src, auto& dst, int one_in) {
        src.for_each_cell([&] (column_id id, const atomic_cell_or_collection& c) {
            if (tests::random::get_int(one_in - 1) == 0) {
                const auto& def = s.column_at(kind, id);
                dst.apply(def, c.copy(*def.type));
            }
        });
    };
    std::vector<const rows_entry*> rows;
    for (const auto& e : other.partition().clustered_rows()) {
        if (!e.dummy()) {
            rows.push_back(&e);
        }
    }
    switch (tests::random::get_int(5)) {
    case 0:
        break;
    case 1:
    case 2:
        if (!rows.empty()) {
            const auto& e = *rows[tests::random::get_int(rows.size() - 1)];
            auto& r = part.partition().clustered_row(s, e.key());
            switch (tests::random::get_int(3)) {
            case 0:
                r.apply(e.row().marker());
                break;
            case 1:
                r.apply(e.row().deleted_at());
                break;
            default:
                copy_some_cells(column_kind::regular_column, e.row().cells(), r.cells(), 8);
                break;
            }
        }
        break;
    case 3:
        copy_some_cells(column_kind::static_column, other.partition().static_row().get(), part.partition().static_row().maybe_create(), 8);
        break;
    case 4:
        if (!other.partition().row_tombstones().empty()) {
            part.partition().apply_row_tombstone(s, other.partition().row_tombstones().begin()->tombstone());
        }
        break;
    case 5:
        part.partition().apply(other.partition().partition_tombstone());
        break;
    }
    return part;
}

// A slice which selects some columns of `s` at random, and sometimes
// restricts the clustering key.
query::partition_slice random_slice(random_mutation_generator& gen) {
    const auto& s = *gen.schema();
    auto builder = partition_slice_builder(s);
    builder.with_no_static_columns().with_no_regular_columns();
    // Selects each column with a probability of 1 / `one_in`. 0 selects none.
    auto select = [&] (auto&& columns, int one_in, auto add) {
        for (const auto& def : columns) {
            if (one_in && tests::random::get_int(one_in - 1) == 0) {
                add(def.name());
            }
        }
    };
    const std::array one_in{0, 1, 4, 32};
    select(s.regular_columns(), one_in[tests::random::get_int(3)], [&] (const bytes& name) { builder.with_regular_column(name); });
    select(s.static_columns(), one_in[tests::random::get_int(3)], [&] (const bytes& name) { builder.with_static_column(name); });
    if (tests::random::get_int(3) == 0) {
        builder.with_ranges(gen.make_random_ranges(2));
        if (tests::random::get_bool()) {
            builder.with_option<query::partition_slice::option::always_return_static_content>();
        }
    }
    return builder.build();
}

} // anonymous namespace

// Two replicas hold a common random mutation, and each of them also holds a
// random part of another mutation. For random queries, the test checks that:
// - if the xxHash digests of the two pages differ, their xxHash_v2 digests
//   differ too, so a coordinator repairs with xxHash_v2 whenever it repairs
//   with xxHash;
// - if the xxHash_v2 digests match, each page equals the page of a replica
//   which holds the merge of both, so a coordinator can return either page.
// It also requires that some different replicas have matching digests.
SEASTAR_THREAD_TEST_CASE(test_digest_of_random_replicas) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    for (auto counters : {random_mutation_generator::generate_counters::no, random_mutation_generator::generate_counters::yes}) {
        size_t matches_of_different_replicas = 0;
        size_t unsound_xxhash_matches = 0;
        // A generator of counters can generate only a limited number of
        // cells, so each round has a new one.
        for (int round = 0; round < 20; ++round) {
            random_mutation_generator gen(counters);
            // Few clustering keys, so that the rows of the mutations
            // overlap. The generator needs at least 6 * 6 keys for the
            // rows of one mutation.
            gen.set_key_cardinality(7);
            auto s = gen.schema();

            struct page {
                query::result_digest digest;
                query::result_set rows;
            };
            auto read = [&] (const mutation& m, const query::partition_slice& slice, query::digest_algorithm algo) {
                query::result_memory_limiter l(std::numeric_limits<ssize_t>::max());
                query::result::builder builder(slice, query::result_options{query::result_request::result_and_digest, algo},
                        l.new_data_read(query::max_result_size(query::result_memory_limiter::maximum_result_size), query::short_read::no).get(),
                        query::max_tombstones);
                data_query(s, semaphore.make_permit(), make_source({m}), query::full_partition_range, slice, builder);
                auto result = builder.build();
                return page{*result.digest(), query::result_set::from_raw_result(s, slice, result)};
            };

            for (int i = 0; i < 4; ++i) {
                const mutation base = gen();
                const mutation m0 = base + random_part_of(base, gen());
                const mutation m1 = base + random_part_of(base, gen());
                for (int j = 0; j < 8; ++j) {
                    const auto slice = random_slice(gen);
                    const auto xx0 = read(m0, slice, query::digest_algorithm::xxHash);
                    const auto xx1 = read(m1, slice, query::digest_algorithm::xxHash);
                    const auto v0 = read(m0, slice, query::digest_algorithm::xxHash_v2);
                    const auto v1 = read(m1, slice, query::digest_algorithm::xxHash_v2);
                    auto describe = [&] {
                        return format("slice {}\nreplica 0: {}\nreplica 1: {}", slice, m0, m1);
                    };
                    if (xx0.digest != xx1.digest && v0.digest == v1.digest) {
                        BOOST_FAIL(format("The xxHash digests differ, but the xxHash_v2 digests match. {}", describe()));
                    }
                    if (xx0.digest != xx1.digest) {
                        continue;
                    }
                    const auto merged = read(m0 + m1, slice, query::digest_algorithm::xxHash_v2);
                    const bool pages_equal_merge = v0.rows == merged.rows && v1.rows == merged.rows;
                    if (v0.digest == v1.digest) {
                        if (!pages_equal_merge) {
                            BOOST_FAIL(format("The xxHash_v2 digests match, but a page differs from the page of the merge. {}", describe()));
                        }
                        matches_of_different_replicas += m0 != m1;
                    } else {
                        unsound_xxhash_matches += !pages_equal_merge;
                    }
                }
            }
        }
        testlog.info("counters={}: {} matches of different replicas with xxHash_v2, {} matches with xxHash whose pages differ from the merge",
                bool(counters), matches_of_different_replicas, unsound_xxhash_matches);
        BOOST_REQUIRE_GT(matches_of_different_replicas, 0);
    }
}

SEASTAR_THREAD_TEST_CASE(test_frozen_mutation_consumer) {
    random_mutation_generator gen(random_mutation_generator::generate_counters::no);
    schema_ptr s = gen.schema();
    utils::chunked_vector<mutation> mutations = gen(1);
    const mutation& m = mutations[0];
    frozen_mutation fm = freeze(m);

    // sanity check unfreeze first
    mutation um = fm.unfreeze(s);
    BOOST_REQUIRE_EQUAL(um, m);

    // Rebuild mutation by consuming from the frozen_mutation
    mutation_rebuilder_v2 rebuilder(s);
    auto res = fm.consume(s, rebuilder);
    BOOST_REQUIRE(res.result);
    const auto& rebuilt = *res.result;
    BOOST_REQUIRE_EQUAL(rebuilt, m);
}

// Reproducer for #10598
SEASTAR_THREAD_TEST_CASE(test_reverse_range_tombstones) {
    auto now = gc_clock::now();
    tests::reader_concurrency_semaphore_wrapper semaphore;
    schema_ptr table_schema = make_schema();
    schema_ptr query_schema = table_schema->make_reversed();
    mutation m(table_schema, partition_key::from_single_value(*table_schema, "key1"));
    auto rt = range_tombstone(
            clustering_key::from_single_value(*table_schema, "ck0"), bound_kind::incl_start,
            clustering_key::from_single_value(*table_schema, "ck1"), bound_kind::incl_end,
            tombstone(api::timestamp_type(42), now)
    );
    m.partition().apply_delete(*table_schema, rt);
    auto src = make_source({m});
    auto slice = partition_slice_builder(*query_schema).reversed().build();
    reconcilable_result result = mutation_query(query_schema, semaphore.make_permit(), src, query::full_partition_range, slice, query::max_rows, query::max_partitions, now);
    assert_that(result.partitions().at(0).mut().unfreeze(query_schema)).is_equal_to(reverse(m));
}

// Does not fit into 32 bits, so both halves of the stored partition row limit are checked.
static constexpr uint64_t large_partition_row_limit = (uint64_t(1) << 32) + 3;

SEASTAR_THREAD_TEST_CASE(test_slice_builder_from_slice_keeps_all_properties) {
    const auto s = make_schema();
    const auto pk = partition_key::from_single_value(*s, "key1");
    auto make_ck_range = [&s] (bytes start, bytes end) {
        return query::clustering_range::make(
                {clustering_key::from_single_value(*s, std::move(start)), true},
                {clustering_key::from_single_value(*s, std::move(end)), false});
    };

    // Each property is set to a value which differs from the default one.
    const auto slice = partition_slice_builder(*s)
            .with_ranges({make_ck_range("ck1", "ck3"), make_ck_range("ck5", "ck7")})
            .with_static_column("s2")
            .with_regular_column("v2")
            .without_partition_key_columns()
            .with_option<query::partition_slice::option::bypass_cache>()
            .set_specific_ranges(query::specific_ranges(pk, {make_ck_range("ck2", "ck4")}))
            .with_partition_row_limit(large_partition_row_limit)
            .build();
    BOOST_REQUIRE_EQUAL(slice.partition_row_limit(), large_partition_row_limit);

    const auto rebuilt = partition_slice_builder(*s, slice).build();

    BOOST_REQUIRE_EQUAL(fmt::to_string(rebuilt.default_row_ranges()), fmt::to_string(slice.default_row_ranges()));
    BOOST_REQUIRE(std::ranges::equal(rebuilt.static_columns, slice.static_columns));
    BOOST_REQUIRE(std::ranges::equal(rebuilt.regular_columns, slice.regular_columns));
    BOOST_REQUIRE_EQUAL(rebuilt.options.mask(), slice.options.mask());
    BOOST_REQUIRE(rebuilt.get_specific_ranges());
    BOOST_REQUIRE(rebuilt.get_specific_ranges()->pk().equal(*s, pk));
    BOOST_REQUIRE_EQUAL(fmt::to_string(rebuilt.get_specific_ranges()->ranges()), fmt::to_string(slice.get_specific_ranges()->ranges()));
    BOOST_REQUIRE_EQUAL(rebuilt.partition_row_limit(), large_partition_row_limit);
}

SEASTAR_THREAD_TEST_CASE(test_slice_builder_from_slice_can_override_partition_row_limit) {
    const auto s = make_schema();
    const auto slice = partition_slice_builder(*s).with_partition_row_limit(large_partition_row_limit).build();

    BOOST_REQUIRE_EQUAL(partition_slice_builder(*s, slice).with_partition_row_limit(5).build().partition_row_limit(), 5);
}

// The slice reversing helpers rebuild the slice with the builder.
SEASTAR_THREAD_TEST_CASE(test_reversing_slice_keeps_partition_row_limit) {
    const auto s = make_schema();
    const auto reversed_schema = s->make_reversed();
    const auto slice = partition_slice_builder(*s).with_partition_row_limit(large_partition_row_limit).build();

    const auto reversed_slice = query::reverse_slice(*s, slice);
    BOOST_REQUIRE(reversed_slice.is_reversed());
    BOOST_REQUIRE_EQUAL(reversed_slice.partition_row_limit(), large_partition_row_limit);

    BOOST_REQUIRE_EQUAL(query::reverse_slice(*reversed_schema, reversed_slice).partition_row_limit(), large_partition_row_limit);
    BOOST_REQUIRE_EQUAL(query::legacy_reverse_slice_to_native_reverse_slice(*reversed_schema, reversed_slice).partition_row_limit(), large_partition_row_limit);
    BOOST_REQUIRE_EQUAL(query::native_reverse_slice_to_legacy_reverse_slice(*s, reversed_slice).partition_row_limit(), large_partition_row_limit);
}
