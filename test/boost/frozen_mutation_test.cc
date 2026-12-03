/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */


#include <boost/test/unit_test.hpp>

#include "test/lib/scylla_test_case.hh"
#include <seastar/testing/thread_test_case.hh>
#include <seastar/util/closeable.hh>

#include "mutation/frozen_mutation.hh"
#include "mutation/frozen_mutation_consumer.hh"
#include "mutation/async_utils.hh"
#include "mutation/collection_mutation.hh"
#include "schema/schema_builder.hh"
#include "test/lib/mutation_assertions.hh"
#include "test/lib/mutation_source_test.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "types/map.hh"

#include <seastar/core/thread.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include "readers/from_mutations.hh"
#include "readers/mutation_fragment_v1_stream.hh"

static schema_builder new_table() {
    return { this_smp_shard_count(), "some_keyspace", "some_table" };
}

static api::timestamp_type new_timestamp() {
    static api::timestamp_type t = 0;
    return t++;
};

static tombstone new_tombstone() {
    return { new_timestamp(), gc_clock::now() };
};

std::ostream& operator<<(std::ostream& os, const mutation_fragment::printer& p) {
    fmt::print(os, "{}", p);
    return os;
}

SEASTAR_THREAD_TEST_CASE(test_writing_and_reading) {
    for (auto do_freeze_gently : {false, true}) {
        for (auto do_unfreeze_gently : {false, true}) {
            testlog.debug("test_writing_and_reading: freeze_gently={} unfreeze_gently={}", do_freeze_gently, do_unfreeze_gently);
            for_each_mutation([&](const mutation &m) {
                auto frozen = do_freeze_gently ? freeze_gently(m).get() : freeze(m);
                BOOST_REQUIRE_EQUAL(frozen.schema_version(), m.schema()->version());
                BOOST_REQUIRE(frozen.decorated_key(*m.schema()).equal(*m.schema(), m.decorated_key()));
                auto unfrozen = do_unfreeze_gently ? unfreeze_gently(frozen, m.schema()).get() : frozen.unfreeze(m.schema());
                assert_that(unfrozen).is_equal_to(m);
            });
        }
    }
}

SEASTAR_TEST_CASE(test_application_of_partition_view_has_the_same_effect_as_applying_regular_mutation) {
    return seastar::async([] {
        mutation_application_stats app_stats;
        schema_ptr s = new_table()
                .with_column("pk_col", bytes_type, column_kind::partition_key)
                .with_column("ck_1", bytes_type, column_kind::clustering_key)
                .with_column("reg_1", bytes_type)
                .with_column("reg_2", bytes_type)
                .with_column("static_1", bytes_type, column_kind::static_column)
                .build();

        partition_key key = partition_key::from_single_value(*s, bytes("key"));
        clustering_key ck = clustering_key::from_deeply_exploded(*s, {data_value(bytes("ck"))});

        mutation m1(s, key);
        m1.partition().apply(new_tombstone());
        m1.set_clustered_cell(ck, "reg_1", data_value(bytes("val1")), new_timestamp());
        m1.set_clustered_cell(ck, "reg_2", data_value(bytes("val2")), new_timestamp());
        m1.partition().apply_insert(*s, ck, new_timestamp());
        m1.set_static_cell("static_1", data_value(bytes("val3")), new_timestamp());

        mutation m2(s, key);
        m2.set_clustered_cell(ck, "reg_1", data_value(bytes("val4")), new_timestamp());
        m2.partition().apply_insert(*s, ck, new_timestamp());
        m2.set_static_cell("static_1", data_value(bytes("val5")), new_timestamp());

        mutation m_frozen(s, key);
        m_frozen.partition().apply(*s, freeze(m1).partition(), *s, app_stats);
        m_frozen.partition().apply(*s, freeze(m2).partition(), *s, app_stats);

        mutation m_unfrozen(s, key);
        m_unfrozen.partition().apply(*s, m1.partition(), *s, app_stats);
        m_unfrozen.partition().apply(*s, m2.partition(), *s, app_stats);

        mutation m_refrozen(s, key);
        m_refrozen.partition().apply(*s, freeze(m1).unfreeze(s).partition(), *s, app_stats);
        m_refrozen.partition().apply(*s, freeze(m2).unfreeze(s).partition(), *s, app_stats);

        assert_that(m_unfrozen).is_equal_to(m_refrozen);
        assert_that(m_unfrozen).is_equal_to(m_frozen);
    });
}

SEASTAR_THREAD_TEST_CASE(test_frozen_mutation_fragment) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    for_each_mutation([&] (const mutation& m) {
        auto& s = *m.schema();
        std::vector<mutation_fragment> mfs;
        auto rd = mutation_fragment_v1_stream{make_mutation_reader_from_mutations(m.schema(), semaphore.make_permit(), { m })};
        auto close_rd = deferred_close(rd);
        rd.consume_pausable([&] (mutation_fragment mf) {
            mfs.emplace_back(std::move(mf));
            return stop_iteration::no;
        }).get();

        auto permit = semaphore.make_permit();
        for (auto&& mf : mfs) {
            auto refrozen_mf = freeze(s, mf).unfreeze(s, permit);
            if (!mf.equal(s, refrozen_mf)) {
                BOOST_FAIL("Expected " << mutation_fragment::printer(s, mf) << " got " << mutation_fragment::printer(s, refrozen_mf));
            }
        }
    });
}

static void check_frozen_mutation_fragments_v2(const schema_ptr& s, tests::reader_concurrency_semaphore_wrapper& semaphore, utils::chunked_vector<mutation> muts,
        size_t& full_partitions) {
    auto rd = make_mutation_reader_from_mutations(s, semaphore.make_permit(), std::move(muts));
    auto close_rd = deferred_close(rd);
    auto permit = semaphore.make_permit();
    while (auto mf = rd().get()) {
        full_partitions += mf->is_full_partition();
        auto refrozen_mf = freeze(*s, *mf).unfreeze(*s, permit);
        if (!mf->equal(*s, refrozen_mf)) {
            BOOST_FAIL(fmt::format("Expected {} got {}", mutation_fragment_v2::printer(*s, *mf), mutation_fragment_v2::printer(*s, refrozen_mf)));
        }
    }
}

SEASTAR_THREAD_TEST_CASE(test_frozen_mutation_fragment_v2) {
    tests::reader_concurrency_semaphore_wrapper semaphore;
    size_t full_partitions = 0;
    for_each_mutation([&] (const mutation& m) {
        check_frozen_mutation_fragments_v2(m.schema(), semaphore, {m}, full_partitions);
    });

    // Partitions of all shapes a schema without clustering columns allows,
    // read as full_partition fragments.
    auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
            .with_column("pk", utf8_type, column_kind::partition_key)
            .with_column("v", utf8_type)
            .build();
    const auto& v = *s->get_column_definition("v");
    const auto empty_ck = clustering_key::make_empty();
    auto keys = tests::generate_partition_keys(4, s);
    utils::chunked_vector<mutation> muts;
    // live row with marker
    muts.emplace_back(s, keys[0]);
    muts.back().partition().apply_insert(*s, empty_ck, 1);
    muts.back().set_clustered_cell(empty_ck, v, atomic_cell::make_live(*utf8_type, 1, serialized("a")));
    // row without marker, and partition tombstone
    muts.emplace_back(s, keys[1]);
    muts.back().partition().apply(tombstone(1, gc_clock::now()));
    muts.back().set_clustered_cell(empty_ck, v, atomic_cell::make_live(*utf8_type, 2, serialized("b")));
    // partition tombstone only
    muts.emplace_back(s, keys[2]);
    muts.back().partition().apply(tombstone(3, gc_clock::now()));
    // row tombstone only
    muts.emplace_back(s, keys[3]);
    muts.back().partition().apply_delete(*s, empty_ck, tombstone(4, gc_clock::now()));
    full_partitions = 0;
    check_frozen_mutation_fragments_v2(s, semaphore, std::move(muts), full_partitions);
    BOOST_REQUIRE_EQUAL(full_partitions, 4);
}

SEASTAR_TEST_CASE(test_deserialization_using_wrong_schema_throws) {
    return seastar::async([] {
        schema_ptr s1 = new_table()
            .with_column("pk_col", bytes_type, column_kind::partition_key)
            .with_column("reg_1", bytes_type)
            .with_column("reg_2", bytes_type)
            .build();

        schema_ptr s2 = new_table()
            .with_column("pk_col", bytes_type, column_kind::partition_key)
            .with_column("reg_0", bytes_type)
            .with_column("reg_1", bytes_type)
            .with_column("reg_2", bytes_type)
            .build();

        schema_ptr s3 = new_table()
            .with_column("pk_col", bytes_type, column_kind::partition_key)
            .with_column("reg_3", bytes_type)
            .without_column("reg_0", new_timestamp())
            .without_column("reg_1", new_timestamp())
            .build();

        schema_ptr s4 = new_table()
            .with_column("pk_col", bytes_type, column_kind::partition_key)
            .with_column("reg_1", int32_type)
            .with_column("reg_2", int32_type)
            .build();

        partition_key key = partition_key::from_single_value(*s1, bytes("key"));
        clustering_key ck = clustering_key::make_empty();

        mutation m(s1, key);
        m.set_clustered_cell(ck, "reg_1", data_value(bytes("val1")), new_timestamp());
        m.set_clustered_cell(ck, "reg_2", data_value(bytes("val2")), new_timestamp());

        for (auto s : {s2, s3, s4}) {
            BOOST_REQUIRE_THROW(freeze(m).unfreeze(s), schema_mismatch_error);
        }
    });
}

SEASTAR_TEST_CASE(frozen_mutation_is_consumed_in_order) {
    random_mutation_generator gen{random_mutation_generator::generate_counters::no};
    mutation m = gen();
    auto& s = m.schema();
    frozen_mutation fm{m};

    auto validate_consume = [] (schema_ptr s, const frozen_mutation& fm, const mutation& m) {
        testlog.info("Validating frozen_mutation::consume");
        auto c = validating_consumer(*s);
        fm.consume(s, c);

        testlog.info("Validating frozen_mutation::consume: rebuilding mutation");
        mutation_rebuilder_v2 rebuilder(s);
        auto rebuilt_mut = fm.consume(s, rebuilder).result;
        assert_that(rebuilt_mut).has_mutation();
        assert_that(std::move(*rebuilt_mut)).is_equal_to(m);
    };

    auto validate_consume_gently = [] (schema_ptr s, const frozen_mutation& fm, const mutation& m) -> future<> {
        testlog.info("Validating frozen_mutation::consume_gently");
        auto c = validating_consumer(*s);
        auto adaptor = frozen_mutation_consumer_adaptor(s, c);
        co_await fm.consume_gently(s, adaptor);

        testlog.info("Validating frozen_mutation::consume_gently: rebuilding mutation");
        mutation_rebuilder_v2 rebuilder(s);
        auto rebuilt_mut = fm.consume(s, rebuilder).result;
        assert_that(rebuilt_mut).has_mutation();
        assert_that(std::move(*rebuilt_mut)).is_equal_to(m);
    };

    validate_consume(s, fm, m);
    co_await validate_consume_gently(s, fm, m);

    // Add another random mutation and re-test
    testlog.info("Adding another random partition to mutation");
    m += gen();
    fm = freeze(m);

    validate_consume(s, fm, m);
    co_await validate_consume_gently(s, fm, m);
}

SEASTAR_THREAD_TEST_CASE(test_freeze_unfreeze_with_large_collection_cells) {
    const auto collection_type = map_type_impl::get_instance(int32_type, bytes_type, true);
    schema_ptr s = new_table()
        .with_column("pk", utf8_type, column_kind::partition_key)
        .with_column("ck", utf8_type, column_kind::clustering_key)
        .with_column("v_atomic", bytes_type)
        .with_column("v_collection", collection_type)
        .build();

    constexpr size_t cell_size_min = 8 * 1024;
    constexpr size_t cell_size_max = 15 * 1024;
    constexpr size_t num_entries = 50;
    constexpr size_t num_rows = 10;

    const partition_key pk = partition_key::from_single_value(*s, serialized("key"));
    mutation m(s, pk);
    const auto& cdef_atomic = *s->get_column_definition("v_atomic");
    const auto& cdef_collection = *s->get_column_definition("v_collection");

    auto make_atomic_cell = [&] (atomic_cell::collection_member cm) {
        const auto cell_size = tests::random::get_int(cell_size_min, cell_size_max);
        auto cell_value = tests::random::get_bytes(cell_size);
        return atomic_cell::make_live(*bytes_type, new_timestamp(), std::move(cell_value), cm);
    };

    for (size_t r = 0; r < num_rows; ++r) {
        const auto ck = clustering_key::from_single_value(*s, serialized(format("ck_{}", r)));

        m.set_clustered_cell(ck, cdef_atomic, atomic_cell_or_collection(make_atomic_cell(atomic_cell::collection_member::no)));

        collection_mutation_writer w({});
        for (size_t i = 0; i < num_entries; ++i) {
            auto k = int32_type->decompose(int32_t(i));
            w.push_back(bytes_view(k), make_atomic_cell(atomic_cell::collection_member::yes));
        }
        m.set_clustered_cell(ck, cdef_collection, atomic_cell_or_collection(std::move(w).finish()));
    }

    for (auto do_freeze_gently : {false, true}) {
        for (auto do_unfreeze_gently : {false, true}) {
            testlog.debug("test_freeze_unfreeze_with_large_collection_cells: freeze_gently={} unfreeze_gently={}", do_freeze_gently, do_unfreeze_gently);
            auto frozen = do_freeze_gently ? freeze_gently(m).get() : freeze(m);
            auto unfrozen = do_unfreeze_gently ? unfreeze_gently(frozen, s).get() : frozen.unfreeze(s);
            assert_that(unfrozen).is_equal_to(m);
        }
    }

    // Verify that unfreeze allocates far fewer objects than the old O(num_entries * num_rows) approach.
    // With the old code, each cell in a collection required a separate allocation, resulting in
    // O(num_entries * num_rows) allocations just for collection cells. With read_from_collection_cell_view(),
    // the entire collection is read into a single managed_bytes, so allocations are O(num_rows).
    {
        auto frozen = freeze(m);
        const auto mallocs_before = seastar::memory::stats().mallocs();
        auto unfrozen = frozen.unfreeze(s);
        const auto mallocs_during_unfreeze = seastar::memory::stats().mallocs() - mallocs_before;
        assert_that(unfrozen).is_equal_to(m);

        // The old O(num_entries * num_rows) code would do at least num_entries * num_rows allocations.
        // The new code should do significantly fewer.
        const auto old_code_alloc_lower_bound = num_entries * num_rows;
        testlog.info("test_freeze_unfreeze_with_large_collection_cells: mallocs during unfreeze: {} (old code lower bound: {})",
                mallocs_during_unfreeze, old_code_alloc_lower_bound);
        BOOST_REQUIRE_LT(mallocs_during_unfreeze, old_code_alloc_lower_bound);
    }
}
