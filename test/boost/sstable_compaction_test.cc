/*
 * Copyright (C) 2021-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <iterator>
#include <fmt/ranges.h>
#include <seastar/core/sstring.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/align.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/loop.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/short_streams.hh>
#include <seastar/util/file.hh>
#include <seastar/core/coroutine.hh>

#include "sstables/generation_type.hh"
#include "sstables/sstables.hh"
#include "compaction/compaction.hh"
#undef SEASTAR_TESTING_MAIN
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include <seastar/testing/test_fixture.hh>
#include <seastar/testing/on_internal_error.hh>
#include "schema/schema.hh"
#include "schema/schema_builder.hh"
#include "replica/database.hh"
#include "compaction/leveled_manifest.hh"
#include "sstables/metadata_collector.hh"
#include "sstables/sstable_writer.hh"
#include <memory>
#include "test/boost/sstable_test.hh"
#include "compaction/compaction_manager.hh"
#include "test/lib/tmpdir.hh"
#include "test/lib/s3_fixture.hh"
#include "utils/interval.hh"
#include "partition_slice_builder.hh"
#include "compaction/time_window_compaction_strategy.hh"
#include "compaction/leveled_compaction_strategy.hh"
#include "compaction/incremental_backlog_tracker.hh"
#include "test/lib/mutation_assertions.hh"
#include "test/lib/simple_schema.hh"
#include "test/lib/mutation_reader_assertions.hh"
#include "test/lib/sstable_run_based_compaction_strategy_for_tests.hh"
#include "test/lib/random_schema.hh"
#include "test/lib/error_injection.hh"
#include "test/lib/eventually.hh"
#include "mutation/mutation_compactor.hh"
#include "db/config.hh"
#include "mutation_writer/partition_based_splitting_writer.hh"
#include "compaction/compaction_group_view.hh"
#include "mutation/mutation_source_metadata.hh"
#include "mutation/mutation_partition.hh"

#include <stdio.h>
#include <ftw.h>
#include <unistd.h>
#include <boost/icl/interval_map.hpp>
#include <boost/lexical_cast.hpp>
#include "test/lib/test_services.hh"
#include "test/lib/cql_test_env.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/test_utils.hh"
#include "test/lib/eventually.hh"
#include "test/lib/gcs_fixture.hh"
#include "readers/from_mutations.hh"
#include "readers/from_fragments.hh"
#include "readers/combined.hh"
#include "utils/assert.hh"
#include "utils/pretty_printers.hh"
#include "sstables/exceptions.hh"
#include "sstables/storage.hh"
#include "sstables/object_storage_client.hh"
#include "sstables/sstable_version.hh"

BOOST_AUTO_TEST_SUITE(sstable_compaction_test)

namespace fs = std::filesystem;

using namespace sstables;
using compress_sstable = tests::random_schema_specification::compress_sstable;

static const sstring some_keyspace("ks");
static const sstring some_column_family("cf");

atomic_cell make_atomic_cell(data_type dt, bytes_view value, uint32_t ttl = 0, uint32_t expiration = 0) {
    if (ttl) {
        return atomic_cell::make_live(*dt, 0, value,
            gc_clock::time_point(gc_clock::duration(expiration)), gc_clock::duration(ttl));
    } else {
        return atomic_cell::make_live(*dt, 0, value);
    }
}

////////////////////////////////  Test basic compaction support

static std::vector<sstables::shared_sstable> make_compaction_fixture_sstables(test_env& env, schema_ptr s) {
    constexpr api::timestamp_type ts1 = 1;
    constexpr api::timestamp_type ts2 = 2;
    constexpr api::timestamp_type ts3 = 3;

    auto make_key = [&](std::string_view key) { return partition_key::from_exploded(*s, {to_bytes(sstring(key))}); };
    auto set_age = [&](mutation& m, int32_t value, api::timestamp_type ts) {
        m.set_clustered_cell(clustering_key::make_empty(), bytes("age"), data_value(value), ts);
    };
    auto set_height = [&](mutation& m, int32_t value, api::timestamp_type ts) {
        m.set_clustered_cell(clustering_key::make_empty(), bytes("height"), data_value(value), ts);
    };

    mutation la1_john(s, make_key("john"));
    set_age(la1_john, 30, ts1);
    mutation la1_nadav(s, make_key("nadav"));
    set_age(la1_nadav, 40, ts1);

    mutation la2_jerry(s, make_key("jerry"));
    set_age(la2_jerry, 40, ts2);
    set_height(la2_jerry, 170, ts2);
    mutation la2_nadav(s, make_key("nadav"));
    set_height(la2_nadav, 186, ts2);

    mutation la3_tom(s, make_key("tom"));
    set_age(la3_tom, 20, ts3);
    set_height(la3_tom, 180, ts3);
    mutation la3_john(s, make_key("john"));
    set_age(la3_john, 20, ts3);
    mutation la3_nadav(s, make_key("nadav"));
    la3_nadav.partition().apply(tombstone(ts3, gc_clock::time_point(gc_clock::duration(ts3))));

    auto sst_gen = env.make_sst_factory(s);
    return {
        make_sstable_containing(sst_gen, {std::move(la1_john), std::move(la1_nadav)}).get(),
        make_sstable_containing(sst_gen, {std::move(la2_jerry), std::move(la2_nadav)}).get(),
        make_sstable_containing(sst_gen, {std::move(la3_tom), std::move(la3_john), std::move(la3_nadav)}).get(),
    };
}

// mutation_reader for sstable keeping all the required objects alive.
static mutation_reader sstable_reader(shared_sstable sst, schema_ptr s, reader_permit permit) {
    return sst->as_mutation_source().make_mutation_reader(s, std::move(permit), query::full_partition_range, s->full_slice());
}

class strategy_control_for_test : public compaction::strategy_control {
    bool _has_ongoing_compaction;
    std::optional<std::vector<shared_sstable>> _candidates_opt;
public:
    explicit strategy_control_for_test(bool has_ongoing_compaction, std::optional<std::vector<shared_sstable>> candidates) noexcept
        : _has_ongoing_compaction(has_ongoing_compaction)
        , _candidates_opt(candidates) {}

    bool has_ongoing_compaction(compaction::compaction_group_view& table_s) const noexcept override {
        return _has_ongoing_compaction;
    }

    future<std::vector<sstables::shared_sstable>> candidates(compaction::compaction_group_view& t) const override {
        auto main_set = co_await t.main_sstable_set();
        co_return _candidates_opt.value_or(*main_set->all() | std::ranges::to<std::vector>());
    }

    future<std::vector<sstables::frozen_sstable_run>> candidates_as_runs(compaction::compaction_group_view& t) const override {
        if (!_candidates_opt) {
            auto main_set = co_await t.main_sstable_set();
            co_return main_set->all_sstable_runs();
        }
        std::unordered_map<sstables::run_id, lw_shared_ptr<sstables::sstable_run>> runs;
        for (const auto& sst : *_candidates_opt) {
            auto& run = runs[sst->run_identifier()];
            if (!run) {
                run = make_lw_shared<sstables::sstable_run>();
            }
            BOOST_REQUIRE(run->insert(sst));
        }
        co_return runs | std::views::values | std::views::transform([] (auto& run) {
            return sstables::frozen_sstable_run(std::move(run));
        }) | std::ranges::to<std::vector>();
    }
};

static std::unique_ptr<compaction::strategy_control> make_strategy_control_for_test(bool has_ongoing_compaction, std::optional<std::vector<shared_sstable>> candidates = std::nullopt) {
    return std::make_unique<strategy_control_for_test>(has_ongoing_compaction, std::move(candidates));
}

template <typename CompactionStrategy>
requires requires(CompactionStrategy cs, compaction::compaction_group_view& t, compaction::strategy_control& c) {
    { cs.get_sstables_for_compaction(t, c) } -> std::same_as<future<compaction::compaction_descriptor>>;
}
static future<compaction::compaction_descriptor> get_sstables_for_compaction(CompactionStrategy& cs, compaction::compaction_group_view& t, std::vector<shared_sstable> candidates) {
    auto control = make_strategy_control_for_test(false, std::move(candidates));
    co_return co_await cs.get_sstables_for_compaction(t, *control);
}

static void assert_table_sstable_count(table_for_tests& t, size_t expected_count) {
    testlog.info("sstable_set_size={}, live_sstable_count={}, expected={}", t->get_sstables()->size(), t->get_stats().live_sstable_count, expected_count);
    BOOST_REQUIRE(t->get_sstables()->size() == expected_count);
    BOOST_REQUIRE(uint64_t(t->get_stats().live_sstable_count) == expected_count);
}

static table_for_tests compaction_manager_basic_prepare(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    auto s = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family)
                .with_column("p1", utf8_type, column_kind::partition_key)
                .with_column("c1", utf8_type, column_kind::clustering_key)
                .with_column("r1", int32_type)
                .build();
    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);
    auto sst_gen = env.make_sst_factory(s);

    auto idx = std::vector<unsigned long>({1, 2, 3, 4});
    for (auto i : idx) {
        // create 4 sstables of similar size to be compacted later on.

        const column_definition& r1_col = *s->get_column_definition("r1");

        sstring k = "key" + to_sstring(i);
        auto key = partition_key::from_exploded(*s, {to_bytes(k)});
        auto c_key = clustering_key::from_exploded(*s, {to_bytes("abc")});

        mutation m(s, key);
        m.set_clustered_cell(c_key, r1_col, make_atomic_cell(int32_type, int32_type->decompose(1)));

        // Every sstable also holds the same shared partition, so that the sstables overlap.
        // Otherwise, ICS would splice their runs instead of compacting them.
        mutation shared(s, partition_key::from_exploded(*s, {to_bytes("shared_key")}));
        shared.set_clustered_cell(c_key, r1_col, make_atomic_cell(int32_type, int32_type->decompose(1)));

        auto sst = make_sstable_containing(sst_gen, {std::move(m), std::move(shared)}).get();
        column_family_test(cf).add_sstable(sst).get();
    }

    BOOST_REQUIRE(cf->sstables_count() == idx.size());
    close_cf.cancel();
    return cf;
}

void compaction_manager_basic(test_env& env) {
    table_for_tests cf = compaction_manager_basic_prepare(env);
    auto close_cf = deferred_stop(cf);
    auto& cm = cf->get_compaction_manager();
    cf->trigger_compaction();
    // wait for submitted job to finish and there is no pending tasks
    do_until([&cm] {
        return (cm.get_stats().completed_tasks > 0 &&
                cm.get_stats().pending_tasks == 0);
    }, [] {
        return sleep(std::chrono::milliseconds(100));
    }).wait();
    // test no more running compactions
    BOOST_CHECK_EQUAL(cm.get_stats().active_tasks, 0);
    // test compaction successfully finished
    BOOST_CHECK_EQUAL(cm.get_stats().completed_tasks, 1);
    BOOST_CHECK_EQUAL(cm.get_stats().errors, 0);

    // expect sstables of cf to be compacted.
    BOOST_CHECK_EQUAL(cf->sstables_count(), 1);
}

SEASTAR_TEST_CASE(compaction_manager_basic_test) {
    return test_env::do_with_async([](test_env& env) { compaction_manager_basic(env); });
}

SEASTAR_TEST_CASE(compaction_manager_basic_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compaction_manager_basic(env); },
                                   test_env_config{
                                       .storage = make_test_object_storage_options("S3"),
                                   });
}

SEASTAR_FIXTURE_TEST_CASE(compaction_manager_basic_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compaction_manager_basic(env); },
                                   test_env_config{
                                       .storage = make_test_object_storage_options("GS"),
                                   });
}

// maybe_wait_for_sstable_count_reduction() submits the table for compaction only if it waits,
// and it returns as soon as the job is taken, so a started compaction tells it waited.
static bool compaction_started(const compaction::compaction_manager& cm) {
    const auto& stats = cm.get_stats();
    return stats.pending_tasks + stats.active_tasks + stats.completed_tasks > 0;
}

// LCS pushes L1 into L2 while L2 is less than fan-out times larger, so the strategy's next job
// is the only L1 sstable and the 40 L2 sstables it overlaps, each a run of its own: 41 runs,
// above the threshold of maybe_wait_for_sstable_count_reduction(), while L0 is empty.
static table_for_tests make_lcs_table_with_fragmented_l2(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family)
                .with_column("p1", utf8_type, column_kind::partition_key)
                .with_column("c1", utf8_type, column_kind::clustering_key)
                .with_column("r1", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::leveled);
    auto s = builder.build();
    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    auto sst_gen = env.make_sst_factory(s);

    const column_definition& r1_col = *s->get_column_definition("r1");
    auto c_key = clustering_key::from_exploded(*s, {to_bytes("abc")});
    auto make_mutation = [&] (const dht::decorated_key& key) {
        mutation m(s, key);
        m.set_clustered_cell(c_key, r1_col, make_atomic_cell(int32_type, int32_type->decompose(1)));
        return m;
    };

    utils::chunked_vector<mutation> all;
    for (const auto& key : tests::generate_partition_keys(40, s)) {
        auto sst = make_sstable_containing(sst_gen, {make_mutation(key)}).get();
        sst->set_sstable_level(2);
        column_family_test(cf).add_sstable(sst).get();
        all.push_back(make_mutation(key));
    }
    auto wide = make_sstable_containing(sst_gen, std::move(all)).get();
    wide->set_sstable_level(1);
    column_family_test(cf).add_sstable(wide).get();

    close_cf.cancel();
    return cf;
}

// A memtable flush waits for compaction only if the next job compacts flushed sstables.
// Otherwise, with LCS, a flush could block on a job of higher levels, and writes with it.
// Reproduces https://scylladb.atlassian.net/browse/SCYLLADB-7228
SEASTAR_TEST_CASE(sstable_count_reduction_wait_skips_job_without_filtered_sstables_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto cf = make_lcs_table_with_fragmented_l2(env);
        auto close_cf = deferred_stop(cf);
        auto& cm = cf->get_compaction_manager();

        cm.maybe_wait_for_sstable_count_reduction(cf.as_compaction_group_view(),
                [] (const sstables::shared_sstable&) { return false; }, [] {}).get();

        BOOST_REQUIRE(!compaction_started(cm));
    });
}

SEASTAR_TEST_CASE(sstable_count_reduction_wait_waits_for_job_with_filtered_sstables_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto cf = make_lcs_table_with_fragmented_l2(env);
        auto close_cf = deferred_stop(cf);
        auto& cm = cf->get_compaction_manager();

        // The L1 sstable stands in for a flushed one in the job.
        cm.maybe_wait_for_sstable_count_reduction(cf.as_compaction_group_view(),
                [] (const sstables::shared_sstable& sst) { return sst->get_sstable_level() == 1; }, [] {}).get();

        BOOST_REQUIRE(compaction_started(cm));
    });
}

// With min_threshold raised above max_threshold and enforced, ICS never compacts a tier on its own,
// so flushed runs pile up until a cross-tier job, which isn't capped at max_threshold, compacts them.
// The runs min_threshold lets pile up are expected, so a flush doesn't wait on such a job. Here a
// space amplification job of 40 small flushed runs and a large one spans 41 runs, under a
// min_threshold of 64.
// Refs https://scylladb.atlassian.net/browse/SCYLLADB-7228
SEASTAR_TEST_CASE(sstable_count_reduction_wait_skips_ics_cross_tier_job_below_min_threshold_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family)
                    .with_column("p1", utf8_type, column_kind::partition_key)
                    .with_column("r1", bytes_type);
        builder.set_compaction_strategy(compaction::compaction_strategy_type::incremental);
        builder.set_compaction_strategy_options({
            {"space_amplification_goal", "1.75"},
            // Small runs would otherwise all fall into the same tier.
            {"min_sstable_size", "0"},
        });
        builder.set_min_compaction_threshold(64);
        builder.set_compressor_params(compression_parameters::no_compression());
        auto s = builder.build();
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto sst_gen = env.make_sst_factory(s);
        auto& cm = cf->get_compaction_manager();

        const column_definition& r1_col = *s->get_column_definition("r1");
        auto make_mutation = [&] (const dht::decorated_key& key, size_t value_size) {
            mutation m(s, key);
            m.set_clustered_cell(clustering_key::make_empty(), r1_col, make_atomic_cell(bytes_type, bytes(value_size, int8_t(1))));
            return m;
        };
        const auto keys = tests::generate_partition_keys(41, s);
        for (size_t i = 0; i < keys.size(); i++) {
            const size_t value_size = i < 1 ? 20 * 1024 : 1024;
            column_family_test(cf).add_sstable(make_sstable_containing(sst_gen, {make_mutation(keys[i], value_size)}).get()).get();
        }

        auto desc = cf->get_compaction_strategy().get_sstables_for_compaction(cf.as_compaction_group_view(), cm.get_strategy_control()).get();
        BOOST_REQUIRE_EQUAL(desc.sstables.size(), keys.size());

        cm.maybe_wait_for_sstable_count_reduction(cf.as_compaction_group_view(),
                [] (const sstables::shared_sstable&) { return true; }, [] {}).get();

        BOOST_REQUIRE(!compaction_started(cm));
    });
}

// ICS and TWCS cap a job at max_threshold runs, which is never above the threshold of
// maybe_wait_for_sstable_count_reduction(), so a flush doesn't wait on them even when every
// sstable of the job was flushed. 40 overlapping runs of similar size make a capped job.
// Refs https://scylladb.atlassian.net/browse/SCYLLADB-7228
static void test_sstable_count_reduction_wait_with_capped_jobs(test_env& env, compaction::compaction_strategy_type type) {
    auto builder = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family)
                .with_column("p1", utf8_type, column_kind::partition_key)
                .with_column("c1", utf8_type, column_kind::clustering_key)
                .with_column("r1", int32_type);
    builder.set_compaction_strategy(type);
    auto s = builder.build();
    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    auto sst_gen = env.make_sst_factory(s);
    auto& cm = cf->get_compaction_manager();

    auto c_key = clustering_key::from_exploded(*s, {to_bytes("abc")});
    // A current timestamp places the data of TWCS in the current window.
    auto make_mutation = [&] (const dht::decorated_key& key) {
        mutation m(s, key);
        m.set_clustered_cell(c_key, bytes("r1"), data_value(int32_t(1)), api::new_timestamp());
        return m;
    };
    const auto keys = tests::generate_partition_keys(41, s);
    for (size_t i = 1; i < keys.size(); i++) {
        // The first key is in every sstable, so that the sstables overlap and ICS compacts them
        // instead of splicing their runs.
        auto sst = make_sstable_containing(sst_gen, {make_mutation(keys[0]), make_mutation(keys[i])}).get();
        column_family_test(cf).add_sstable(sst).get();
    }

    auto desc = cf->get_compaction_strategy().get_sstables_for_compaction(cf.as_compaction_group_view(), cm.get_strategy_control()).get();
    BOOST_REQUIRE(!desc.sstables.empty());
    BOOST_REQUIRE_LE(desc.sstables.size(), 32);

    cm.maybe_wait_for_sstable_count_reduction(cf.as_compaction_group_view(),
            [] (const sstables::shared_sstable&) { return true; }, [] {}).get();

    BOOST_REQUIRE(!compaction_started(cm));
}

SEASTAR_TEST_CASE(sstable_count_reduction_wait_skips_capped_ics_job_test) {
    return test_env::do_with_async([] (test_env& env) {
        test_sstable_count_reduction_wait_with_capped_jobs(env, compaction::compaction_strategy_type::incremental);
    });
}

SEASTAR_TEST_CASE(sstable_count_reduction_wait_skips_capped_twcs_job_test) {
    return test_env::do_with_async([] (test_env& env) {
        test_sstable_count_reduction_wait_with_capped_jobs(env, compaction::compaction_strategy_type::time_window);
    });
}

// A compaction which fails with a storage_io_error.
class storage_io_error_compaction_task : public compaction::compaction_task_executor {
    gate::holder _hold;
public:
    storage_io_error_compaction_task(compaction::compaction_manager& cm, compaction::compaction_group_view& t)
        : compaction::compaction_task_executor(cm, compaction::throw_if_stopping::no, &t, compaction::compaction_type::Compaction, "storage_io_error")
        , _hold(hold_compaction_state_gate())
    {}
protected:
    virtual future<compaction::compaction_manager::compaction_stats_opt> do_run() override {
        setup_new_compaction();
        co_await coroutine::maybe_yield();
        throw storage_io_error(EIO, "injected storage io error");
    }
};

// A storage_io_error makes the compaction manager stop while the failed compaction is still
// registered with the task manager. Stopping aborts that task, which used to crash with the
// task manager of the test environment, as it isn't owned by a sharded<task_manager>.
SEASTAR_TEST_CASE(compaction_manager_stops_on_storage_io_error_test) {
    return test_env::do_with_async([](test_env& env) {
        auto cf = env.make_table_for_tests(table_for_tests::make_default_schema());
        auto close_cf = deferred_stop(cf);
        auto& tcm = env.test_compaction_manager();
        auto task = make_shared<storage_io_error_compaction_task>(tcm.get_compaction_manager(), cf.as_compaction_group_view());
        BOOST_REQUIRE_THROW(tcm.perform_compaction_as_task(task).get(), storage_io_error);
    });
}

static void regular_compaction_quarantines_malformed_sstable(test_env& env, sstable_version_types version, compress_sstable compress) {
    sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
    simple_schema ss;
    schema_builder builder(ss.schema());
    if (!compress) {
        builder.set_compressor_params(compression_parameters::no_compression());
    }
    auto cf = env.make_table_for_tests(builder.build());
    auto& cm = cf->get_compaction_manager();
    auto close_cf = deferred_stop(cf);
    cf->set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);

    auto ssts = add_same_size_sstables(env, cf, ss, version, cf->schema()->min_compaction_threshold());
    auto malformed = ssts[1];
    slightly_corrupt_sstable(malformed);

    cf->trigger_compaction();
    BOOST_REQUIRE(eventually_true([&] {
        return malformed->is_quarantined() && cm.get_stats().pending_tasks == 0 && cm.get_stats().active_tasks == 0;
    }));

    BOOST_REQUIRE_EQUAL(cm.get_stats().errors, 1);
    for (auto& sst : ssts) {
        if (sst != malformed) {
            BOOST_REQUIRE(!sst->is_quarantined());
        }
    }
}

SEASTAR_TEST_CASE(regular_compaction_quarantines_malformed_sstable_me_test) {
    return test_env::do_with_async([](test_env& env) { regular_compaction_quarantines_malformed_sstable(env, sstable_version_types::me, compress_sstable::yes); });
}

SEASTAR_TEST_CASE(regular_compaction_quarantines_malformed_sstable_me_uncompressed_test) {
    return test_env::do_with_async([](test_env& env) { regular_compaction_quarantines_malformed_sstable(env, sstable_version_types::me, compress_sstable::no); });
}

SEASTAR_TEST_CASE(regular_compaction_quarantines_malformed_sstable_mt_test) {
    return test_env::do_with_async([](test_env& env) { regular_compaction_quarantines_malformed_sstable(env, sstable_version_types::mt, compress_sstable::yes); });
}

SEASTAR_TEST_CASE(regular_compaction_quarantines_malformed_sstable_mt_uncompressed_test) {
    return test_env::do_with_async([](test_env& env) { regular_compaction_quarantines_malformed_sstable(env, sstable_version_types::mt, compress_sstable::no); });
}

SEASTAR_TEST_CASE(regular_compaction_quarantines_multiple_malformed_sstables_test) {
    return test_env::do_with_async([](test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        simple_schema ss;
        auto cf = env.make_table_for_tests(ss.schema());
        auto& cm = cf->get_compaction_manager();
        auto close_cf = deferred_stop(cf);
        cf->set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);

        auto ssts = add_same_size_sstables(env, cf, ss, sstables::get_highest_sstable_version(), cf->schema()->min_compaction_threshold() + 2);
        auto malformed = std::vector{ssts[1], ssts[3]};
        for (auto& sst : malformed) {
            slightly_corrupt_sstable(sst);
        }

        cf->trigger_compaction();
        BOOST_REQUIRE(eventually_true([&] {
            for (const auto& sst : ssts) {
                if (!std::ranges::contains(malformed, sst) && cf->get_sstables()->contains(sst)) {
                    return false; // Not yet compacted.
                }
            }
            return std::ranges::all_of(malformed, &sstables::sstable::is_quarantined)
                    && cm.get_stats().pending_tasks == 0 && cm.get_stats().active_tasks == 0;
        }));

        BOOST_REQUIRE_EQUAL(cm.get_stats().errors, malformed.size());
    });
}

SEASTAR_TEST_CASE(regular_compaction_quarantine_failure_test) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return test_env::do_with_async([](test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        scoped_error_injection quarantine_error{"regular_compaction_quarantine_fail"};
        simple_schema ss;
        auto cf = env.make_table_for_tests(ss.schema());
        auto& cm = cf->get_compaction_manager();
        auto close_cf = deferred_stop(cf);
        cf->set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);

        auto ssts = add_same_size_sstables(env, cf, ss, sstables::get_highest_sstable_version(), cf->schema()->min_compaction_threshold());
        auto malformed = ssts[1];
        slightly_corrupt_sstable(malformed);

        cf->trigger_compaction();
        BOOST_REQUIRE(eventually_true([&] {
            return cm.get_stats().errors > 0 && cm.get_stats().pending_tasks == 0 && cm.get_stats().active_tasks == 0;
        }));

        // Counted once by maybe_retry() for the abort, not again for the malformed sstable.
        BOOST_REQUIRE_EQUAL(cm.get_stats().errors, 1);
        for (auto& sst : ssts) {
            BOOST_REQUIRE(!sst->is_quarantined());
            BOOST_REQUIRE(cf->get_sstables()->contains(sst));
        }
    });
}

void regular_compaction_validate_test(test_env& env, bool auto_scrub_enabled) {
    table_for_tests cf = compaction_manager_basic_prepare(env);
    auto close_cf = deferred_stop(cf);
    auto& cm = cf->get_compaction_manager();

    auto ssts = cf->get_sstables();
    BOOST_REQUIRE(!ssts->empty());
    auto sst = ssts->begin()->get()->shared_from_this();
    sst->set_scrub_time(db_clock::from_time_t(0));
    slightly_corrupt_sstable(sst, component_type::TOC);

    if (auto_scrub_enabled) {
        cf->set_scrub_period(std::chrono::hours(1));
    }

    cf->trigger_compaction();
    // wait for submitted job to finish and there is no pending tasks
    do_until([&cm, auto_scrub_enabled] {
        if (auto_scrub_enabled) {
            return cm.get_stats().errors > 0 && cm.get_stats().pending_tasks == 0;
        }
        return cm.get_stats().completed_tasks > 0 && cm.get_stats().pending_tasks == 0;
    }, [] {
        return sleep(std::chrono::milliseconds(100));
    }).wait();

    if (auto_scrub_enabled) {
        BOOST_REQUIRE(sst->is_quarantined());
    } else {
        BOOST_REQUIRE(!sst->is_quarantined());
    }
}

SEASTAR_TEST_CASE(regular_compaction_validates_sstables_which_should_be_scrubbed_auto_scrub_enabled) {
    return test_env::do_with_async([] (test_env& env) {
         regular_compaction_validate_test(env, true);
    });
}

SEASTAR_TEST_CASE(regular_compaction_validates_sstables_which_should_be_scrubbed_auto_scrub_disabled) {
    return test_env::do_with_async([] (test_env& env) {
         regular_compaction_validate_test(env, false);
    });
}

void compact(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    // The "compaction" sstable was created with the following schema:
    // CREATE TABLE compaction (
    //        name text,
    //        age int,
    //        height int,
    //        PRIMARY KEY (name)
    //);
    auto builder = schema_builder(this_smp_shard_count(), "tests", "compaction")
        .with_column("name", utf8_type, column_kind::partition_key)
        .with_column("age", int32_type)
        .with_column("height", int32_type);
    builder.set_comment("Example table for compaction");
    builder.set_gc_grace_seconds(std::numeric_limits<int32_t>::max());
    auto s = builder.build();
    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);

    auto sstables = make_compaction_fixture_sstables(env, s);
    std::vector<shared_sstable> new_sstables;
    auto new_sstable = [&] {
        auto sst = env.make_sstable(cf->schema());
        new_sstables.push_back(sst);
        return sst;
    };
    compact_sstables(env, compaction::compaction_descriptor(std::move(sstables)), cf, new_sstable).get();
    // Verify that the compacted sstable has the right content. We expect to see:
    //  name  | age | height
    // -------+-----+--------
    //  jerry |  40 |    170
    //    tom |  20 |    180
    //   john |  20 |   deleted
    //   nadav - deleted partition
    BOOST_REQUIRE_EQUAL(new_sstables.size(), 1);
    auto sst = env.reusable_sst(s, new_sstables[0]).get();
    auto reader = sstable_reader(sst, s, env.make_reader_permit());
    auto close_reader = deferred_close(reader);
    auto verify_mutation = [&] (std::function<void(mutation_opt)> verify) {
        std::invoke(verify, read_mutation_from_mutation_reader(reader).get());
    };
    verify_mutation([&] (mutation_opt m) {
        BOOST_REQUIRE(m);
        BOOST_REQUIRE(m->key().equal(*s, partition_key::from_singular(*s, data_value(sstring("jerry")))));
        BOOST_REQUIRE(!m->partition().partition_tombstone());
        auto rows = m->partition().clustered_rows();
        BOOST_REQUIRE(rows.calculate_size() == 1);
        auto &row = rows.begin()->row();
        BOOST_REQUIRE(!row.deleted_at());
        auto &cells = row.cells();
        auto& cdef1 = *s->get_column_definition("age");
        auto& cdef2 = *s->get_column_definition("height");
        BOOST_REQUIRE(cells.cell_at(cdef1.id).as_atomic_cell(cdef1).value() == managed_bytes({0,0,0,40}));
        BOOST_REQUIRE(cells.cell_at(cdef2.id).as_atomic_cell(cdef2).value() == managed_bytes({0,0,0,(int8_t)170}));
    });
    verify_mutation([&] (mutation_opt m) {
        BOOST_REQUIRE(m);
        BOOST_REQUIRE(m->key().equal(*s, partition_key::from_singular(*s, data_value(sstring("tom")))));
        BOOST_REQUIRE(!m->partition().partition_tombstone());
        auto rows = m->partition().clustered_rows();
        BOOST_REQUIRE(rows.calculate_size() == 1);
        auto &row = rows.begin()->row();
        BOOST_REQUIRE(!row.deleted_at());
        auto &cells = row.cells();
        auto& cdef1 = *s->get_column_definition("age");
        auto& cdef2 = *s->get_column_definition("height");
        BOOST_REQUIRE(cells.cell_at(cdef1.id).as_atomic_cell(cdef1).value() == managed_bytes({0,0,0,20}));
        BOOST_REQUIRE(cells.cell_at(cdef2.id).as_atomic_cell(cdef2).value() == managed_bytes({0,0,0,(int8_t)180}));
    });
    verify_mutation([&] (mutation_opt m) {
        BOOST_REQUIRE(m);
        BOOST_REQUIRE(m->key().equal(*s, partition_key::from_singular(*s, data_value(sstring("john")))));
        BOOST_REQUIRE(!m->partition().partition_tombstone());
        auto rows = m->partition().clustered_rows();
        BOOST_REQUIRE(rows.calculate_size() == 1);
        auto &row = rows.begin()->row();
        BOOST_REQUIRE(!row.deleted_at());
        auto &cells = row.cells();
        auto& cdef1 = *s->get_column_definition("age");
        auto& cdef2 = *s->get_column_definition("height");
        BOOST_REQUIRE(cells.cell_at(cdef1.id).as_atomic_cell(cdef1).value() == managed_bytes({0,0,0,20}));
        BOOST_REQUIRE(!cells.find_cell(cdef2.id).has_value());
    });
    verify_mutation([&] (mutation_opt m) {
        BOOST_REQUIRE(m);
        BOOST_REQUIRE(m->key().equal(*s, partition_key::from_singular(*s, data_value(sstring("nadav")))));
        BOOST_REQUIRE(m->partition().partition_tombstone());
        auto rows = m->partition().clustered_rows();
        BOOST_REQUIRE(rows.calculate_size() == 0);
    });
    verify_mutation([&] (mutation_opt m) {
        BOOST_REQUIRE(!m);
    });
}

SEASTAR_TEST_CASE(compact_test) {
    return sstables::test_env::do_with_async([](sstables::test_env& env) { compact(env); });
}

SEASTAR_TEST_CASE(compact_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return sstables::test_env::do_with_async([](sstables::test_env& env) { compact(env); },
                                             test_env_config{
                                                 .storage = make_test_object_storage_options("S3"),
                                             });
}

SEASTAR_FIXTURE_TEST_CASE(compact_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return sstables::test_env::do_with_async([](sstables::test_env& env) { compact(env); },
                                             test_env_config{
                                                 .storage = make_test_object_storage_options("GS"),
                                             });
}

static std::vector<sstables::shared_sstable> get_candidates_for_leveled_strategy(replica::column_family& cf) {
    std::vector<sstables::shared_sstable> candidates;
    candidates.reserve(cf.sstables_count());
    for (auto sstables = cf.get_sstables(); auto& entry : *sstables) {
        candidates.push_back(entry);
    }
    return candidates;
}

struct compact_sstables_result {
    std::vector<sstables::shared_sstable> input_sstables;
    std::vector<sstables::shared_sstable> output_sstables;
};

// Return vector of sstables generated by compaction. Only relevant for leveled one.
static future<compact_sstables_result> compact_sstables(test_env& env, std::vector<sstables::shared_sstable> sstables_to_compact, size_t create_sstables,
        uint64_t min_sstable_size, compaction::compaction_strategy_type strategy) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    return seastar::async(
            [&env, sstables = std::move(sstables_to_compact), create_sstables, min_sstable_size, strategy] () mutable {
        schema_builder builder(this_smp_shard_count(), some_keyspace, some_column_family);
        builder.with_column("p1", utf8_type, column_kind::partition_key);
        builder.with_column("c1", utf8_type, column_kind::clustering_key);
        builder.with_column("r1", utf8_type);
        builder.set_compressor_params(compression_parameters::no_compression());
        builder.set_min_compaction_threshold(4);
        auto s = builder.build(schema_builder::compact_storage::no);
        auto sst_gen = env.make_sst_factory(s);

        auto cf = env.make_table_for_tests(s);
        auto stop_cf = deferred_stop(cf);

        std::vector<sstables::shared_sstable> created;

        if (create_sstables) {
            for (unsigned i = 0; i < create_sstables; i++) {
                const column_definition& r1_col = *s->get_column_definition("r1");

                auto sst = sst_gen();
                sstring k = "key" + to_sstring(sst->generation());
                auto key = partition_key::from_exploded(*s, {to_bytes(k)});
                auto c_key = clustering_key::from_exploded(*s, {to_bytes("abc")});

                mutation m(s, key);
                m.set_clustered_cell(c_key, r1_col, make_atomic_cell(utf8_type, bytes(min_sstable_size, 'a')));

                sst = make_sstable_containing(sst, {std::move(m)}).get();
                sstables.push_back(sst);
            }
        }

        auto new_sstable = [&] {
            auto sst = sst_gen();
            created.push_back(sst);
            return sst;
        };

        if (strategy == compaction::compaction_strategy_type::size_tiered) {
            // Calling function that will return a list of sstables to compact based on size-tiered compaction,
            // as done by ICS, which STCS is an alias of.
            int min_threshold = cf->schema()->min_compaction_threshold();
            int max_threshold = cf->schema()->max_compaction_threshold();
            auto sstables_to_compact = compaction::incremental_compaction_strategy::runs_to_sstables(
                    compaction::incremental_compaction_strategy::most_interesting_bucket(compaction::incremental_compaction_strategy::sstables_to_runs(sstables),
                    min_threshold, max_threshold, compaction::incremental_compaction_strategy_options()));
            // We do expect that all candidates were selected for compaction (in this case).
            BOOST_REQUIRE(sstables_to_compact.size() == sstables.size());
            (void)compact_sstables(env, compaction::compaction_descriptor(std::move(sstables_to_compact)), cf, new_sstable).get();
        } else if (strategy == compaction::compaction_strategy_type::leveled) {
            std::vector<sstables::shared_sstable> candidates;
            candidates.reserve(sstables.size());
            for (auto& sst : sstables) {
                BOOST_REQUIRE(sst->get_sstable_level() == 0);
                BOOST_REQUIRE(sst->data_size() >= min_sstable_size);
                candidates.push_back(sst);
            }
            compaction::incremental_compaction_strategy_options ics_options;
            compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, 1, ics_options);
            std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
            std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
            auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
            BOOST_REQUIRE(candidate.sstables.size() == sstables.size());
            BOOST_REQUIRE(candidate.level == 1);
            BOOST_REQUIRE(candidate.max_sstable_bytes == 1024*1024);

            (void)compact_sstables(env, compaction::compaction_descriptor(std::move(candidate.sstables),
                candidate.level, 1024*1024), cf, new_sstable).get();
        } else {
            throw std::runtime_error("unexpected strategy");
        }

        return compact_sstables_result{std::move(sstables), std::move(created)};
    });
}

static future<compact_sstables_result> create_and_compact_sstables(test_env& env, size_t create_sstables) {
    uint64_t min_sstable_size = 50;
    auto res = co_await compact_sstables(env, {}, create_sstables, min_sstable_size, compaction::compaction_strategy_type::size_tiered);
    // size tiered compaction will output at most one sstable, let's SCYLLA_ASSERT that.
    BOOST_REQUIRE(res.output_sstables.size() == 1);
    co_return res;
}

static future<compact_sstables_result> compact_sstables(test_env& env, std::vector<sstables::shared_sstable> sstables_to_compact) {
    uint64_t min_sstable_size = 50;
    auto res = co_await compact_sstables(env, std::move(sstables_to_compact), 0, min_sstable_size, compaction::compaction_strategy_type::size_tiered);
    // size tiered compaction will output at most one sstable, let's SCYLLA_ASSERT that.
    BOOST_REQUIRE(res.output_sstables.size() == 1);
    co_return res;
}

static future<> check_compacted_sstables(test_env& env, compact_sstables_result res) {
    return seastar::async([&env, res = std::move(res)] {
        BOOST_REQUIRE_EQUAL(res.output_sstables.size(), 1);
        auto s = res.output_sstables[0]->get_schema();
        auto sst = env.reusable_sst(s, res.output_sstables[0]).get();
        auto reader = sstable_reader(sst, s, env.make_reader_permit()); // reader holds sst and s alive.
        auto close_reader = deferred_close(reader);
        std::vector<partition_key> keys;

        while (auto m = read_mutation_from_mutation_reader(reader).get()) {
            keys.push_back(m->key());
        }

        // keys from compacted sstable aren't ordered lexographically,
        // thus we must read all keys into a vector, sort the vector
        // lexographically, then proceed with the comparison.
        std::sort(keys.begin(), keys.end(), [pkey_type = s->partition_key_type()] (const partition_key& a, const partition_key& b) {
            return pkey_type->compare(a.representation(), b.representation()) < 0;
        });
        BOOST_REQUIRE_EQUAL(keys.size(), res.input_sstables.size());

        auto generations = res.input_sstables
            | std::views::transform([] (const sstables::shared_sstable& sst) { return sst->generation(); })
            | std::ranges::to<std::vector<sstables::generation_type>>();
        for (auto& k : keys) {
            bool found = false;
            for (auto it = generations.begin(); it != generations.end(); ++it) {
                sstring original_k = "key" + to_sstring(*it);
                found = k.equal(*s, partition_key::from_singular(*s, data_value(original_k)));
                if (found) {
                    generations.erase(it);
                    break;
                }
            }
            BOOST_REQUIRE(found);
        }
    });
}

void compact_02(test_env& env) {
    // NOTE: generations 18 to 38 are used here.

    // This tests size-tiered compaction strategy by creating 4 sstables of
    // similar size and compacting them to create a new tier.
    // The process above is repeated 4 times until you have 4 compacted
    // sstables of similar size. Then you compact these 4 compacted sstables,
    // and make sure that you have all partition keys.
    // By the way, automatic compaction isn't tested here, instead the
    // strategy algorithm that selects candidates for compaction.

    std::vector<sstables::shared_sstable> all_input_sstables;
    std::vector<sstables::shared_sstable> compacted;

    auto compact_and_verify = [&] (size_t count) mutable{
        // Compact `count` sstables into 1 using size-tiered strategy to select sstables.
        // E.g.: generations 18, 19, 20 and 21 will be compacted into generation 22.
        auto res = create_and_compact_sstables(env, count).get();
        std::copy(res.input_sstables.begin(), res.input_sstables.end(), std::back_inserter(all_input_sstables));
        compacted.emplace_back(res.output_sstables[0]);
        // Check that generation 22 contains all keys of generations 18, 19, 20 and 21.
        check_compacted_sstables(env, std::move(res)).get();
    };

    static constexpr size_t num_rounds = 4;
    static constexpr size_t sstables_in_round = 4;
    for (unsigned i = 0; i < num_rounds; ++i) {
        compact_and_verify(sstables_in_round);
    }

    // In this step, we compact 4 compacted sstables.
    auto res = compact_sstables(env, std::move(compacted)).get();
    res.input_sstables = std::move(all_input_sstables);
    // Check that the compacted sstable contains all keys.
    check_compacted_sstables(env, std::move(res)).get();
}

SEASTAR_TEST_CASE(compact_02_test) {
    return test_env::do_with_async([](test_env& env) { compact_02(env); });
}

SEASTAR_TEST_CASE(compact_02_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compact_02(env); },
                                   test_env_config{
                                       .storage = make_test_object_storage_options("S3"),
                                   });
}

SEASTAR_FIXTURE_TEST_CASE(compact_02_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compact_02(env); },
                                   test_env_config{
                                       .storage = make_test_object_storage_options("GS"),
                                   });
}

template <typename ExceptionType>
static void compact_corrupted_by_compression_mode(const std::string& tname,
        test_env_config config,
        compress_sstable compress,
        compaction::compaction_type_options options,
        const sstring& error_msg)
{
    test_env::do_with_async([&] (test_env& env) {
        sstables::scoped_no_abort_on_malformed_sstable_error no_abort;
        auto compact = [&] (schema_ptr schema, std::vector<shared_sstable> to_compact) {
            auto sst_gen = env.make_sst_factory(schema);
            auto cf = env.make_table_for_tests(schema);
            auto stop_cf = deferred_stop(cf);
            for (auto&& sst : to_compact) {
                column_family_test(cf).add_sstable(sst).get();
            }
            compaction::compaction_descriptor desc(to_compact,
                    compaction::compaction_descriptor::default_level,
                    compaction::compaction_descriptor::default_max_sstable_bytes,
                    run_id::create_random_id(),
                    options);
            desc.sharder = &schema->get_sharder(); // needed to support resharding compaction
            compact_sstables(env, desc, cf, sst_gen).get();
        };
        // integrity_err_msgs lists the acceptable ways the underlying corruption
        // may be reported; the failure passes if the exception mentions any of
        // them (and the compaction-level message).
        auto test_failing_compact = [&compact] (schema_ptr schema, std::vector<shared_sstable> to_compact, const sstring& compaction_err_msg, std::vector<sstring> integrity_err_msgs) {
            try {
                compact(schema, to_compact);
                BOOST_FAIL("expecting compaction to fail with exception");
            } catch (const ExceptionType& e) {
                std::string what = e.what();
                testlog.info("Got: {}", what);
                BOOST_REQUIRE(what.find(compaction_err_msg) != std::string::npos);
                BOOST_REQUIRE(std::ranges::any_of(integrity_err_msgs, [&] (const sstring& msg) {
                    return what.find(msg) != std::string::npos;
                }));
            }
        };

        auto random_spec = tests::make_random_schema_specification(
                tname,
                std::uniform_int_distribution<size_t>(1, 4),
                std::uniform_int_distribution<size_t>(2, 4),
                std::uniform_int_distribution<size_t>(2, 8),
                std::uniform_int_distribution<size_t>(2, 8),
                compress);
        auto random_schema = tests::random_schema{tests::random::get_int<uint32_t>(), *random_spec};
        auto schema = random_schema.schema();

        testlog.info("Random schema:\n{}", random_schema.cql());

        testlog.info("Compacting {}compressed SSTable with invalid checksums", compress ? "" : "un");

        const auto muts = tests::generate_random_mutations(random_schema, 2).get();
        auto sst = make_sstable_containing(env.make_sstable(schema), muts).get();
        corrupt_sstable(sst);

        // A corrupt data chunk can be reported in more than one way, so accept any
        // of the plausible integrity errors. An uncompressed chunk fails its
        // trailing checksum. A compressed chunk in a format that prefixes each
        // chunk with its length (mu and later) may instead be rejected earlier,
        // when that bogus on-disk length prefix is parsed, rather than reading a
        // huge buffer just to fail the checksum afterwards.
        test_failing_compact(schema, {sst}, error_msg, {"failed checksum", "length field out of range"});

        testlog.info("Compacting {}compressed SSTable with invalid digest", compress ? "" : "un");

        sst = make_sstable_containing(env.make_sstable(schema), muts).get();
        {
            auto f = sstables::test(sst).open_file(component_type::Digest, {}, {}).get();
            auto stream = make_file_input_stream(f);
            auto close_stream = deferred_close(stream);
            auto digest_str = util::read_entire_stream_contiguous(stream).get();
            auto digest = boost::lexical_cast<uint32_t>(digest_str);
            auto new_digest = to_sstring<bytes>(digest + 1); // a random invalid digest
            auto os = output_stream<char>(sstables::test(sst).get_storage().make_component_sink(*sst, component_type::Digest, open_flags::wo | open_flags::truncate, {}).get());
            auto close_os = deferred_close(os);
            os.write(std::move(new_digest)).get();
        }
        test_failing_compact(schema, {sst}, error_msg, {"Digest mismatch"});
    }, std::move(config)).get();
}

template <typename ExceptionType>
static void compact_corrupted(const std::string& tname, test_env_config config, compaction::compaction_type_options&& options, const sstring& error_msg) {
    for (const auto& compress : {compress_sstable::no, compress_sstable::yes}) {
        compact_corrupted_by_compression_mode<ExceptionType>(tname, config, compress, options, error_msg);
    }
}

SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_regular) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), {},
            compaction::compaction_type_options::make_regular(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_scrub) {
    using scrub_mode = compaction::compaction_type_options::scrub::mode;
    compact_corrupted<compaction::compaction_aborted_exception>(get_name(), {},
            compaction::compaction_type_options::make_scrub(scrub_mode::segregate),
            "scrub compaction failed due to unrecoverable error: sstables::malformed_sstable_exception");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_cleanup) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), {},
            compaction::compaction_type_options::make_cleanup(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_reshape) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), {},
            compaction::compaction_type_options::make_reshape(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_reshard) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), {},
            compaction::compaction_type_options::make_reshard(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_split) {
    auto classify_fn = [] (dht::token t) -> mutation_writer::token_group_id { return 1; };
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), {},
            compaction::compaction_type_options::make_split(classify_fn),
            "Failed to read partition from SSTable");
}

SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_regular_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), test_env_config{.storage = make_test_object_storage_options("S3")},
            compaction::compaction_type_options::make_regular(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_scrub_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    using scrub_mode = compaction::compaction_type_options::scrub::mode;
    compact_corrupted<compaction::compaction_aborted_exception>(get_name(), test_env_config{.storage = make_test_object_storage_options("S3")},
            compaction::compaction_type_options::make_scrub(scrub_mode::segregate),
            "scrub compaction failed due to unrecoverable error: sstables::malformed_sstable_exception");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_cleanup_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), test_env_config{.storage = make_test_object_storage_options("S3")},
            compaction::compaction_type_options::make_cleanup(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_reshape_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), test_env_config{.storage = make_test_object_storage_options("S3")},
            compaction::compaction_type_options::make_reshape(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_reshard_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), test_env_config{.storage = make_test_object_storage_options("S3")},
            compaction::compaction_type_options::make_reshard(),
            "Failed to read partition from SSTable");
}
SEASTAR_THREAD_TEST_CASE(compact_with_corrupted_sstable_split_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    auto classify_fn = [] (dht::token t) -> mutation_writer::token_group_id { return 1; };
    compact_corrupted<sstables::malformed_sstable_exception>(get_name(), test_env_config{.storage = make_test_object_storage_options("S3")},
            compaction::compaction_type_options::make_split(classify_fn),
            "Failed to read partition from SSTable");
}

SEASTAR_FIXTURE_TEST_CASE(compact_with_corrupted_sstable_regular_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return seastar::async([] {
        compact_corrupted<sstables::malformed_sstable_exception>(testing::seastar_test::get_name(),
                                                                 test_env_config{.storage = make_test_object_storage_options("GS")},
                                                                 compaction::compaction_type_options::make_regular(),
                                                                 "Failed to read partition from SSTable");
    });
}
SEASTAR_FIXTURE_TEST_CASE(compact_with_corrupted_sstable_scrub_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return seastar::async([] {
        using scrub_mode = compaction::compaction_type_options::scrub::mode;
        compact_corrupted<compaction::compaction_aborted_exception>(
            testing::seastar_test::get_name(),
            test_env_config{.storage = make_test_object_storage_options("GS")},
            compaction::compaction_type_options::make_scrub(scrub_mode::segregate),
            "scrub compaction failed due to unrecoverable error: sstables::malformed_sstable_exception");
    });
}
SEASTAR_FIXTURE_TEST_CASE(compact_with_corrupted_sstable_cleanup_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return seastar::async([] {
        compact_corrupted<sstables::malformed_sstable_exception>(testing::seastar_test::get_name(),
                                                                 test_env_config{.storage = make_test_object_storage_options("GS")},
                                                                 compaction::compaction_type_options::make_cleanup(),
                                                                 "Failed to read partition from SSTable");
    });
}
SEASTAR_FIXTURE_TEST_CASE(compact_with_corrupted_sstable_reshape_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return seastar::async([] {
        compact_corrupted<sstables::malformed_sstable_exception>(testing::seastar_test::get_name(),
                                                                 test_env_config{.storage = make_test_object_storage_options("GS")},
                                                                 compaction::compaction_type_options::make_reshape(),
                                                                 "Failed to read partition from SSTable");
    });
}
SEASTAR_FIXTURE_TEST_CASE(compact_with_corrupted_sstable_reshard_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return seastar::async([] {
        compact_corrupted<sstables::malformed_sstable_exception>(testing::seastar_test::get_name(),
                                                                 test_env_config{.storage = make_test_object_storage_options("GS")},
                                                                 compaction::compaction_type_options::make_reshard(),
                                                                 "Failed to read partition from SSTable");
    });
}
SEASTAR_FIXTURE_TEST_CASE(compact_with_corrupted_sstable_split_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return seastar::async([] {
        auto classify_fn = [](dht::token t) -> mutation_writer::token_group_id { return 1; };
        compact_corrupted<sstables::malformed_sstable_exception>(testing::seastar_test::get_name(),
                                                                 test_env_config{.storage = make_test_object_storage_options("GS")},
                                                                 compaction::compaction_type_options::make_split(classify_fn),
                                                                 "Failed to read partition from SSTable");
    });
}

// Leveled compaction strategy tests

// NOTE: must run in a thread.
static sstables::shared_sstable add_sstable_for_leveled_test(test_env& env, lw_shared_ptr<replica::column_family> cf, uint64_t fake_data_size,
                                         uint32_t sstable_level, const partition_key& first_key, const partition_key& last_key, int64_t max_timestamp = 0) {
    auto sst = env.make_sstable(cf->schema());
    sstables::test(sst).set_values_for_leveled_strategy(fake_data_size, sstable_level, max_timestamp, first_key, last_key);
    SCYLLA_ASSERT(sst->data_size() == fake_data_size);
    SCYLLA_ASSERT(sst->get_sstable_level() == sstable_level);
    SCYLLA_ASSERT(sst->get_stats_metadata().max_timestamp == max_timestamp);
    column_family_test(cf).add_sstable(sst).get();
    return sst;
}

// NOTE: must run in a thread.
static shared_sstable add_sstable_for_overlapping_test(test_env& env, lw_shared_ptr<replica::column_family> cf,
        const partition_key& first_key, const partition_key& last_key, stats_metadata stats = {}) {
    auto sst = env.make_sstable(cf->schema());
    sstables::test(sst).set_values(std::move(first_key), std::move(last_key), std::move(stats));
    column_family_test(cf).add_sstable(sst).get();
    return sst;
}
static shared_sstable sstable_for_overlapping_test(test_env& env, const schema_ptr& schema,
        const partition_key& first_key, const partition_key& last_key, uint32_t level = 0) {
    auto sst = env.make_sstable(schema);
    sstables::test(sst).set_values_for_leveled_strategy(1 /* size */, level, 0 /* max_timestamp */, first_key, last_key);
    return sst;
}

// ranges: [a,b] and [c,d]
// returns true if token ranges overlap.
static bool key_range_overlaps(table_for_tests& cf, const dht::decorated_key& a, const dht::decorated_key& b,
        const dht::decorated_key& c, const dht::decorated_key& d) {
    auto range1 = dht::partition_range::make({a, true}, {b, true});
    auto range2 = dht::partition_range::make({c, true}, {d, true});
    return range1.overlaps(range2, dht::ring_position_comparator(*cf.schema()));
}

static bool sstable_overlaps(const lw_shared_ptr<replica::column_family>& cf, sstables::shared_sstable candidate1, sstables::shared_sstable candidate2) {
    auto range1 = wrapping_interval<dht::token>::make(candidate1->get_first_decorated_key().token(), candidate1->get_last_decorated_key().token());
    auto range2 = wrapping_interval<dht::token>::make(candidate2->get_first_decorated_key().token(), candidate2->get_last_decorated_key().token());
    return range1.overlaps(range2, dht::token_comparator());
}

void leveled_01_fn(test_env& env) {
    BOOST_REQUIRE_EQUAL(this_smp_shard_count(), 1);
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    const auto keys = tests::generate_partition_keys(50, cf.schema());
    const auto& min_key = keys.front();
    const auto& max_key = keys.back();
    auto max_sstable_size_in_mb = 1;
    auto max_sstable_size = max_sstable_size_in_mb*1024*1024;

    // Creating two sstables which key range overlap.
    auto sst1 = add_sstable_for_leveled_test(env, cf, max_sstable_size, /*level*/0, min_key.key(), max_key.key());
    BOOST_REQUIRE(cf->get_sstables()->size() == 1);

    auto sst2 = add_sstable_for_leveled_test(env, cf, max_sstable_size, /*level*/0, keys[1].key(), max_key.key());
    BOOST_REQUIRE(cf->get_sstables()->size() == 2);

    BOOST_REQUIRE(key_range_overlaps(cf, min_key, max_key, keys[1], max_key) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst2) == true);

    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
    BOOST_REQUIRE(manifest.get_level_size(0) == 2);
    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(candidate.sstables.size() == 2);
    BOOST_REQUIRE(candidate.level == 1);

    std::unordered_set<sstables::shared_sstable> expected = { sst1, sst2 };
    for (auto& sst : candidate.sstables) {
        BOOST_REQUIRE(expected.erase(sst));
        BOOST_REQUIRE(sst->get_sstable_level() == 0);
    }
    BOOST_REQUIRE(expected.empty());
}

SEASTAR_TEST_CASE(leveled_01) {
    return test_env::do_with_async([](test_env& env) { leveled_01_fn(env); });
}

SEASTAR_TEST_CASE(leveled_01_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_01_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_01_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_01_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void leveled_02_fn(test_env& env) {
    BOOST_REQUIRE_EQUAL(this_smp_shard_count(), 1);
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    const auto keys = tests::generate_partition_keys(50, cf.schema());
    const auto& min_key = keys.front();
    const auto& max_key = keys.back();
    auto max_sstable_size_in_mb = 1;
    auto max_sstable_size = max_sstable_size_in_mb*1024*1024;

    // Generation 1 will overlap only with generation 2.
    // Remember that for level0, leveled strategy prefer choosing older sstables as candidates.

    auto sst1 = add_sstable_for_leveled_test(env, cf, max_sstable_size, /*level*/0, min_key.key(), keys[10].key());
    BOOST_REQUIRE(cf->get_sstables()->size() == 1);

    auto sst2 = add_sstable_for_leveled_test(env, cf, max_sstable_size, /*level*/0, min_key.key(), keys[20].key());
    BOOST_REQUIRE(cf->get_sstables()->size() == 2);

    auto sst3 = add_sstable_for_leveled_test(env, cf, max_sstable_size, /*level*/0, keys[30].key(), max_key.key());
    BOOST_REQUIRE(cf->get_sstables()->size() == 3);

    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[10], min_key, keys[20]) == true);
    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[20], keys[30], max_key) == false);
    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[10], keys[30], max_key) == false);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst2) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst2, sst1) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst3) == false);
    BOOST_REQUIRE(sstable_overlaps(cf, sst2, sst3) == false);

    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
    BOOST_REQUIRE(manifest.get_level_size(0) == 3);
    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(candidate.sstables.size() == 3);
    BOOST_REQUIRE(candidate.level == 1);

    std::unordered_set<sstables::shared_sstable> expected = { sst1, sst2, sst3 };
    for (auto& sst : candidate.sstables) {
        BOOST_REQUIRE(expected.erase(sst));
        BOOST_REQUIRE(sst->get_sstable_level() == 0);
    }
    BOOST_REQUIRE(expected.empty());
}

SEASTAR_TEST_CASE(leveled_02) {
    return test_env::do_with_async([](test_env& env) { leveled_02_fn(env); });
}

SEASTAR_TEST_CASE(leveled_02_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_02_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_02_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_02_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void leveled_03_fn(test_env& env) {
    BOOST_REQUIRE_EQUAL(this_smp_shard_count(), 1);
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    const auto keys = tests::generate_partition_keys(50, cf.schema());
    const auto& min_key = keys.front();
    const auto& max_key = keys.back();

    // Creating two sstables of level 0 which overlap
    auto sst1 = add_sstable_for_leveled_test(env, cf, /*data_size*/1024*1024, /*level*/0, min_key.key(), keys[10].key());
    auto sst2 = add_sstable_for_leveled_test(env, cf, /*data_size*/1024*1024, /*level*/0, min_key.key(), keys[20].key());
    // Creating a sstable of level 1 which overlap with two sstables above.
    auto sst3 = add_sstable_for_leveled_test(env, cf, /*data_size*/1024*1024, /*level*/1, min_key.key(), keys[30].key());
    // Creating a sstable of level 1 which doesn't overlap with any sstable.
    auto sst4 = add_sstable_for_leveled_test(env, cf, /*data_size*/1024*1024, /*level*/1, keys[40].key(), max_key.key());

    BOOST_REQUIRE(cf->get_sstables()->size() == 4);

    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[10], min_key, keys[20]) == true);
    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[10], min_key, keys[30]) == true);
    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[20], min_key, keys[30]) == true);
    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[10], keys[40], max_key) == false);
    BOOST_REQUIRE(key_range_overlaps(cf, min_key, keys[30], keys[40], max_key) == false);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst2) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst3) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst2, sst3) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst4) == false);
    BOOST_REQUIRE(sstable_overlaps(cf, sst2, sst4) == false);
    BOOST_REQUIRE(sstable_overlaps(cf, sst3, sst4) == false);

    auto max_sstable_size_in_mb = 1;
    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
    BOOST_REQUIRE(manifest.get_level_size(0) == 2);
    BOOST_REQUIRE(manifest.get_level_size(1) == 2);
    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(candidate.sstables.size() == 3);
    BOOST_REQUIRE(candidate.level == 1);

    std::unordered_set<sstables::shared_sstable> expected = { sst1, sst2, sst3 };
    for (auto& sst : candidate.sstables) {
        BOOST_REQUIRE(expected.erase(sst));
    }
    BOOST_REQUIRE(expected.empty());
}

SEASTAR_TEST_CASE(leveled_03) {
    return test_env::do_with_async([](test_env& env) { leveled_03_fn(env); });
}

SEASTAR_TEST_CASE(leveled_03_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_03_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_03_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_03_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void leveled_04_fn(test_env& env) {
    BOOST_REQUIRE_EQUAL(this_smp_shard_count(), 1);
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    const auto keys = tests::generate_partition_keys(50, cf.schema());
    const auto& min_key = keys.front();
    const auto& max_key = keys.back();

    auto max_sstable_size_in_mb = 1;
    auto max_sstable_size_in_bytes = max_sstable_size_in_mb*1024*1024;

    // add 1 level-0 sstable to cf.
    auto sst1 = add_sstable_for_leveled_test(env, cf, /*data_size*/max_sstable_size_in_bytes, /*level*/0, min_key.key(), max_key.key());

    // create two big sstables in level1 to force leveled compaction on it.
    auto max_bytes_for_l1 = compaction::leveled_manifest::max_bytes_for_level(1, max_sstable_size_in_bytes);
    // NOTE: SSTables in level1 cannot overlap.
    auto sst2 = add_sstable_for_leveled_test(env, cf, /*data_size*/max_bytes_for_l1, /*level*/1, min_key.key(), keys[25].key());
    auto sst3 = add_sstable_for_leveled_test(env, cf, /*data_size*/max_bytes_for_l1, /*level*/1, keys[26].key(), max_key.key());

    // Create SSTable in level2 that overlaps with the ones in level1,
    // so compaction in level1 will select overlapping sstables in
    // level2.
    auto sst4 = add_sstable_for_leveled_test(env, cf, /*data_size*/max_sstable_size_in_bytes, /*level*/2, min_key.key(), max_key.key());

    BOOST_REQUIRE(cf->get_sstables()->size() == 4);

    BOOST_REQUIRE(key_range_overlaps(cf, min_key, max_key, min_key, max_key) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst2) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst1, sst3) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst2, sst3) == false);
    BOOST_REQUIRE(sstable_overlaps(cf, sst3, sst4) == true);
    BOOST_REQUIRE(sstable_overlaps(cf, sst2, sst4) == true);

    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
    BOOST_REQUIRE(manifest.get_level_size(0) == 1);
    BOOST_REQUIRE(manifest.get_level_size(1) == 2);
    BOOST_REQUIRE(manifest.get_level_size(2) == 1);

    // checks scores; used to determine the level of compaction to proceed with.
    auto level1_score = (double) manifest.get_total_bytes(manifest.get_level(1)) / (double) manifest.max_bytes_for_level(1);
    BOOST_REQUIRE(level1_score > 1.001);
    auto level2_score = (double) manifest.get_total_bytes(manifest.get_level(2)) / (double) manifest.max_bytes_for_level(2);
    BOOST_REQUIRE(level2_score < 1.001);

    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(candidate.sstables.size() == 2);
    BOOST_REQUIRE(candidate.level == 2);

    std::set<unsigned long> levels = { 1, 2 };
    for (auto& sst : candidate.sstables) {
        BOOST_REQUIRE(levels.contains(sst->get_sstable_level()));
        levels.erase(sst->get_sstable_level());
    }
    BOOST_REQUIRE(levels.empty());
}

SEASTAR_TEST_CASE(leveled_04) {
    return test_env::do_with_async([](test_env& env) { leveled_04_fn(env); });
}

SEASTAR_TEST_CASE(leveled_04_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_04_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_04_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_04_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void leveled_05_fn(test_env& env) {
    static constexpr size_t sstables_in_round = 2;

    // Check compaction code with leveled strategy. In this test, two sstables of level 0 will be created.
    auto res = compact_sstables(env, {}, sstables_in_round, 1024*1024, compaction::compaction_strategy_type::leveled).get();
    BOOST_REQUIRE_EQUAL(res.input_sstables.size(), sstables_in_round);

    for (const auto& sst : res.output_sstables) {
        BOOST_REQUIRE(sst->data_size() >= 1024*1024);
    }
}

SEASTAR_TEST_CASE(leveled_05) {
    return test_env::do_with_async([](test_env& env) { leveled_05_fn(env); });
}

SEASTAR_TEST_CASE(leveled_05_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_05_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_05_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_05_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void leveled_06_fn(test_env& env) {
    // Test that we can compact a single L1 compaction into an empty L2.
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    auto max_sstable_size_in_mb = 1;
    auto max_sstable_size_in_bytes = max_sstable_size_in_mb*1024*1024;

    auto max_bytes_for_l1 = compaction::leveled_manifest::max_bytes_for_level(1, max_sstable_size_in_bytes);
    // Create fake sstable that will be compacted into L2.
    const auto key = tests::generate_partition_key(cf.schema());
    auto sst1 = add_sstable_for_leveled_test(env, cf, /*data_size*/max_bytes_for_l1*2, /*level*/1, key.key(), key.key());
    BOOST_REQUIRE(cf->get_sstables()->size() == 1);

    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
    BOOST_REQUIRE(manifest.get_level_size(0) == 0);
    BOOST_REQUIRE(manifest.get_level_size(1) == 1);
    BOOST_REQUIRE(manifest.get_level_size(2) == 0);

    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(candidate.level == 2);
    BOOST_REQUIRE(candidate.sstables.size() == 1);
    auto& sst = (candidate.sstables)[0];
    BOOST_REQUIRE(sst->get_sstable_level() == 1);
    BOOST_REQUIRE(sst == sst1);
}

SEASTAR_TEST_CASE(leveled_06) {
    return test_env::do_with_async([](test_env& env) { leveled_06_fn(env); });
}

SEASTAR_TEST_CASE(leveled_06_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_06_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_06_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_06_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

// LCS size-tiers L0 with ICS while L0 isn't worth promoting yet, and those compactions write
// runs of fragments into L0, so L0 is bucketed by runs: the fragments of a single run aren't
// similar-sized sstables to compact together.
SEASTAR_TEST_CASE(leveled_size_tiers_l0_by_runs_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto schema = table_for_tests::make_default_schema();
        // L0 holds less than an sstable's worth of data, so it's not worth promoting.
        const int max_sstable_size_in_mb = 1000;

        auto l0_candidates = [&] (bool single_run) {
            auto cf = env.make_table_for_tests(schema);
            auto stop_cf = deferred_stop(cf);
            auto keys = tests::generate_partition_keys(schema->min_compaction_threshold(), schema);
            auto run_id = sstables::run_id::create_random_id();
            for (auto& key : keys) {
                auto sst = env.make_sstable(schema);
                sstables::test(sst).set_values_for_leveled_strategy(1024*1024, 0, 0, key.key(), key.key());
                sstables::test(sst).set_run_identifier(single_run ? run_id : sstables::run_id::create_random_id());
                column_family_test(cf).add_sstable(sst).get();
            }
            auto candidates = get_candidates_for_leveled_strategy(*cf);
            compaction::incremental_compaction_strategy_options ics_options;
            auto manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
            std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
            std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
            return manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
        };

        BOOST_REQUIRE(l0_candidates(true).sstables.empty());
        auto desc = l0_candidates(false);
        BOOST_REQUIRE_EQUAL(desc.sstables.size(), size_t(schema->min_compaction_threshold()));
        BOOST_REQUIRE_EQUAL(desc.level, 0);
    });
}

void leveled_07_fn(test_env& env) {
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    const auto key = tests::generate_partition_key(cf.schema());
    for (auto i = 0; i < compaction::leveled_manifest::MAX_COMPACTING_L0*2; i++) {
        add_sstable_for_leveled_test(env, cf, 1024*1024, /*level*/0, key.key(), key.key(), i /* max timestamp */);
    }
    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, 1, ics_options);
    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    auto desc = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(desc.level == 1);
    BOOST_REQUIRE(desc.sstables.size() == compaction::leveled_manifest::MAX_COMPACTING_L0);
    // check that strategy returns the oldest sstables
    for (auto& sst : desc.sstables) {
        BOOST_REQUIRE(sst->get_stats_metadata().max_timestamp < compaction::leveled_manifest::MAX_COMPACTING_L0);
    }
}

SEASTAR_TEST_CASE(leveled_07) {
    return test_env::do_with_async([](test_env& env) { leveled_07_fn(env); });
}

SEASTAR_TEST_CASE(leveled_07_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_07_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_07_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_07_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

// Regression test for get_compaction_candidates()'s cached per-level byte totals.
SEASTAR_TEST_CASE(leveled_fan_out_cache) {
    return test_env::do_with_async([](test_env& env) {
        auto schema = table_for_tests::make_default_schema();
        auto max_sstable_size_in_mb = 1;
        auto max_sstable_size_in_bytes = uint64_t(max_sstable_size_in_mb) * 1024 * 1024;
        auto max_bytes_for_l1 = compaction::leveled_manifest::max_bytes_for_level(1, max_sstable_size_in_bytes);

        auto run_with_level2_size = [&] (uint64_t level1_size, uint64_t level2_size) {
            auto cf = env.make_table_for_tests(schema);
            auto stop_cf = deferred_stop(cf);
            const auto keys = tests::generate_partition_keys(2, cf.schema());
            add_sstable_for_leveled_test(env, cf, level1_size, /*level*/1, keys[0].key(), keys[1].key());
            add_sstable_for_leveled_test(env, cf, level2_size, /*level*/2, keys[0].key(), keys[1].key());

            auto candidates = get_candidates_for_leveled_strategy(*cf);
            compaction::incremental_compaction_strategy_options ics_options;
            compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
            std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
            std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
            return manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
        };

        // Both levels stay under TARGET_SCORE, so control falls through to the fan-out loop.
        auto level1_size = max_bytes_for_l1 / 20;

        // Not too far ahead (level2 < level1 * fan_out): promotion expected.
        auto promotes = run_with_level2_size(level1_size, level1_size * 2);
        BOOST_REQUIRE(!promotes.sstables.empty());

        // Too far ahead (level2 >= level1 * fan_out): no compaction expected.
        auto skips = run_with_level2_size(level1_size, level1_size * compaction::leveled_manifest::leveled_fan_out);
        BOOST_REQUIRE(skips.sstables.empty());
    });
}

void leveled_invariant_fix_fn(test_env& env) {
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    auto sstables_no = cf.schema()->max_compaction_threshold();
    auto keys = tests::generate_partition_keys(sstables_no, cf.schema());
    auto min_key = keys.front();
    auto max_key = keys.back();
    auto sstable_max_size = 1024*1024;

    // add non overlapping with min token to be discarded by strategy
    auto sst0 = add_sstable_for_leveled_test(env, cf, sstable_max_size, /*level*/1, min_key.key(), min_key.key());

    std::unordered_set<sstables::shared_sstable> expected;
    for (auto i = 1; i < sstables_no-1; i++) {
        expected.insert(add_sstable_for_leveled_test(env, cf, sstable_max_size, /*level*/1, keys[i].key(), keys[i].key()));
    }
    // add large token span sstable into level 1, which overlaps with all sstables added in loop above.
    expected.insert(add_sstable_for_leveled_test(env, cf, sstable_max_size, 1, keys[1].key(), max_key.key()));

    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, 1, ics_options);
    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);

    auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(candidate.level == 1);
    BOOST_REQUIRE(candidate.sstables.size() == size_t(sstables_no-1));
    BOOST_REQUIRE(std::ranges::all_of(candidate.sstables, [&] (auto& sst) {
        return expected.erase(sst);
    }));
    BOOST_REQUIRE(expected.empty());
}

SEASTAR_TEST_CASE(leveled_invariant_fix) {
    return test_env::do_with_async([](test_env& env) { leveled_invariant_fix_fn(env); });
}

SEASTAR_TEST_CASE(leveled_invariant_fix_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_invariant_fix_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_invariant_fix_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_invariant_fix_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void leveled_stcs_on_L0_fn(test_env& env) {
    schema_builder builder(this_smp_shard_count(), some_keyspace, some_column_family);
    builder.with_column("p1", utf8_type, column_kind::partition_key);
    builder.set_min_compaction_threshold(4);
    auto s = builder.build(schema_builder::compact_storage::no);

    auto cf = env.make_table_for_tests(s);
    auto stop_cf = deferred_stop(cf);

    const auto keys = tests::generate_partition_keys(1, cf.schema());
    auto sstable_max_size_in_mb = 1;
    auto l0_sstables_no = s->min_compaction_threshold();
    // we don't want level 0 to be worth promoting.
    auto l0_sstables_size = (sstable_max_size_in_mb*1024*1024)/(l0_sstables_no+1);

    add_sstable_for_leveled_test(env, cf, sstable_max_size_in_mb*1024*1024, /*level*/1, keys[0].key(), keys[0].key());

    std::unordered_set<sstables::shared_sstable> expected;
    for (auto gen = 0; gen < l0_sstables_no; gen++) {
        expected.insert(add_sstable_for_leveled_test(env, cf, l0_sstables_size, /*level*/0, keys[0].key(), keys[0].key()));
    }
    auto candidates = get_candidates_for_leveled_strategy(*cf);
    BOOST_REQUIRE(candidates.size() == size_t(l0_sstables_no+1));
    BOOST_REQUIRE(cf->get_sstables()->size() == size_t(l0_sstables_no+1));

    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    compaction::incremental_compaction_strategy_options ics_options;

    {
        compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, sstable_max_size_in_mb, ics_options);
        BOOST_REQUIRE(!manifest.worth_promoting_L0_candidates(manifest.get_level(0)));
        auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
        BOOST_REQUIRE(candidate.level == 0);
        BOOST_REQUIRE(candidate.sstables.size() == size_t(l0_sstables_no));
        BOOST_REQUIRE(std::ranges::all_of(candidate.sstables, [&] (auto& sst) {
            return expected.erase(sst);
        }));
        BOOST_REQUIRE(expected.empty());
    }
    {
        candidates.resize(2);
        compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, sstable_max_size_in_mb, ics_options);
        auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
        BOOST_REQUIRE(candidate.level == 0);
        BOOST_REQUIRE(candidate.sstables.empty());
    }
}

SEASTAR_TEST_CASE(leveled_stcs_on_L0) {
    return test_env::do_with_async([](test_env& env) { leveled_stcs_on_L0_fn(env); });
}

SEASTAR_TEST_CASE(leveled_stcs_on_L0_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { leveled_stcs_on_L0_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(leveled_stcs_on_L0_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { leveled_stcs_on_L0_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

// The estimated pending tasks must not be 0 when L0 is due for promotion to L1.
// L0 is promoted as soon as it holds a full sstable's worth of data, way before
// it reaches its max size (4 sstables' worth).
SEASTAR_TEST_CASE(leveled_estimated_tasks_L0_promotion) {
    return test_env::do_with_async([] (test_env& env) {
        BOOST_REQUIRE_EQUAL(this_smp_shard_count(), 1);
        auto schema = table_for_tests::make_default_schema();
        auto cf = env.make_table_for_tests(schema);
        auto stop_cf = deferred_stop(cf);

        const auto keys = tests::generate_partition_keys(2, cf.schema());
        const auto max_sstable_size_in_mb = 1;
        const uint64_t max_sstable_size_in_bytes = max_sstable_size_in_mb * 1024 * 1024;

        add_sstable_for_leveled_test(env, cf, max_sstable_size_in_bytes, /*level*/1, keys[0].key(), keys[1].key());

        std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
        std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
        compaction::incremental_compaction_strategy_options ics_options;

        auto check = [&] (bool expect_compaction) {
            auto candidates = get_candidates_for_leveled_strategy(*cf);
            auto manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
            auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
            auto estimated_tasks = compaction::leveled_manifest::get_estimated_tasks(compaction::leveled_manifest::get_levels(candidates), max_sstable_size_in_bytes);
            if (expect_compaction) {
                BOOST_REQUIRE_EQUAL(candidate.level, 1);
                BOOST_REQUIRE(!candidate.sstables.empty());
                BOOST_REQUIRE_EQUAL(estimated_tasks, 1);
            } else {
                BOOST_REQUIRE(candidate.sstables.empty());
                BOOST_REQUIRE_EQUAL(estimated_tasks, 0);
            }
        };

        // L0 holds less than an sstable's worth of data: nothing to do.
        add_sstable_for_leveled_test(env, cf, max_sstable_size_in_bytes / 2, /*level*/0, keys[0].key(), keys[1].key());
        check(false);

        // L0 holds more than an sstable's worth of data, but is still well below its max size.
        add_sstable_for_leveled_test(env, cf, max_sstable_size_in_bytes, /*level*/0, keys[0].key(), keys[1].key());
        check(true);

        // L0 holds exactly its max size (4 sstables' worth).
        add_sstable_for_leveled_test(env, cf, max_sstable_size_in_bytes * 5 / 2, /*level*/0, keys[0].key(), keys[1].key());
        check(true);
    });
}

// The compaction manager closes the gates of the compaction states as soon as the node is asked
// to stop, while other services still run: e.g. the group0 state machine can be truncating a
// table for a schema change, and so disable its compaction. A stopped manager runs no compaction,
// so disabling it must succeed, rather than fail with a closed gate: the raft applier stops the
// raft instance on an error, and a drop which fails midway leaves its remaining tables unstopped.
// Reproducer for SCYLLADB-4647 and SCYLLADB-4993.
SEASTAR_TEST_CASE(disable_compaction_after_compaction_manager_stop_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto cf = env.make_table_for_tests(table_for_tests::make_default_schema());
        auto& cm = env.test_compaction_manager().get_compaction_manager();
        auto& view = cf.as_compaction_group_view();

        // Stopping the manager only completes once the table is stopped: the table
        // disables compaction on some of its own views for as long as it lives, so
        // closing their gates waits for it. The gate of the view used here has no
        // holders, it is closed as soon as the manager gets to closing the gates.
        auto stop_cm = cm.stop();
        auto stop = defer([&] noexcept {
            cf.stop().get();
            stop_cm.get();
        });

        // Holding the gate is reported as an abort as soon as the manager is stopped,
        // whether the gate is closed yet or not.
        BOOST_REQUIRE_THROW(cm.get_incremental_repair_read_lock(view, "test").get(), abort_requested_exception);
        BOOST_REQUIRE(eventually_true([&] {
            return env.test_compaction_manager().is_compaction_state_gate_closed(view);
        }));
        BOOST_REQUIRE_THROW(cm.get_incremental_repair_write_lock(view, "test").get(), abort_requested_exception);

        cm.stop_and_disable_compaction("test", view).get();
        // Callers which check that compaction is disabled, e.g. truncate, must see it as such.
        BOOST_REQUIRE(cm.compaction_disabled(view));
        bool ran = false;
        cm.run_with_compaction_disabled(view, [&ran] {
            ran = true;
            return make_ready_future<>();
        }, "test").get();
        BOOST_REQUIRE(ran);
    });
}

// Stopping the manager closes the gates of the compaction states, while they can still be held:
// e.g. by a truncate, whose reenablers on other shards are destroyed asynchronously, through
// foreign_ptr, while the dropped table is already being stopped. Removing the table must still
// wait for the holders to leave before destroying its compaction state, and for the holders of
// the incremental repair lock, which outlive the gate holder used to acquire it.
SEASTAR_TEST_CASE(remove_waits_for_gate_closed_by_compaction_manager_stop_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto cf = env.make_table_for_tests(table_for_tests::make_default_schema());
        auto& cm = env.test_compaction_manager().get_compaction_manager();
        auto& view = cf.as_compaction_group_view();

        auto cre = std::make_optional(cm.stop_and_disable_compaction("test", view).get());
        auto repair_lock = std::make_optional(cm.get_incremental_repair_read_lock(view, "test").get());

        // Doesn't complete until the table is stopped, see disable_compaction_after_compaction_manager_stop_test.
        auto stop_cm = cm.stop();
        std::optional<future<>> stop_cf;
        auto stop = defer([&] noexcept {
            cre.reset();
            repair_lock.reset();
            if (!stop_cf) {
                stop_cf = cf.stop();
            }
            stop_cf->get();
            stop_cm.get();
        });

        BOOST_REQUIRE(eventually_true([&] {
            return env.test_compaction_manager().is_compaction_state_gate_closed(view);
        }));

        // Removes the view from the manager, which has to wait for cre to release the gate.
        stop_cf = cf.stop();
        seastar::sleep(std::chrono::milliseconds(100)).get();
        BOOST_REQUIRE(!stop_cf->available());

        // And then for repair_lock to be released.
        cre.reset();
        seastar::sleep(std::chrono::milliseconds(100)).get();
        BOOST_REQUIRE(!stop_cf->available());
    });
}

void overlapping_starved_sstables_fn(test_env& env) {
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    const auto keys = tests::generate_partition_keys(5, cf.schema());
    auto min_key = keys.front();
    auto max_sstable_size_in_mb = 1;
    auto max_sstable_size_in_bytes = max_sstable_size_in_mb*1024*1024;

    // we compact 2 sstables: 0->2 in L1 and 0->1 in L2, and rely on strategy
    // to bring a sstable from level 3 that theoretically wasn't compacted
    // for many rounds and won't introduce an overlap.
    auto max_bytes_for_l1 = compaction::leveled_manifest::max_bytes_for_level(1, max_sstable_size_in_bytes);
    add_sstable_for_leveled_test(env, cf, max_bytes_for_l1*1.1, /*level*/1, min_key.key(), keys[2].key());
    add_sstable_for_leveled_test(env, cf, max_sstable_size_in_bytes, /*level*/2, min_key.key(), keys[1].key());
    add_sstable_for_leveled_test(env, cf, max_sstable_size_in_bytes, /*level*/3, min_key.key(), keys[1].key());

    std::vector<std::optional<dht::decorated_key>> last_compacted_keys(compaction::leveled_manifest::MAX_LEVELS);
    std::vector<int> compaction_counter(compaction::leveled_manifest::MAX_LEVELS);
    // make strategy think that level 3 wasn't compacted for many rounds
    compaction_counter[3] = compaction::leveled_manifest::NO_COMPACTION_LIMIT+1;

    auto candidates = get_candidates_for_leveled_strategy(*cf);
    compaction::incremental_compaction_strategy_options ics_options;
    compaction::leveled_manifest manifest = compaction::leveled_manifest::create(cf.as_compaction_group_view(), candidates, max_sstable_size_in_mb, ics_options);
    auto candidate = manifest.get_compaction_candidates(last_compacted_keys, compaction_counter);
    BOOST_REQUIRE(candidate.level == 2);
    BOOST_REQUIRE(candidate.sstables.size() == 3);
}

SEASTAR_TEST_CASE(overlapping_starved_sstables_test) {
    return test_env::do_with_async([](test_env& env) { overlapping_starved_sstables_fn(env); });
}

SEASTAR_TEST_CASE(overlapping_starved_sstables_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { overlapping_starved_sstables_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(overlapping_starved_sstables_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { overlapping_starved_sstables_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void check_overlapping_fn(test_env& env) {
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);

    const auto keys = tests::generate_partition_keys(4, cf.schema());
    const auto& min_key = keys.front();
    const auto& max_key = keys.back();

    auto sst1 = add_sstable_for_overlapping_test(env, cf, min_key.key(), keys[1].key());
    auto sst2 = add_sstable_for_overlapping_test(env, cf, min_key.key(), keys[2].key());
    auto sst3 = add_sstable_for_overlapping_test(env, cf, keys[3].key(), max_key.key());
    auto sst4 = add_sstable_for_overlapping_test(env, cf, min_key.key(), max_key.key());
    BOOST_REQUIRE(cf->get_sstables()->size() == 4);

    std::vector<shared_sstable> compacting = { sst1, sst2 };
    std::vector<shared_sstable> uncompacting = { sst3, sst4 };

    auto overlapping_sstables = compaction::leveled_manifest::overlapping(*cf.schema(), compacting, uncompacting);
    BOOST_REQUIRE(overlapping_sstables.size() == 1);
    BOOST_REQUIRE(overlapping_sstables.front() == sst4);
}

SEASTAR_TEST_CASE(check_overlapping) {
    return test_env::do_with_async([](test_env& env) { check_overlapping_fn(env); });
}

SEASTAR_TEST_CASE(check_overlapping_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { check_overlapping_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(check_overlapping_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { check_overlapping_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

future<> tombstone_purge(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    // In a column family with gc_grace_seconds set to 0, check that a tombstone
    // is purged after compaction.
    auto builder = schema_builder(this_smp_shard_count(), "tests", "tombstone_purge")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto compact = [&, s] (std::vector<shared_sstable> all, std::vector<shared_sstable> to_compact) -> std::vector<shared_sstable> {
        auto cf = env.make_table_for_tests(s);
        auto stop_cf = deferred_stop(cf);
        for (auto&& sst : all) {
            column_family_test(cf).add_sstable(sst).get();
        }
        return compact_sstables(env, compaction::compaction_descriptor(to_compact), cf, sst_gen).get().new_sstables;
    };

    auto next_timestamp = [] {
        static thread_local api::timestamp_type next = 1;
        return next++;
    };

    auto make_insert = [&] (partition_key key) {
        mutation m(s, key);
        auto timestamp = next_timestamp();
        testlog.info("make_insert: key={} timestamp={}", dht::decorate_key(*s, key), timestamp);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), timestamp);
        return m;
    };

    auto make_expiring = [&] (partition_key key, int ttl) {
        mutation m(s, key);
        auto timestamp = next_timestamp();
        testlog.info("make_expliring: key={} ttl={} timestamp={}", dht::decorate_key(*s, key), ttl, timestamp);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)),
            timestamp, gc_clock::duration(ttl));
        return m;
    };

    auto make_delete = [&] (partition_key key, gc_clock::time_point deletion_time = gc_clock::now()) {
        mutation m(s, key);
        tombstone tomb(next_timestamp(), deletion_time);
        testlog.info("make_delete: {}", tomb);
        m.partition().apply(tomb);
        return m;
    };

    auto assert_that_produces_dead_cell = [&] (auto& sst, partition_key& key) {
        auto reader = make_lw_shared<mutation_reader>(sstable_reader(sst, s, env.make_reader_permit()));
        read_mutation_from_mutation_reader(*reader).then([reader, s, &key] (mutation_opt m) {
            BOOST_REQUIRE(m);
            BOOST_REQUIRE(m->key().equal(*s, key));
            auto rows = m->partition().clustered_rows();
            BOOST_REQUIRE_EQUAL(rows.calculate_size(), 1);
            auto& row = rows.begin()->row();
            auto& cells = row.cells();
            BOOST_REQUIRE_EQUAL(cells.size(), 1);
            auto& cdef = *s->get_column_definition("value");
            BOOST_REQUIRE(!cells.cell_at(cdef.id).as_atomic_cell(cdef).is_live());
            return (*reader)();
        }).then([reader, s] (mutation_fragment_v2_opt m) {
            BOOST_REQUIRE(!m);
        }).finally([reader] {
            return reader->close();
        }).get();
    };

    auto alpha = partition_key::from_exploded(*s, {to_bytes("alpha")});
    auto beta = partition_key::from_exploded(*s, {to_bytes("beta")});

    auto ttl = 10;

    {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_insert(beta);
        auto mut3 = make_delete(alpha);

        std::vector<shared_sstable> sstables = {
                make_sstable_containing(sst_gen, {mut1, mut2}).get(),
                make_sstable_containing(sst_gen, {mut3}).get()
        };

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact(sstables, sstables);
        BOOST_REQUIRE_EQUAL(1, result.size());

        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut2)
                .produces_end_of_stream();
    }

    {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_insert(alpha);
        auto mut3 = make_delete(alpha);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2, mut3}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst2});
        BOOST_REQUIRE_EQUAL(1, result.size());

        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
    }

    {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_delete(alpha);
        auto mut3 = make_insert(beta);
        auto mut4 = make_insert(alpha);

        auto sst1 = make_sstable_containing(sst_gen, {mut1, mut2, mut3}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut4}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst1});
        BOOST_REQUIRE_EQUAL(1, result.size());

        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
    }

    {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_delete(alpha);
        auto mut3 = make_insert(beta);
        auto mut4 = make_insert(beta);

        auto sst1 = make_sstable_containing(sst_gen, {mut1, mut2, mut3}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut4}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst1});
        BOOST_REQUIRE_EQUAL(1, result.size());

        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
    }

    {
        // check that expired cell will not be purged if it will resurrect overwritten data.
        auto mut1 = make_insert(alpha);
        auto mut2 = make_expiring(alpha, ttl);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst2});
        BOOST_REQUIRE_EQUAL(1, result.size());
        assert_that_produces_dead_cell(result[0], alpha);

        result = compact({sst1, sst2}, {sst1, sst2});
        BOOST_REQUIRE_EQUAL(0, result.size());
    }
    {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_expiring(beta, ttl);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst2});
        BOOST_REQUIRE_EQUAL(0, result.size());
    }
    {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_expiring(alpha, ttl);
        auto mut3 = make_insert(beta);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2, mut3}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst1, sst2});
        BOOST_REQUIRE_EQUAL(1, result.size());
        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
    }
    {
        // We use int32_t for representing a timestamp in seconds since the
        // UNIX epoch. This timestamp "local_deletion_time" (ldt for short)
        // notes the time at which a tombstone was created. It is used for
        // purging the tombstone after gc_grace_seconds.
        //
        // If ldt is greater than INT32_MAX (2147483647), then it cannot be
        // represented using a int32_t. probably more importantly, it
        // represents a time point too far in the future -- after 19 Jan 2028.
        // so the tombstone would practically live with us forever. so, the
        // sstable writer just caps it to INT32_MAX - 1 when reading a
        // tombstone with a TTL after this timepoint. and we also consider
        // it as the indication of a problem and report it using the metrics
        // named "scylla_sstables_capped_tombstone_deletion_time" which
        // notes the total number of tombstones whose deletion_time breaches
        // the limit.
        //
        // This test verifies that the metrics reflecting the number of
        // tombstones with far-into-the-future ldts by inserting tombstones
        // with a ldt greater than the date.
        auto deletion_time = gc_clock::from_time_t(sstables::max_deletion_time + 1);
        // The counter is a process-wide (per-shard) counter that is never
        // reset, so compare against a snapshot taken before the write.
        auto capped_before = sstables_stats::get_shard_stats().capped_tombstone_deletion_time;
        auto sst1 = make_sstable_containing(sst_gen,
                                            {make_insert(alpha),
                                             make_delete(alpha, deletion_time)},
                                            validate::no).get();
        auto result = compact({sst1}, {sst1});
        BOOST_CHECK_EQUAL(capped_before + 1, sstables_stats::get_shard_stats().capped_tombstone_deletion_time);
    }
    {
        // Verify that old live data inhibit tombstone_gc of partition tombstone
        auto mut1 = make_insert(alpha);
        auto mut2 = make_delete(alpha);
        auto mut3 = make_insert(beta);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2, mut3}).get();

        forward_jump_clocks(std::chrono::seconds(1));

        auto result = compact({sst1, sst2}, {sst2});
        BOOST_REQUIRE_EQUAL(1, result.size());
        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut3)
                .produces(mut2)
                .produces_end_of_stream();
    }
    {
        // Verify that old deleted data do not inhibit tombstone_gc of partition tombstone
        auto mut1 = make_delete(alpha);
        auto mut2 = make_delete(alpha);
        auto mut3 = make_insert(beta);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2, mut3}).get();

        forward_jump_clocks(std::chrono::seconds(1));

        auto result = compact({sst1, sst2}, {sst2});
        BOOST_REQUIRE_EQUAL(1, result.size());
        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
    }
    {
        // Verify that old live data inhibit tombstone_gc of expired cell
        auto mut1 = make_insert(alpha);
        auto mut2 = make_expiring(alpha, ttl);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst2});
        BOOST_REQUIRE_EQUAL(1, result.size());
        assert_that_produces_dead_cell(result[0], alpha);
    }
    {
        // Verify that old deleted data do not inhibit tombstone_gc of expired cell
        auto mut1 = make_delete(alpha);
        auto mut2 = make_expiring(alpha, ttl);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2}).get();

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto result = compact({sst1, sst2}, {sst2});
        BOOST_REQUIRE_EQUAL(0, result.size());
    }
    return make_ready_future();
}

SEASTAR_TEST_CASE(tombstone_purge_test) {
    return test_env::do_with_async([](test_env& env) { tombstone_purge(env).get(); });
}

SEASTAR_TEST_CASE(tombstone_purge_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { tombstone_purge(env).get(); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(tombstone_purge_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { tombstone_purge(env).get(); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

future<> mv_tombstone_purge(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    // In a column family with gc_grace_seconds set to 0, check that a tombstone
    // is purged after compaction.
    auto builder = schema_builder(this_smp_shard_count(), "tests", "tombstone_purge")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto compact = [&, s] (std::vector<shared_sstable> all, std::vector<shared_sstable> to_compact) -> std::vector<shared_sstable> {
        auto cf = env.make_table_for_tests(s);
        auto stop_cf = deferred_stop(cf);
        for (auto&& sst : all) {
            column_family_test(cf).add_sstable(sst).get();
        }
        return compact_sstables(env, compaction::compaction_descriptor(to_compact), cf, sst_gen).get().new_sstables;
    };

    auto next_timestamp = [] {
        static thread_local api::timestamp_type next = 1;
        return next++;
    };

    auto make_insert = [&] (partition_key key, int32_t ck = 0, int32_t value = 1, std::optional<api::timestamp_type> timestamp = std::nullopt, std::optional<api::timestamp_type> created_at = std::nullopt) {
        mutation m(s, key);
        if (!timestamp) {
            created_at = timestamp = next_timestamp();
        } else if (!created_at) {
            created_at = next_timestamp();
        }
        auto c_key = clustering_key::from_single_value(*s, int32_type->decompose(data_value(ck)));
        testlog.info("make_insert: key={} ck={} timestamp={} created_at={}", dht::decorate_key(*s, key), ck, *timestamp, *created_at);
        m.set_clustered_cell(
                c_key,
                bytes("value"),
                data_value(value),
                *timestamp);
        m.partition().clustered_row(*s, c_key).apply(row_marker(*created_at));
        return m;
    };

    auto make_delete_row = [&] (partition_key key, int32_t ck = 0, gc_clock::time_point deletion_time = gc_clock::now(), std::optional<api::timestamp_type> deleted_at = std::nullopt) {
        mutation m(s, key);
        if (!deleted_at) {
            deleted_at = next_timestamp();
        }
        shadowable_tombstone shadowable(*deleted_at, deletion_time);
        auto c_key = clustering_key::from_single_value(*s, int32_type->decompose(data_value(ck)));
        testlog.info("make_delete_row: key={} ck={} shadowable_tombstone={}", dht::decorate_key(*s, key), ck, shadowable);
        m.partition().clustered_row(*s, c_key).apply(shadowable);
        return m;
    };

    auto alpha = partition_key::from_exploded(*s, {to_bytes("alpha")});

    {
        // Simulate materialized views update
        // We expect mut2 to delete mut1, and be purged
        // Since the shadowable tombstone in mut4 is ignored as it is dead
        // and insert in mut5 has higher timestamp.
        // This will leave only the insert in mut3 when compacting mut1-3 together.
        //
        // cql commands that reproduce the following mutation:
        //  create keyspace ks with replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1};
        //  use ks;
        //  create table base_table (id text primary key, ck int, value int);
        //  create materialized view mv as select id, ck, value from base_table where id is not null and ck is not null primary key (id, ck);
        //
        //  insert into base_table (id, ck, value) values ('alpha', 1, 1) using timestamp 1;
        auto mut1 = make_insert(alpha, 1, 1, api::timestamp_type(1), api::timestamp_type(1));
        //  insert into base_table (id, ck) values ('alpha', 2) using timestamp 2;
        auto mut2 = make_delete_row(alpha, 1, gc_clock::now(), api::timestamp_type(1));
        auto mut3 = make_insert(alpha, 2, 1, api::timestamp_type(1), api::timestamp_type(2));
        //  insert into base_table (id, ck) values ('alpha', 3) using timestamp 3;
        auto mut4 = make_delete_row(alpha, 2, gc_clock::now(), api::timestamp_type(2));
        auto mut5 = make_insert(alpha, 3, 1, api::timestamp_type(1), api::timestamp_type(3));

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2, mut3}).get();
        auto sst3 = make_sstable_containing(sst_gen, {mut4, mut5}).get();

        forward_jump_clocks(std::chrono::seconds(1));

        auto result = compact({sst1, sst2, sst3}, {sst1, sst2});
        BOOST_REQUIRE_EQUAL(1, result.size());
        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
    }
    return make_ready_future();
}

SEASTAR_TEST_CASE(mv_tombstone_purge_test) {
    return test_env::do_with_async([](test_env& env) { mv_tombstone_purge(env).get(); });
}

// Another compaction's replacement is propagated to the sstable set snapshot a running compaction
// uses for tombstone GC. If none of the replaced sstables is in that snapshot, the replacement's
// output holds only data from after the snapshot was taken, and a compaction with a narrowed gc
// scope must not start consulting it. See regular_compaction::update_pending_ranges().
SEASTAR_TEST_CASE(tombstone_purge_ignores_replacement_of_sstables_outside_snapshot_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "tombstone_purge_pending_replacement")
                .with_column("pk", utf8_type, column_kind::partition_key)
                .with_column("ck", int32_type, column_kind::clustering_key)
                .with_column("v", int32_type);
        builder.set_gc_grace_seconds(0);
        auto s = builder.build();
        auto sst_gen = env.make_sst_factory(s);

        // Pending replacements are applied when the compaction starts writing a partition, so the
        // one under test needs a partition ahead of it.
        auto keys = tests::generate_partition_keys(2, s);
        const auto& first_pk = keys[0].key();
        const auto& pk = keys[1].key();
        auto make_ck = [&] (int32_t ck) {
            return clustering_key::from_single_value(*s, int32_type->decompose(ck));
        };
        auto make_row = [&] (int32_t ck, api::timestamp_type ts, const partition_key& key) {
            mutation m(s, key);
            m.set_clustered_cell(make_ck(ck), bytes("v"), data_value(int32_t(1)), ts);
            return m;
        };
        auto make_row_of_pk = [&] (int32_t ck, api::timestamp_type ts) {
            return make_row(ck, ts, pk);
        };

        // The compacted sstable: a GC-eligible tombstone over ck=0, and live rows, so that the
        // sstable is not fully expired and the tombstone goes through the purge check.
        auto input_mut = make_row_of_pk(1, 3000);
        input_mut.partition().apply_delete(*s, make_ck(0), tombstone(2000, gc_clock::now() - std::chrono::hours(1)));
        const auto first_mut = make_row(1, 3000, first_pk);
        // In the snapshot but not compacted, with nothing the tombstone shadows.
        auto snapshot_sst = make_sstable_containing(sst_gen, {make_row_of_pk(2, 3000)}).get();
        // Not in the snapshot, e.g. flushed after it was taken.
        auto fresh_sst = make_sstable_containing(sst_gen, {make_row_of_pk(3, 3000)}).get();
        // What another compaction rewrote the removed sstables into: a row the tombstone shadows.
        auto rewritten_sst = make_sstable_containing(sst_gen, {make_row_of_pk(0, 1000)}).get();

        auto tombstone_purged = [&] (compaction::tombstone_gc_scope gc_scope, std::vector<shared_sstable> removed) {
            auto input_sst = make_sstable_containing(sst_gen, {first_mut, input_mut}).get();
            auto cf = env.make_table_for_tests(s);
            auto stop_cf = deferred_stop(cf);
            column_family_test(cf).add_sstable(input_sst).get();
            column_family_test(cf).add_sstable(snapshot_sst).get();
            auto& table_s = cf.as_compaction_group_view();

            auto descriptor = compaction::compaction_descriptor({input_sst});
            descriptor.gc_scope = gc_scope;
            descriptor.gc_state = table_s.get_tombstone_gc_state();
            descriptor.enable_garbage_collection(*table_s.main_sstable_set().get());
            descriptor.creator = [&] (shard_id) { return sst_gen(); };
            descriptor.replacer = sstables::replacer_fn_no_op();

            compaction::compaction_result result;
            run_compaction_task(env, descriptor.run_identifier, table_s, [&] (compaction::compaction_data& cdata) {
                // Queued by the other compaction's replacer; applied before the first partition.
                cdata.pending_replacements.push_back({std::move(removed), {rewritten_sst}});
                return do_with(compaction::compaction_progress_monitor{}, [&] (compaction::compaction_progress_monitor& progress_monitor) {
                    return ::compaction::compact_sstables(std::move(descriptor), cdata, table_s, progress_monitor).then([&] (compaction::compaction_result res) {
                        result = std::move(res);
                    });
                });
            }).get();

            BOOST_REQUIRE_EQUAL(result.new_sstables.size(), 1);
            auto reader = sstable_reader(result.new_sstables.front(), s, env.make_reader_permit());
            auto close_reader = deferred_close(reader);
            BOOST_REQUIRE(read_mutation_from_mutation_reader(reader).get());
            auto m = read_mutation_from_mutation_reader(reader).get();
            BOOST_REQUIRE(m);
            BOOST_REQUIRE(m->key().equal(*s, pk));
            return m->partition().tombstone_for_row(*s, make_ck(0)).tomb() == tombstone();
        };

        // None of the removed sstables is in the snapshot: the output is not consulted.
        BOOST_REQUIRE(tombstone_purged(compaction::tombstone_gc_scope::skip_memtable, {fresh_sst}));
        // One of them is: the output holds data of the snapshot and must be consulted.
        BOOST_REQUIRE(!tombstone_purged(compaction::tombstone_gc_scope::skip_memtable, {fresh_sst, snapshot_sst}));
        // Without a narrowed scope, the output is consulted regardless.
        BOOST_REQUIRE(!tombstone_purged(compaction::tombstone_gc_scope::all, {fresh_sst}));
    });
}

SEASTAR_TEST_CASE(mv_tombstone_purge_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { mv_tombstone_purge(env).get(); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(mv_tombstone_purge_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { mv_tombstone_purge(env).get(); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

future<> sstable_rewrite(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    auto s = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family)
            .with_column("p1", utf8_type, column_kind::partition_key)
            .with_column("c1", utf8_type, column_kind::clustering_key)
            .with_column("r1", utf8_type)
            .build();
    auto sst_gen = env.make_sst_factory(s);

    const column_definition& r1_col = *s->get_column_definition("r1");

    auto key_for_this_shard = tests::generate_partition_keys(1, s);
    auto c_key = clustering_key::from_exploded(*s, {to_bytes("c1")});
    mutation mut(s, key_for_this_shard[0]);
    mut.set_clustered_cell(c_key, r1_col, make_atomic_cell(utf8_type, bytes("a")));

    auto sstp = make_sstable_containing(sst_gen, {std::move(mut)}).get();
    auto key = key_for_this_shard[0];
    std::vector<sstables::shared_sstable> new_tables;
    auto creator = [&] {
        auto sst = sst_gen();
        new_tables.emplace_back(sst);
        return sst;
    };
    auto cf = env.make_table_for_tests(s);
    auto stop_cf = deferred_stop(cf);
    std::vector<shared_sstable> sstables;
    sstables.push_back(std::move(sstp));

    compact_sstables(env, compaction::compaction_descriptor(std::move(sstables)), cf, creator).get();
    BOOST_REQUIRE(new_tables.size() == 1);
    auto newsst = new_tables[0];
    auto reader = sstable_reader(newsst, s, env.make_reader_permit());
    auto close_reader = deferred_close(reader);
    auto m = reader().get();
    BOOST_REQUIRE(m);
    BOOST_REQUIRE(m->is_partition_start());
    BOOST_REQUIRE(m->as_partition_start().key().equal(*s, key));
    reader.next_partition().get();
    m = reader().get();
    BOOST_REQUIRE(!m);
    return make_ready_future();
}

SEASTAR_TEST_CASE(sstable_rewrite_test) {
    return test_env::do_with_async([](test_env& env) { sstable_rewrite(env).get(); });
}

SEASTAR_TEST_CASE(sstable_rewrite_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { sstable_rewrite(env).get(); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(sstable_rewrite_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { sstable_rewrite(env).get(); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}


future<> sstable_max_local_deletion_time_2(test_env& env) {
    // Create sstable A with 5x column with TTL 100 and 1x column with TTL 1000
    // Create sstable B with tombstone for column in sstable A with TTL 1000.
    // Compact them and expect that maximum deletion time is that of column with TTL 100.
    for (auto version : writable_sstable_versions) {
        schema_builder builder(this_smp_shard_count(), some_keyspace, some_column_family);
        builder.with_column("p1", utf8_type, column_kind::partition_key);
        builder.with_column("c1", utf8_type, column_kind::clustering_key);
        builder.with_column("r1", utf8_type);
        schema_ptr s = builder.build(schema_builder::compact_storage::no);
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto sst_gen = env.make_sst_factory(s, version);
        auto mt = make_lw_shared<replica::memtable>(s);
        auto now = gc_clock::now();
        int32_t last_expiry = 0;
        auto add_row = [&now, &mt, &s, &last_expiry](mutation &m, bytes column_name, uint32_t ttl) {
            auto c_key = clustering_key::from_exploded(*s, {column_name});
            last_expiry = (now + gc_clock::duration(ttl)).time_since_epoch().count();
            m.set_clustered_cell(c_key, *s->get_column_definition("r1"),
                                 make_atomic_cell(utf8_type, bytes(""), ttl, last_expiry));
            mt->apply(std::move(m));
        };

        mutation m(s, partition_key::from_exploded(*s, {to_bytes("deletetest")}));
        for (auto i = 0; i < 5; i++) {
            add_row(m, to_bytes("deletecolumn" + to_sstring(i)), 100);
        }
        add_row(m, to_bytes("todelete"), 1000);
        auto sst1 = make_sstable_containing(sst_gen, mt).get();
        BOOST_REQUIRE(last_expiry == sst1->get_stats_metadata().max_local_deletion_time);

        mt = make_lw_shared<replica::memtable>(s);
        m = mutation(s, partition_key::from_exploded(*s, {to_bytes("deletetest")}));
        tombstone tomb(api::new_timestamp(), now);
        m.partition().apply_delete(*s, clustering_key::from_exploded(*s, {to_bytes("todelete")}), tomb);
        mt->apply(std::move(m));
        auto sst2 = make_sstable_containing(sst_gen, mt).get();
        BOOST_REQUIRE(now.time_since_epoch().count() == sst2->get_stats_metadata().max_local_deletion_time);

        auto creator = sst_gen;
        auto info = compact_sstables(env, compaction::compaction_descriptor({sst1, sst2}), cf, creator).get();
        BOOST_REQUIRE(info.new_sstables.size() == 1);
        BOOST_REQUIRE(((now + gc_clock::duration(100)).time_since_epoch().count()) ==
                      info.new_sstables.front()->get_stats_metadata().max_local_deletion_time);
    }
    return make_ready_future();
}

SEASTAR_TEST_CASE(test_sstable_max_local_deletion_time_2) {
    return test_env::do_with_async([](test_env& env) { sstable_max_local_deletion_time_2(env).get(); });
}

SEASTAR_TEST_CASE(test_sstable_max_local_deletion_time_2_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { sstable_max_local_deletion_time_2(env).get(); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_sstable_max_local_deletion_time_2_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { sstable_max_local_deletion_time_2(env).get(); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

static stats_metadata build_stats(int64_t min_timestamp, int64_t max_timestamp, int32_t max_local_deletion_time) {
    stats_metadata stats = {};
    stats.min_timestamp = min_timestamp;
    stats.max_timestamp = max_timestamp;
    stats.max_local_deletion_time = max_local_deletion_time;
    return stats;
}

void get_fully_expired_sstables_fn(test_env& env) {
    const auto keys = tests::generate_partition_keys(4, table_for_tests::make_default_schema());
    const auto& min_key = keys.front();
    const auto& max_key = keys.back();

    auto t0 = gc_clock::from_time_t(1).time_since_epoch().count();
    auto t1 = gc_clock::from_time_t(10).time_since_epoch().count();
    auto t2 = gc_clock::from_time_t(15).time_since_epoch().count();
    auto t3 = gc_clock::from_time_t(20).time_since_epoch().count();
    auto t4 = gc_clock::from_time_t(30).time_since_epoch().count();

    auto schema = table_for_tests::make_default_schema();
    {
        auto cf = env.make_table_for_tests(schema);
        auto close_cf = deferred_stop(cf);

        auto sst1 = add_sstable_for_overlapping_test(env, cf, min_key.key(), keys[1].key(), build_stats(t0, t1, t1));
        auto sst2 = add_sstable_for_overlapping_test(env, cf, min_key.key(), keys[2].key(), build_stats(t0, t1, std::numeric_limits<int32_t>::max()));
        auto sst3 = add_sstable_for_overlapping_test(env, cf, min_key.key(), max_key.key(), build_stats(t3, t4, std::numeric_limits<int32_t>::max()));
        std::vector<sstables::shared_sstable> compacting = { sst1, sst2 };
        auto expired = get_fully_expired_sstables(cf.as_compaction_group_view(), compacting, /*gc before*/gc_clock::from_time_t(15) + cf->schema()->gc_grace_seconds());
        BOOST_REQUIRE(expired.size() == 0);
    }

    {
        auto cf = env.make_table_for_tests(schema);
        auto close_cf = deferred_stop(cf);

        auto sst1 = add_sstable_for_overlapping_test(env, cf, min_key.key(), keys[1].key(), build_stats(t0, t1, t1));
        auto sst2 = add_sstable_for_overlapping_test(env, cf, min_key.key(), keys[2].key(), build_stats(t2, t3, std::numeric_limits<int32_t>::max()));
        auto sst3 = add_sstable_for_overlapping_test(env, cf, min_key.key(), max_key.key(), build_stats(t3, t4, std::numeric_limits<int32_t>::max()));
        std::vector<sstables::shared_sstable> compacting = { sst1, sst2 };
        auto expired = get_fully_expired_sstables(cf.as_compaction_group_view(), compacting, /*gc before*/gc_clock::from_time_t(25) + cf->schema()->gc_grace_seconds());
        BOOST_REQUIRE(expired.size() == 1);
        auto expired_sst = *expired.begin();
        BOOST_REQUIRE(expired_sst == sst1);
    }
}

SEASTAR_TEST_CASE(get_fully_expired_sstables_test) {
    return test_env::do_with_async([](test_env& env) { get_fully_expired_sstables_fn(env); });
}

SEASTAR_TEST_CASE(get_fully_expired_sstables_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { get_fully_expired_sstables_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(get_fully_expired_sstables_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { get_fully_expired_sstables_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void compaction_with_fully_expired_table_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "la", "cf")
        .with_column("pk", utf8_type, column_kind::partition_key)
        .with_column("ck1", utf8_type, column_kind::clustering_key)
        .with_column("r1", int32_type);

    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    auto key = partition_key::from_exploded(*s, {to_bytes("key1")});
    auto c_key = clustering_key_prefix::from_exploded(*s, {to_bytes("c1")});
    auto sst_gen = env.make_sst_factory(s);

    mutation m(s, key);
    tombstone tomb(api::new_timestamp(), gc_clock::now() - std::chrono::seconds(3600));
    m.partition().apply_delete(*s, c_key, tomb);
    auto sst = make_sstable_containing(sst_gen, {std::move(m)}).get();

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);

    auto ssts = std::vector<shared_sstable>{ sst };

    auto expired = get_fully_expired_sstables(cf.as_compaction_group_view(), ssts, gc_clock::now());
    BOOST_REQUIRE(expired.size() == 1);
    auto expired_sst = *expired.begin();
    BOOST_REQUIRE(expired_sst == sst);

    auto ret = compact_sstables(env, compaction::compaction_descriptor(ssts), cf, sst_gen).get();
    BOOST_REQUIRE(ret.new_sstables.empty());
    BOOST_REQUIRE(ret.stats.end_size == 0);
}

SEASTAR_TEST_CASE(compaction_with_fully_expired_table) {
    return test_env::do_with_async([](test_env& env) { compaction_with_fully_expired_table_fn(env); });
}

SEASTAR_TEST_CASE(compaction_with_fully_expired_table_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compaction_with_fully_expired_table_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(compaction_with_fully_expired_table_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compaction_with_fully_expired_table_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

SEASTAR_TEST_CASE(time_window_strategy_time_window_tests) {
    using namespace std::chrono;

    api::timestamp_type tstamp1 = duration_cast<microseconds>(milliseconds(1451001601000L)).count(); // 2015-12-25 @ 00:00:01, in milliseconds
    api::timestamp_type tstamp2 = duration_cast<microseconds>(milliseconds(1451088001000L)).count(); // 2015-12-26 @ 00:00:01, in milliseconds
    api::timestamp_type low_hour = duration_cast<microseconds>(milliseconds(1451001600000L)).count(); // 2015-12-25 @ 00:00:00, in milliseconds


    // A 1 hour window should round down to the beginning of the hour
    BOOST_REQUIRE(compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), tstamp1) == low_hour);

    // A 1 minute window should round down to the beginning of the hour
    BOOST_REQUIRE(compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(minutes(1)), tstamp1) == low_hour);

    // A 1 day window should round down to the beginning of the hour
    BOOST_REQUIRE(compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(24)), tstamp1) == low_hour);

    // The 2 day window of 2015-12-25 + 2015-12-26 should round down to the beginning of 2015-12-25
    BOOST_REQUIRE(compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(24*2)), tstamp2) == low_hour);

    return make_ready_future<>();
}

void time_window_strategy_ts_resolution_check_fn(test_env& env) {
    auto ts = 1451001601000L; // 2015-12-25 @ 00:00:01, in milliseconds
    auto ts_in_ms = std::chrono::milliseconds(ts);
    auto ts_in_us = std::chrono::duration_cast<std::chrono::microseconds>(ts_in_ms);

    auto s = schema_builder(this_smp_shard_count(), "tests", "time_window_strategy")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type).build();

    const auto key = tests::generate_partition_key(s);

    {
        std::map<sstring, sstring> opts = { { compaction::time_window_compaction_strategy_options::TIMESTAMP_RESOLUTION_KEY, "MILLISECONDS" }, };
        compaction::time_window_compaction_strategy_options options(opts);

        auto sst = env.make_sstable(s);
        sstables::test(sst).set_values(key.key(), key.key(), build_stats(ts_in_ms.count(), ts_in_ms.count(), std::numeric_limits<int32_t>::max()));

        auto ret = compaction::time_window_compaction_strategy::get_buckets({ sst }, options);
        auto expected = compaction::time_window_compaction_strategy::get_window_lower_bound(options.get_sstable_window_size(), ts_in_us.count());

        BOOST_REQUIRE(ret.second == expected);
    }

    {
        std::map<sstring, sstring> opts = { { compaction::time_window_compaction_strategy_options::TIMESTAMP_RESOLUTION_KEY, "MICROSECONDS" }, };
        compaction::time_window_compaction_strategy_options options(opts);

        auto sst = env.make_sstable(s);
        sstables::test(sst).set_values(key.key(), key.key(), build_stats(ts_in_us.count(), ts_in_us.count(), std::numeric_limits<int32_t>::max()));

        auto ret = compaction::time_window_compaction_strategy::get_buckets({ sst }, options);
        auto expected = compaction::time_window_compaction_strategy::get_window_lower_bound(options.get_sstable_window_size(), ts_in_us.count());

        BOOST_REQUIRE(ret.second == expected);
    }
}

SEASTAR_TEST_CASE(time_window_strategy_ts_resolution_check) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_ts_resolution_check_fn(env); });
}

SEASTAR_TEST_CASE(time_window_strategy_ts_resolution_check_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_ts_resolution_check_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(time_window_strategy_ts_resolution_check_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_ts_resolution_check_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

// newest_bucket() takes the sstable runs of each window.
static compaction::time_window_compaction_strategy::buckets_t
to_run_buckets(const std::map<api::timestamp_type, std::vector<shared_sstable>>& buckets) {
    compaction::time_window_compaction_strategy::buckets_t ret;
    for (const auto& [window, sstables] : buckets) {
        ret[window] = compaction::incremental_compaction_strategy::sstables_to_runs(sstables);
    }
    return ret;
}

void time_window_strategy_correctness_fn(test_env& env) {
    using namespace std::chrono;
    auto builder = schema_builder(this_smp_shard_count(), "tests", "time_window_strategy")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    auto s = builder.build();

    auto make_insert = [&] (partition_key key, api::timestamp_type t) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), t);
        return m;
    };

    // The start of the current 1-hour window. The test puts sstables into this window and
    // then checks that newest_bucket() treats it as the incoming window, so it must not read
    // the clock again: by then the clock may be in the next window (SCYLLADB-7202). Starting
    // at the window's start also keeps the sstables written below at tstamp + r in this window.
    api::timestamp_type tstamp = compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)),
        api::timestamp_clock::now().time_since_epoch().count());
    api::timestamp_type tstamp2 = tstamp - duration_cast<microseconds>(seconds(2L * 3600L)).count();

    std::vector<shared_sstable> sstables;

    // create 5 sstables
    for (api::timestamp_type t = 0; t < 3; t++) {
        auto key = partition_key::from_exploded(*s, {to_bytes("key" + to_sstring(t))});
        auto mut = make_insert(std::move(key), t);
        sstables.push_back(make_sstable_containing(env.make_sstable(s), {std::move(mut)}).get());
    }
    // Decrement the timestamp to simulate a timestamp in the past hour
    for (api::timestamp_type t = 3; t < 5; t++) {
        // And add progressively more cells into each sstable
        auto key = partition_key::from_exploded(*s, {to_bytes("key" + to_sstring(t))});
        auto mut = make_insert(std::move(key), t);
        sstables.push_back(make_sstable_containing(env.make_sstable(s), {std::move(mut)}).get());
    }

    std::map<sstring, sstring> options;
    compaction::time_window_compaction_strategy twcs(options);
    std::map<api::timestamp_type, std::vector<shared_sstable>> buckets;
    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    auto control = make_strategy_control_for_test(false);

    // We'll put 3 sstables into the newest bucket
    for (api::timestamp_type i = 0; i < 3; i++) {
        auto bound = compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), tstamp);
        buckets[bound].push_back(sstables[i]);
    }

    auto state = cf.as_compaction_group_view().get_compaction_strategy_state().get<compaction::time_window_compaction_strategy_state_ptr>();
    auto now = tstamp;
    auto new_bucket = twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), 4, 32,
        compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), now), *state);
    // incoming bucket should not be accepted when it has below the min threshold SSTables
    BOOST_REQUIRE(new_bucket.empty());

    new_bucket = twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), 2, 32,
        compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), now), *state);
    // incoming bucket should be accepted when it is larger than the min threshold SSTables
    BOOST_REQUIRE(!new_bucket.empty());

    // And 2 into the second bucket (1 hour back)
    for (api::timestamp_type i = 3; i < 5; i++) {
        auto bound = compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), tstamp2);
        buckets[bound].push_back(sstables[i]);
    }

    // "an sstable with a single value should have equal min/max timestamps"
    for (auto& sst : sstables) {
        BOOST_REQUIRE(sst->get_stats_metadata().min_timestamp == sst->get_stats_metadata().max_timestamp);
    }

    // Test trim
    auto num_sstables = 40;
    for (int r = 5; r < num_sstables; r++) {
        auto key = partition_key::from_exploded(*s, {to_bytes("key" + to_sstring(r))});
        utils::chunked_vector<mutation> mutations;
        for (int i = 0 ; i < r ; i++) {
            mutations.push_back(make_insert(key, tstamp + r));
        }
        sstables.push_back(make_sstable_containing(env.make_sstable(s), std::move(mutations)).get());
    }

    // Reset the buckets, overfill it now
    for (int i = 0 ; i < 40; i++) {
        auto bound = compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)),
            sstables[i]->get_stats_metadata().max_timestamp);
        buckets[bound].push_back(sstables[i]);
    }

    new_bucket = twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), 4, 32,
        compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), now), *state);
    // new bucket should be trimmed to max threshold of 32
    BOOST_REQUIRE(new_bucket.size() == size_t(32));
}

SEASTAR_TEST_CASE(time_window_strategy_correctness_test) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_correctness_fn(env); });
}

// TWCS compacts each window with ICS, so a past window that was compacted into a single run
// holds possibly many fragments of it. That window is done, and must not be picked for the
// per-window major again because it holds more than one sstable, only once it holds more than
// one run.
SEASTAR_TEST_CASE(time_window_strategy_counts_runs_in_past_window_test) {
    return test_env::do_with_async([] (test_env& env) {
        using namespace std::chrono;
        auto builder = schema_builder(this_smp_shard_count(), "tests", "time_window_strategy")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type);
        builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
        auto s = builder.build();

        auto now = api::timestamp_clock::now().time_since_epoch().count();
        auto past = now - duration_cast<microseconds>(hours(2)).count();
        auto make_sstable = [&] (int key) {
            mutation m(s, partition_key::from_exploded(*s, {to_bytes(format("key{}", key))}));
            m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), past);
            return make_sstable_containing(env.make_sstable(s), {std::move(m)}).get();
        };

        auto window = compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), past);
        auto run_id = sstables::run_id::create_random_id();
        std::map<api::timestamp_type, std::vector<shared_sstable>> buckets;
        for (int key = 0; key < 3; key++) {
            auto sst = make_sstable(key);
            sstables::test(sst).set_run_identifier(run_id);
            buckets[window].push_back(std::move(sst));
        }

        std::map<sstring, sstring> options;
        compaction::time_window_compaction_strategy twcs(options);
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto control = make_strategy_control_for_test(false);
        auto state = cf.as_compaction_group_view().get_compaction_strategy_state().get<compaction::time_window_compaction_strategy_state_ptr>();
        auto now_window = compaction::time_window_compaction_strategy::get_window_lower_bound(duration_cast<seconds>(hours(1)), now);

        // The past window still needs its major compaction, but holds a single run already.
        state->recent_active_windows.insert(window);
        auto selected = twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), 4, 32, now_window, *state);
        BOOST_REQUIRE(selected.empty());

        // An sstable of another run lands in the window, e.g. from repair: it now needs compacting.
        buckets[window].push_back(make_sstable(3));
        state->recent_active_windows.insert(window);
        selected = twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), 4, 32, now_window, *state);
        BOOST_REQUIRE_EQUAL(selected.size(), 4);
    });
}

// Sstables written for different windows by an older compaction share its run identifier, and
// the sstable set keeps them in a single run when they don't overlap. Such a run is treated as
// a single sstable would be: it's kept whole, in the window of its max timestamp.
SEASTAR_TEST_CASE(time_window_strategy_buckets_run_by_max_timestamp_test) {
    return test_env::do_with_async([] (test_env& env) {
        using namespace std::chrono;
        simple_schema ss;
        auto s = ss.schema();
        auto keys = tests::generate_partition_keys(4, s);
        const auto window_size = duration_cast<seconds>(hours(1));
        const auto window = duration_cast<microseconds>(window_size).count();
        auto run_id = sstables::run_id::create_random_id();
        std::vector<shared_sstable> sstables;
        // Two disjoint fragments in each of two windows, all of the same run.
        for (unsigned i = 0; i < keys.size(); i++) {
            auto sst = env.make_sstable(s);
            sstables::test(sst).set_values_for_leveled_strategy(1 /* size */, 0 /* level */, (i / 2) * window, keys[i].key(), keys[i].key());
            sstables::test(sst).set_run_identifier(run_id);
            sstables.push_back(std::move(sst));
        }
        auto runs = compaction::incremental_compaction_strategy::sstables_to_runs(sstables);
        BOOST_REQUIRE_EQUAL(runs.size(), 1);

        compaction::time_window_compaction_strategy_options options({
                { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
                { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
        });
        auto [buckets, max_timestamp] = compaction::time_window_compaction_strategy::get_buckets(std::move(runs), options);
        BOOST_REQUIRE_EQUAL(buckets.size(), 1);
        BOOST_REQUIRE_EQUAL(max_timestamp, window);
        auto& bucket = buckets[window];
        BOOST_REQUIRE_EQUAL(bucket.size(), 1);
        auto fragments = bucket.front()->all() | std::ranges::to<std::unordered_set<shared_sstable>>();
        BOOST_REQUIRE(fragments == (sstables | std::ranges::to<std::unordered_set<shared_sstable>>()));
    });
}

SEASTAR_TEST_CASE(time_window_strategy_correctness_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_correctness_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(time_window_strategy_correctness_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_correctness_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

// Check that TWCS will only perform size-tiered on the current window and also
// the past windows that were already previously compacted into a single SSTable.
void time_window_strategy_size_tiered_behavior_correctness_fn(test_env& env) {
    using namespace std::chrono;
    auto builder = schema_builder(this_smp_shard_count(), "tests", "time_window_strategy")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto make_insert = [&] (partition_key key, api::timestamp_type t) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), t);
        return m;
    };

    std::map<sstring, sstring> options;
    compaction::time_window_compaction_strategy twcs(options);
    std::map<api::timestamp_type, std::vector<shared_sstable>> buckets; // windows
    int min_threshold = 4;
    int max_threshold = 32;
    auto window_size = duration_cast<seconds>(hours(1));

    auto add_new_sstable_to_bucket = [&] (api::timestamp_type ts, api::timestamp_type window_ts) {
        auto key = partition_key::from_exploded(*s, {to_bytes("key" + to_sstring(ts))});
        auto mut = make_insert(std::move(key), ts);
        auto sst = make_sstable_containing(sst_gen, {std::move(mut)}).get();
        // The size-tiered fallback, used for past windows, only squashes tiny sstables into the same
        // tier if none of them were recently written. SStables composing a past window are expected
        // to be old, as they were written before the window expired, so let's fake their write time.
        sstables::test(sst).set_data_file_write_time(db_clock::now() - std::chrono::hours(2));
        auto bound = compaction::time_window_compaction_strategy::get_window_lower_bound(window_size, window_ts);
        buckets[bound].push_back(std::move(sst));
    };

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    // Past windows only relax min_threshold when it isn't strictly enforced, as in production by default.
    cf.set_compaction_enforce_min_threshold(false);
    auto major_compact_bucket = [&] (api::timestamp_type window_ts) {
        auto bound = compaction::time_window_compaction_strategy::get_window_lower_bound(window_size, window_ts);
        auto ret = compact_sstables(env, compaction::compaction_descriptor(std::move(buckets[bound])), cf, sst_gen).get();
        BOOST_REQUIRE(ret.new_sstables.size() == 1);
        // Same rationale as above: the compacted sstable represents old data of a past window.
        sstables::test(ret.new_sstables.front()).set_data_file_write_time(db_clock::now() - std::chrono::hours(2));
        buckets[bound] = std::move(ret.new_sstables);
    };

    api::timestamp_type current_window_ts = api::timestamp_clock::now().time_since_epoch().count();
    api::timestamp_type past_window_ts = current_window_ts - duration_cast<microseconds>(seconds(2L * 3600L)).count();

    // create 1 sstable into past time window and let the strategy know about it
    add_new_sstable_to_bucket(0, past_window_ts);

    auto now = compaction::time_window_compaction_strategy::get_window_lower_bound(window_size, past_window_ts);
    auto control = make_strategy_control_for_test(false);

    // past window cannot be compacted because it has a single SSTable
    auto state = cf.as_compaction_group_view().get_compaction_strategy_state().get<compaction::time_window_compaction_strategy_state_ptr>();
    BOOST_REQUIRE(twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), min_threshold, max_threshold, now, *state).size() == 0);

    // create min_threshold-1 sstables into current time window
    for (api::timestamp_type t = 0; t < min_threshold - 1; t++) {
        add_new_sstable_to_bucket(t, current_window_ts);
    }
    // add 1 sstable into past window.
    add_new_sstable_to_bucket(1, past_window_ts);

    now = compaction::time_window_compaction_strategy::get_window_lower_bound(window_size, current_window_ts);

    // past window can now be compacted into a single SSTable because it was the previous current (active) window.
    // current window cannot be compacted because it has less than min_threshold SSTables
    BOOST_REQUIRE(twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), min_threshold, max_threshold, now, *state).size() == 2);

    major_compact_bucket(past_window_ts);

    // now past window cannot be compacted again, because it was already compacted into a single SSTable, now it switches to STCS mode.
    BOOST_REQUIRE(twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), min_threshold, max_threshold, now, *state).size() == 0);

    // make past window contain 2 similar-sized SSTables, fewer than min_threshold, which applies only to the current window.
    add_new_sstable_to_bucket(1, past_window_ts);

    // now past window can be compacted again because it switched to STCS mode, where past windows need only 2 SSTables.
    BOOST_REQUIRE(twcs.newest_bucket(cf.as_compaction_group_view(), *control, to_run_buckets(buckets), min_threshold, max_threshold, now, *state).size() == 2);
}

SEASTAR_TEST_CASE(time_window_strategy_size_tiered_behavior_correctness) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_size_tiered_behavior_correctness_fn(env); });
}

SEASTAR_TEST_CASE(time_window_strategy_size_tiered_behavior_correctness_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_size_tiered_behavior_correctness_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(time_window_strategy_size_tiered_behavior_correctness_gcs,
                          gcs_fixture,
                          *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { time_window_strategy_size_tiered_behavior_correctness_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

future<> min_max_clustering_key_2(test_env& env) {
    for (const auto version : writable_sstable_versions) {
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                  .with_column("pk", utf8_type, column_kind::partition_key)
                  .with_column("ck1", utf8_type, column_kind::clustering_key)
                  .with_column("r1", int32_type)
                  .build();
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto sst_gen = env.make_sst_factory(s, version);
        auto mt = make_lw_shared<replica::memtable>(s);
        const column_definition &r1_col = *s->get_column_definition("r1");

        for (auto j = 0; j < 8; j++) {
            auto key = partition_key::from_exploded(*s, {to_bytes("key" + to_sstring(j))});
            mutation m(s, key);
            for (auto i = 100; i < 150; i++) {
                auto c_key = clustering_key::from_exploded(*s, {to_bytes(to_sstring(j) + "ck" + to_sstring(i))});
                m.set_clustered_cell(c_key, r1_col, make_atomic_cell(int32_type, int32_type->decompose(1)));
            }
            mt->apply(std::move(m));
        }
        auto sst = make_sstable_containing(sst_gen, mt).get();
        check_min_max_column_names(sst, {"0ck100"}, {"7ck149"});

        mt = make_lw_shared<replica::memtable>(s);
        auto key = partition_key::from_exploded(*s, {to_bytes("key9")});
        mutation m(s, key);
        for (auto i = 101; i < 299; i++) {
            auto c_key = clustering_key::from_exploded(*s, {to_bytes(to_sstring(9) + "ck" + to_sstring(i))});
            m.set_clustered_cell(c_key, r1_col, make_atomic_cell(int32_type, int32_type->decompose(1)));
        }
        mt->apply(std::move(m));
        auto sst2 = make_sstable_containing(sst_gen, mt).get();
        check_min_max_column_names(sst2, {"9ck101"}, {"9ck298"});

        auto creator = sst_gen;
        auto info = compact_sstables(env, compaction::compaction_descriptor({sst, sst2}), cf, creator).get();
        BOOST_REQUIRE(info.new_sstables.size() == 1);
        check_min_max_column_names(info.new_sstables.front(), {"0ck100"}, {"9ck298"});
    }
    return make_ready_future();
}

// Compaction reports its progress as the read progress of its input
// sstables, out of the sum of their data_size(). A finished compaction has
// read all of it, whatever the format. For `mu_parquet`, both are in raw size.
SEASTAR_TEST_CASE(compaction_progress_ends_at_data_size_test) {
    return test_env::do_with_async([] (test_env& env) {
        for (const auto version : writable_sstable_versions) {
            testlog.info("version={}", version);
            auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                    .with_column("pk", int32_type, column_kind::partition_key)
                    .with_column("ck", int32_type, column_kind::clustering_key)
                    .with_column("v", utf8_type)
                    .build();
            auto cf = env.make_table_for_tests(s);
            auto close_cf = deferred_stop(cf);
            auto sst_gen = env.make_sst_factory(s, version);
            const auto keys = tests::generate_partition_keys(20, s);
            const auto& v = *s->get_column_definition("v");
            auto make_input = [&] (int first_row) {
                utils::chunked_vector<mutation> muts;
                for (const auto& dk : keys) {
                    mutation m(s, dk);
                    for (int i = first_row; i < first_row + 20; ++i) {
                        auto ck = clustering_key::from_single_value(*s, int32_type->decompose(i));
                        m.set_clustered_cell(ck, v, atomic_cell::make_live(*utf8_type, 1, utf8_type->decompose(sstring(i % 300, 'v'))));
                    }
                    muts.push_back(std::move(m));
                }
                return make_sstable_containing(sst_gen, std::move(muts)).get();
            };
            auto sst1 = make_input(0);
            auto sst2 = make_input(10);

            auto& table_s = cf.as_compaction_group_view();
            auto descriptor = compaction::compaction_descriptor({sst1, sst2});
            descriptor.creator = [&] (shard_id) { return sst_gen(); };
            descriptor.replacer = replacer_fn_no_op();
            descriptor.gc_state = table_s.get_tombstone_gc_state();
            compaction::compaction_progress_monitor progress_monitor;
            uint64_t compaction_size = 0;
            run_compaction_task(env, descriptor.run_identifier, table_s, [&] (compaction::compaction_data& cdata) {
                return compaction::compact_sstables(std::move(descriptor), cdata, table_s, progress_monitor).then([&] (compaction::compaction_result) {
                    compaction_size = cdata.compaction_size;
                });
            }).get();
            BOOST_REQUIRE_EQUAL(compaction_size, sst1->data_size() + sst2->data_size());
            BOOST_REQUIRE_EQUAL(progress_monitor.get_progress(), compaction_size);
        }
    });
}

SEASTAR_TEST_CASE(min_max_clustering_key_test_2_test) {
    return test_env::do_with_async([](test_env& env) { min_max_clustering_key_2(env).get(); }, {});
}

SEASTAR_TEST_CASE(min_max_clustering_key_test_2_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { min_max_clustering_key_2(env).get(); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(min_max_clustering_key_test_2_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { min_max_clustering_key_2(env).get(); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void size_tiered_beyond_max_threshold_fn(test_env& env) {
    auto schema = table_for_tests::make_default_schema();
    auto cf = env.make_table_for_tests(schema);
    auto stop_cf = deferred_stop(cf);
    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, cf.schema()->compaction_strategy_options());

    std::vector<sstables::shared_sstable> candidates;
    int max_threshold = cf->schema()->max_compaction_threshold();
    candidates.reserve(max_threshold+1);
    const auto keys = tests::generate_partition_keys(2, cf->schema());
    for (auto i = 0; i < (max_threshold+1); i++) { // (max_threshold+1) sstables of similar size
        auto sst = env.make_sstable(cf->schema());
        sstables::test(sst).set_data_file_size(1);
        // So that the stats_metadata of the sst is written which is checked by incremental repair code
        sstables::test(sst).set_values(keys[0].key(), keys[1].key(), stats_metadata{});
        candidates.push_back(std::move(sst));
    }
    auto desc = get_sstables_for_compaction(cs, cf.as_compaction_group_view(), std::move(candidates)).get();
    BOOST_REQUIRE(desc.sstables.size() == size_t(max_threshold));
}

SEASTAR_TEST_CASE(size_tiered_beyond_max_threshold_test) {
    return test_env::do_with_async([](test_env& env) { size_tiered_beyond_max_threshold_fn(env); });
}

SEASTAR_TEST_CASE(size_tiered_beyond_max_threshold_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { size_tiered_beyond_max_threshold_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(size_tiered_beyond_max_threshold_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { size_tiered_beyond_max_threshold_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

// SizeTieredCompactionStrategy is deprecated and is merely an alias of
// IncrementalCompactionStrategy. The class name is still kept in the schema and
// reported back as-is, but the table is compacted by ICS, and it takes the ICS
// options rather than the STCS ones. For the CQL side of this - a warning on
// CREATE TABLE and a rejection on ALTER TABLE - see
// test/cqlpy/test_compaction_strategy_validation.py.
SEASTAR_THREAD_TEST_CASE(size_tiered_is_alias_of_incremental) {
    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, {});
    BOOST_REQUIRE(cs.type() == compaction::compaction_strategy_type::incremental);

    auto validate = [] (std::map<sstring, sstring> options) {
        compaction::compaction_strategy_impl::validate_options_for_strategy_type(options, compaction::compaction_strategy_type::size_tiered);
    };
    // An ICS-only option is accepted under the STCS name.
    BOOST_REQUIRE_NO_THROW(validate({{"space_amplification_goal", "1.5"}}));
    // So is the one STCS option ICS doesn't have, which is ignored, so that a
    // schema dumped from an older version can still be replayed as-is. Its value
    // is still validated, though, so that a bad one is still reported.
    BOOST_REQUIRE_NO_THROW(validate({{"cold_reads_to_omit", "0.5"}}));
    BOOST_REQUIRE_THROW(validate({{"cold_reads_to_omit", "3.5"}}), exceptions::configuration_exception);
    // An option neither of them has is still rejected.
    BOOST_REQUIRE_THROW(validate({{"no_such_option", "0.5"}}), exceptions::configuration_exception);
}

void sstable_expired_data_ratio(test_env& env) {
    auto make_schema = [&] (std::string_view cf, compaction::compaction_strategy_type cst) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", cf)
                .with_column("p1", utf8_type, column_kind::partition_key)
                .with_column("c1", utf8_type, column_kind::clustering_key)
                .with_column("r1", utf8_type);
        builder.set_compaction_strategy(cst);
        return builder.build();
    };

    auto stcs_schema = make_schema("stcs", compaction::compaction_strategy_type::size_tiered);
    auto stcs_table = env.make_table_for_tests(stcs_schema);
    auto close_stcs_table = deferred_stop(stcs_table);
    auto sst_gen = env.make_sst_factory(stcs_schema);

    auto mt = make_lw_shared<replica::memtable>(stcs_schema);

    static constexpr float expired = 0.33;
    // we want number of expired keys to be ~ 1.5*sstables::TOMBSTONE_HISTOGRAM_BIN_SIZE so as to
    // test ability of histogram to return a good estimation after merging keys.
    static int total_keys = std::ceil(sstables::TOMBSTONE_HISTOGRAM_BIN_SIZE/expired)*1.5;

    auto insert_key = [&stcs_schema, &mt] (bytes k, uint32_t ttl, uint32_t expiration_time) {
        auto key = partition_key::from_exploded(*stcs_schema, {k});
        mutation m(stcs_schema, key);
        auto c_key = clustering_key::from_exploded(*stcs_schema, {to_bytes("c1")});
        m.set_clustered_cell(c_key, *stcs_schema->get_column_definition("r1"), make_atomic_cell(utf8_type, bytes("a"), ttl, expiration_time));
        mt->apply(std::move(m));
    };

    auto expired_keys = total_keys*expired;
    auto now = gc_clock::now();
    for (auto i = 0; i < expired_keys; i++) {
        // generate expiration time at different time points or only a few entries would be created in histogram
        auto expiration_time = (now - gc_clock::duration(DEFAULT_GC_GRACE_SECONDS*2+i)).time_since_epoch().count();
        insert_key(to_bytes("expired_key" + to_sstring(i)), 1, expiration_time);
    }
    auto remaining = total_keys-expired_keys;
    auto expiration_time = (now + gc_clock::duration(3600)).time_since_epoch().count();
    for (auto i = 0; i < remaining; i++) {
        insert_key(to_bytes("key" + to_sstring(i)), 3600, expiration_time);
    }
    auto sst = make_sstable_containing(sst_gen, mt).get();
    const auto& stats = sst->get_stats_metadata();
    BOOST_REQUIRE(stats.estimated_tombstone_drop_time.bin.size() == sstables::TOMBSTONE_HISTOGRAM_BIN_SIZE);
    auto uncompacted_size = sst->data_size();
    // Asserts that two keys are equal to within a positive delta
        tombstone_gc_state gc_state = tombstone_gc_state::for_tests();
    BOOST_REQUIRE(std::fabs(sst->estimate_droppable_tombstone_ratio(now, gc_state, stcs_schema) - expired) <= 0.1);
    sstable_run run;
    BOOST_REQUIRE(run.insert(sst));
    BOOST_REQUIRE(std::fabs(run.estimate_droppable_tombstone_ratio(now, gc_state, stcs_schema) - expired) <= 0.1);

    auto creator = sst_gen;
    auto info = compact_sstables(env, compaction::compaction_descriptor({ sst }), stcs_table, creator).get();
    BOOST_REQUIRE(info.new_sstables.size() == 1);
    BOOST_REQUIRE(info.new_sstables.front()->estimate_droppable_tombstone_ratio(now, gc_state, stcs_schema) == 0.0f);
    BOOST_REQUIRE_CLOSE(info.new_sstables.front()->data_size(), uncompacted_size*(1-expired), 5);

    std::map<sstring, sstring> options;
    options.emplace("tombstone_threshold", "0.3f");

    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, options);
    // that's needed because sstable with expired data should be old enough.
    sstables::test(sst).set_data_file_write_time(db_clock::time_point::min());
    auto descriptor = get_sstables_for_compaction(cs, stcs_table.as_compaction_group_view(), { sst }).get();
    BOOST_REQUIRE(descriptor.sstables.size() == 1);
    BOOST_REQUIRE(descriptor.sstables.front() == sst);

    // Makes sure that get_sstables_for_compaction() is called with a compaction_group_view which will provide
    // the correct LCS state.
    auto lcs_table = env.make_table_for_tests(make_schema("lcs", compaction::compaction_strategy_type::leveled));
    auto close_lcs_table = deferred_stop(lcs_table);
    cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::leveled, options);
    sst->set_sstable_level(1);
    descriptor = get_sstables_for_compaction(cs, lcs_table.as_compaction_group_view(), { sst }).get();
    BOOST_REQUIRE(descriptor.sstables.size() == 1);
    BOOST_REQUIRE(descriptor.sstables.front() == sst);
    // make sure sstable picked for tombstone compaction removal won't be promoted or demoted.
    BOOST_REQUIRE(descriptor.sstables.front()->get_sstable_level() == 1U);

    // check tombstone compaction is disabled by default for TWCS
    auto twcs_table = env.make_table_for_tests(make_schema("twcs", compaction::compaction_strategy_type::time_window));
    auto close_twcs_table = deferred_stop(twcs_table);
    cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, {});
    descriptor = get_sstables_for_compaction(cs, twcs_table.as_compaction_group_view(), { sst }).get();
    BOOST_REQUIRE(descriptor.sstables.size() == 0);
    cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, options);
    descriptor = get_sstables_for_compaction(cs, twcs_table.as_compaction_group_view(), { sst }).get();
    BOOST_REQUIRE(descriptor.sstables.size() == 1);
    BOOST_REQUIRE(descriptor.sstables.front() == sst);

    // sstable with droppable ratio of 0.3 won't be included due to threshold
    {
        std::map<sstring, sstring> options;
        options.emplace("tombstone_threshold", "0.5f");
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, options);
        auto descriptor = get_sstables_for_compaction(cs, stcs_table.as_compaction_group_view(), { sst }).get();
        BOOST_REQUIRE(descriptor.sstables.size() == 0);
    }
    // sstable which was recently created won't be included due to min interval
    {
        std::map<sstring, sstring> options;
        options.emplace("tombstone_compaction_interval", "3600");
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, options);
        sstables::test(sst).set_data_file_write_time(db_clock::now());
        auto descriptor = get_sstables_for_compaction(cs, stcs_table.as_compaction_group_view(), { sst }).get();
        BOOST_REQUIRE(descriptor.sstables.size() == 0);
    }
    // sstable which should not be included because of droppable ratio of 0.3, will actually be included
    // because the droppable ratio check has been disabled with unchecked_tombstone_compaction set to true
    {
        std::map<sstring, sstring> options;
        options.emplace("tombstone_threshold", "0.5f");
        options.emplace("tombstone_compaction_interval", "3600");
        options.emplace("unchecked_tombstone_compaction", "true");
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, options);
        sstables::test(sst).set_data_file_write_time(db_clock::now() - std::chrono::seconds(7200));
        auto descriptor = get_sstables_for_compaction(cs, stcs_table.as_compaction_group_view(), { sst }).get();
        BOOST_REQUIRE(descriptor.sstables.size() == 1);
    }
}

SEASTAR_TEST_CASE(sstable_expired_data_ratio_test, *boost::unit_test::precondition(tests::has_scylla_test_env)) {
    return test_env::do_with_async([](test_env& env) { sstable_expired_data_ratio(env); });
}

SEASTAR_TEST_CASE(sstable_expired_data_ratio_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { sstable_expired_data_ratio(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(sstable_expired_data_ratio_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { sstable_expired_data_ratio(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void compaction_correctness_with_partitioned_sstable_set_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "tombstone_purge")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(0);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::leveled);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto compact = [&, s] (std::vector<shared_sstable> all) -> std::vector<shared_sstable> {
        // NEEDED for partitioned_sstable_set to actually have an effect
        std::for_each(all.begin(), all.end(), [] (auto& sst) { sst->set_sstable_level(1); });
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        return compact_sstables(env, compaction::compaction_descriptor(std::move(all), 0, 0 /*std::numeric_limits<uint64_t>::max()*/),
            cf, sst_gen).get().new_sstables;
    };

    auto make_insert = [&] (const dht::decorated_key& key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), 1 /* ts */);
        return m;
    };

    const auto keys = tests::generate_partition_keys(4, s);
    auto mut1 = make_insert(keys[0]);
    auto mut2 = make_insert(keys[1]);
    auto mut3 = make_insert(keys[2]);
    auto mut4 = make_insert(keys[3]);

    {
        std::vector<shared_sstable> sstables = {
                make_sstable_containing(sst_gen, {mut1, mut2}).get(),
                make_sstable_containing(sst_gen, {mut3, mut4}).get()
        };

        auto result = compact(std::move(sstables));
        BOOST_REQUIRE_EQUAL(4, result.size());

        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut1)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[1], s, env.make_reader_permit()))
                .produces(mut2)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[2], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[3], s, env.make_reader_permit()))
                .produces(mut4)
                .produces_end_of_stream();
    }

    {
        // with partitioned_sstable_set having an interval with exclusive lower boundary, example:
        // [mut1, mut2]
        // (mut2, mut3]
        std::vector<shared_sstable> sstables = {
                make_sstable_containing(sst_gen, {mut1, mut2}).get(),
                make_sstable_containing(sst_gen, {mut2, mut3}).get(),
                make_sstable_containing(sst_gen, {mut3, mut4}).get()
        };

        auto result = compact(std::move(sstables));
        BOOST_REQUIRE_EQUAL(4, result.size());

        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut1)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[1], s, env.make_reader_permit()))
                .produces(mut2)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[2], s, env.make_reader_permit()))
                .produces(mut3)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[3], s, env.make_reader_permit()))
                .produces(mut4)
                .produces_end_of_stream();
    }

    {
        // with gap between tables
        std::vector<shared_sstable> sstables = {
                make_sstable_containing(sst_gen, {mut1, mut2}).get(),
                make_sstable_containing(sst_gen, {mut4, mut4}).get()
        };

        auto result = compact(std::move(sstables));
        BOOST_REQUIRE_EQUAL(3, result.size());

        assert_that(sstable_reader(result[0], s, env.make_reader_permit()))
                .produces(mut1)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[1], s, env.make_reader_permit()))
                .produces(mut2)
                .produces_end_of_stream();
        assert_that(sstable_reader(result[2], s, env.make_reader_permit()))
                .produces(mut4)
                .produces_end_of_stream();
    }
}

SEASTAR_TEST_CASE(compaction_correctness_with_partitioned_sstable_set) {
    return test_env::do_with_async([](test_env& env) { compaction_correctness_with_partitioned_sstable_set_fn(env); });
}

SEASTAR_TEST_CASE(compaction_correctness_with_partitioned_sstable_set_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compaction_correctness_with_partitioned_sstable_set_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(compaction_correctness_with_partitioned_sstable_set_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compaction_correctness_with_partitioned_sstable_set_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void sstable_cleanup_correctness_fn(cql_test_env& cql_env, test_env& env) {
    auto& db = cql_env.local_db();
    auto ks_name = "ks";    // single_node_cql_env::ks_name
    auto s = schema_builder(this_smp_shard_count(), ks_name, "correcness_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type).build();

    auto sst_gen = env.make_sst_factory(s);

    auto make_insert = [&] (dht::decorated_key key) {
        mutation m(s, std::move(key));
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), api::timestamp_type(0));
        return m;
    };

    auto total_partitions = 10000U;
    auto local_keys = tests::generate_partition_keys(total_partitions, s);
    dht::decorated_key::less_comparator cmp(s);
    std::sort(local_keys.begin(), local_keys.end(), cmp);
    utils::chunked_vector<mutation> mutations;
    for (auto i = 0U; i < total_partitions; i++) {
        mutations.push_back(make_insert(local_keys.at(i)));
    }
    auto sst = make_sstable_containing(sst_gen, mutations).get();
    auto run_identifier = sst->run_identifier();

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();

    const auto& erm = db.find_keyspace(ks_name).get_static_effective_replication_map();
    auto local_ranges = compaction::make_owned_ranges_ptr(db.get_keyspace_local_ranges(erm).get());
    auto descriptor = compaction::compaction_descriptor({sst}, compaction::compaction_descriptor::default_level,
        compaction::compaction_descriptor::default_max_sstable_bytes, run_identifier, compaction::compaction_type_options::make_cleanup(), std::move(local_ranges));
    auto ret = compact_sstables(env, std::move(descriptor), cf, sst_gen).get();

    BOOST_REQUIRE(ret.new_sstables.size() == 1);
    BOOST_REQUIRE(ret.new_sstables.front()->get_estimated_key_count() >= total_partitions);
    BOOST_REQUIRE((ret.new_sstables.front()->get_estimated_key_count() - total_partitions) <= uint64_t(s->min_index_interval()));
    BOOST_REQUIRE(ret.new_sstables.front()->run_identifier() == run_identifier);

    dht::token_range_vector ranges;
    ranges.push_back(dht::token_range::make_singular(local_keys.at(0).token()));
    ranges.push_back(dht::token_range::make_singular(local_keys.at(10).token()));
    ranges.push_back(dht::token_range::make_singular(local_keys.at(100).token()));
    ranges.push_back(dht::token_range::make_singular(local_keys.at(900).token()));
    local_ranges = compaction::make_owned_ranges_ptr(std::move(ranges));
    descriptor = compaction::compaction_descriptor({sst}, compaction::compaction_descriptor::default_level,
                                    compaction::compaction_descriptor::default_max_sstable_bytes, run_identifier,
                                    compaction::compaction_type_options::make_cleanup(), std::move(local_ranges));
    ret = compact_sstables(env, std::move(descriptor), cf, sst_gen).get();
    BOOST_REQUIRE(ret.new_sstables.size() == 1);
    auto reader = ret.new_sstables[0]->as_mutation_source().make_mutation_reader(s, env.make_reader_permit(), query::full_partition_range, s->full_slice());
    assert_that(std::move(reader))
            .produces(local_keys[0])
            .produces(local_keys[10])
            .produces(local_keys[100])
            .produces(local_keys[900])
            .produces_end_of_stream();
}

SEASTAR_TEST_CASE(sstable_cleanup_correctness_test) {
    return do_with_cql_env([](auto& e) { return test_env::do_with_async([&e](test_env& env) { sstable_cleanup_correctness_fn(e, env); }); });
}

// Runs sstable_cleanup_correctness_fn on a cql_test_env that is configured
// with the given object-storage backend. cql_test_env owns the sharded
// storage_manager for the object-storage endpoints; the sstable-level test_env
// is constructed to share that same storage_manager (rather than starting its
// own sharded storage_manager, which would conflict on the same endpoints).
static future<> run_sstable_cleanup_correctness_with_storage(data_dictionary::storage_options storage) {
    auto db_cfg = make_shared<db::config>();
    db_cfg->object_storage_endpoints(make_storage_options_config(storage));

    cql_test_config cql_cfg;
    cql_cfg.db_config = db_cfg;

    return do_with_cql_env_thread([storage = std::move(storage)] (cql_test_env& e) {
        auto scf = make_sstable_compressor_factory_for_tests_in_thread();
        test_env env(test_env_config{.storage = storage}, *scf, &e.get_sstorage_manager().local());
        auto close_env = defer([&] noexcept { env.stop().get(); });
        env.plug_mock_sstables_registry();
        sstable_cleanup_correctness_fn(e, env);
    }, std::move(cql_cfg));
}

SEASTAR_TEST_CASE(sstable_cleanup_correctness_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return run_sstable_cleanup_correctness_with_storage(make_test_object_storage_options("S3"));
}

SEASTAR_FIXTURE_TEST_CASE(sstable_cleanup_correctness_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return run_sstable_cleanup_correctness_with_storage(make_test_object_storage_options("GS"));
}

void sstable_run_based_compaction_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "sstable_run_based_compaction_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();
    cf->set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);
    auto compact = [&, s] (std::vector<shared_sstable> all, auto replacer) -> std::vector<shared_sstable> {
        return compact_sstables(env, compaction::compaction_descriptor(std::move(all), 1, 0), cf, sst_gen, replacer).get().new_sstables;
    };
    auto make_insert = [&] (const dht::decorated_key& key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), 1 /* ts */);
        return m;
    };

    const auto keys = tests::generate_partition_keys(16, s, local_shard_only::yes, tests::key_size{8, 8});
    std::unordered_set<shared_sstable> sstables;
    std::vector<utils::observer<sstable&>> observers;
    sstables::sstable_run_based_compaction_strategy_for_tests cs;

    auto do_replace = [&] (const std::vector<shared_sstable>& old_sstables, const std::vector<shared_sstable>& new_sstables) {
        for (auto& old_sst : old_sstables) {
            BOOST_REQUIRE(sstables.contains(old_sst));
            sstables.erase(old_sst);
        }
        for (auto& new_sst : new_sstables) {
            BOOST_REQUIRE(!sstables.contains(new_sst));
            sstables.insert(new_sst);
        }
        column_family_test(cf).rebuild_sstable_list(cf.as_compaction_group_view(), new_sstables, old_sstables).get();
        env.test_compaction_manager().propagate_replacement(cf.as_compaction_group_view(), old_sstables, new_sstables);
    };

    auto do_incremental_replace = [&] (auto old_sstables, auto new_sstables, auto& expected_sst, auto& closed_sstables_tracker) {
        // that's because each sstable will contain only 1 mutation.
        BOOST_REQUIRE_EQUAL(old_sstables.size(), 1);
        BOOST_REQUIRE_EQUAL(new_sstables.size(), 1);
        auto old_sstable = old_sstables.front();
        // check that sstable replacement follows token order
        BOOST_REQUIRE_EQUAL(*expected_sst, old_sstable->generation());
        expected_sst++;
        // check that previously released sstables were already closed
        BOOST_REQUIRE_EQUAL(*closed_sstables_tracker, old_sstable->generation());

        do_replace(old_sstables, new_sstables);

        observers.push_back(old_sstable->add_on_closed_handler([&] (sstable& sst) {
            testlog.info("Closing sstable of generation {}", sst.generation());
            closed_sstables_tracker++;
        }));

        testlog.info("Removing sstable of generation {}, refcnt: {}", old_sstable->generation(), old_sstable->use_count());
    };

    auto do_compaction = [&] (size_t expected_input, size_t expected_output) mutable -> std::vector<shared_sstable> {
        auto input_ssts = std::vector<shared_sstable>(sstables.begin(), sstables.end());
        auto desc = get_sstables_for_compaction(cs, cf.as_compaction_group_view(), std::move(input_ssts)).get();

        // nothing to compact, move on.
        if (desc.sstables.empty()) {
            return {};
        }
        std::unordered_set<sstables::run_id> run_ids;
        bool incremental_enabled = std::any_of(desc.sstables.begin(), desc.sstables.end(), [&run_ids] (shared_sstable& sst) {
            return !run_ids.insert(sst->run_identifier()).second;
        });

        BOOST_REQUIRE_EQUAL(desc.sstables.size(), expected_input);
        auto sstable_run = desc.sstables
            | std::views::transform([] (auto& sst) { return sst->generation(); })
            | std::ranges::to<std::set<sstables::generation_type>>();
        auto expected_sst = sstable_run.begin();
        auto closed_sstables_tracker = sstable_run.begin();
        auto replacer = [&] (compaction::compaction_completion_desc desc) {
            auto old_sstables = std::move(desc.old_sstables);
            auto new_sstables = std::move(desc.new_sstables);
            BOOST_REQUIRE(expected_sst != sstable_run.end());
            if (incremental_enabled) {
                do_incremental_replace(std::move(old_sstables), std::move(new_sstables), expected_sst, closed_sstables_tracker);
            } else {
                do_replace(std::move(old_sstables), std::move(new_sstables));
                expected_sst = sstable_run.end();
            }
        };

        auto result = compact(std::move(desc.sstables), replacer);
        BOOST_REQUIRE_EQUAL(expected_output, result.size());
        BOOST_REQUIRE(expected_sst == sstable_run.end());
        return result;
    };

    // Generate 4 sstable runs composed of 4 fragments each after 4 compactions.
    // All fragments non-overlapping.
    for (auto i = 0U; i < keys.size(); i++) {
        auto sst = make_sstable_containing(sst_gen, { make_insert(keys[i]) }).get();
        sst->set_sstable_level(1);
        BOOST_REQUIRE_EQUAL(sst->get_sstable_level(), 1);
        column_family_test(cf).add_sstable(sst).get();
        sstables.insert(std::move(sst));
        do_compaction(4, 4);
    }
    BOOST_REQUIRE_EQUAL(sstables.size(), 16);

    // Generate 1 sstable run from 4 sstables runs of similar size
    auto result = do_compaction(16, 16);
    BOOST_REQUIRE_EQUAL(result.size(), 16);
    for (auto i = 0U; i < keys.size(); i++) {
        assert_that(sstable_reader(result[i], s, env.make_reader_permit()))
            .produces(make_insert(keys[i]))
            .produces_end_of_stream();
    }
}

SEASTAR_TEST_CASE(sstable_run_based_compaction_test) {
    return test_env::do_with_async([](test_env& env) { sstable_run_based_compaction_fn(env); });
}

SEASTAR_TEST_CASE(sstable_run_based_compaction_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { sstable_run_based_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(sstable_run_based_compaction_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { sstable_run_based_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void compaction_strategy_aware_major_compaction_fn(test_env& env) {
    auto s = schema_builder(this_smp_shard_count(), "tests", "compaction_strategy_aware_major_compaction_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type).build();

    auto make_insert = [&] (partition_key key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), api::timestamp_type(0));
        return m;
    };

    auto alpha = partition_key::from_exploded(*s, {to_bytes("alpha")});
    auto sst = make_sstable_containing(env.make_sstable(s), {make_insert(alpha)}).get();
    sst->set_sstable_level(2);
    auto sst2 = make_sstable_containing(env.make_sstable(s), {make_insert(alpha)}).get();
    sst2->set_sstable_level(3);
    auto candidates = std::vector<sstables::shared_sstable>({ sst, sst2 });

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);

    {
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::leveled, cf.schema()->compaction_strategy_options());
        auto descriptor = cs.get_major_compaction_job(cf.as_compaction_group_view(), candidates);
        BOOST_REQUIRE(descriptor.sstables.size() == candidates.size());
        BOOST_REQUIRE(uint32_t(descriptor.level) == compaction::leveled_compaction_strategy::ideal_level_for_input(candidates, 160*1024*1024));
    }

    {
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, cf.schema()->compaction_strategy_options());
        auto descriptor = cs.get_major_compaction_job(cf.as_compaction_group_view(), candidates);
        BOOST_REQUIRE(descriptor.sstables.size() == candidates.size());
        BOOST_REQUIRE(descriptor.level == 0);
    }
}

SEASTAR_TEST_CASE(compaction_strategy_aware_major_compaction_test) {
    return test_env::do_with_async([](test_env& env) { compaction_strategy_aware_major_compaction_fn(env); });
}

SEASTAR_TEST_CASE(compaction_strategy_aware_major_compaction_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compaction_strategy_aware_major_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(compaction_strategy_aware_major_compaction_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compaction_strategy_aware_major_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void backlog_tracker_correctness_after_changing_compaction_strategy_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "backlog_tracker_correctness_after_changing_compaction_strategy")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->set_compaction_strategy(compaction::compaction_strategy_type::leveled);

    {
        const auto keys = tests::generate_partition_keys(4, s);
        auto make_insert = [&] (const dht::decorated_key& key) {
            mutation m(s, key);
            m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), 1 /* ts */);
            return m;
        };
        auto mut1 = make_insert(keys[0]);
        auto mut2 = make_insert(keys[1]);
        auto mut3 = make_insert(keys[2]);
        auto mut4 = make_insert(keys[3]);
        std::vector<shared_sstable> ssts = {
                make_sstable_containing(sst_gen, {mut1, mut2}).get(),
                make_sstable_containing(sst_gen, {mut3, mut4}).get()
        };

        for (auto& sst : ssts) {
            cf.as_compaction_group_view().get_backlog_tracker().replace_sstables({}, {sst});
        }

        // Start compaction, then stop tracking compaction, switch to TWCS, wait for compaction to finish and check for backlog.
        // That's done to SCYLLA_ASSERT backlog will work for compaction that is finished and was stopped tracking.

        auto fut = compact_sstables(env, compaction::compaction_descriptor(ssts), cf, sst_gen);

        // set_compaction_strategy() itself is responsible for transferring charges from old to new backlog tracker.
        cf->set_compaction_strategy(compaction::compaction_strategy_type::time_window);
        for (auto& sst : ssts) {
            cf.as_compaction_group_view().get_backlog_tracker().replace_sstables({}, {sst});
        }

        auto ret = fut.get();
        BOOST_REQUIRE(ret.new_sstables.size() == 1);
    }
    // triggers code that iterates through registered compactions.
    cf->get_compaction_manager().backlog();
    cf.as_compaction_group_view().get_backlog_tracker().backlog(cf.as_compaction_backlog_source());
}

SEASTAR_TEST_CASE(backlog_tracker_correctness_after_changing_compaction_strategy) {
    return test_env::do_with_async([](test_env& env) { backlog_tracker_correctness_after_changing_compaction_strategy_fn(env); });
}

SEASTAR_TEST_CASE(backlog_tracker_correctness_after_changing_compaction_strategy_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { backlog_tracker_correctness_after_changing_compaction_strategy_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(backlog_tracker_correctness_after_changing_compaction_strategy_gcs,
                          gcs_fixture,
                          *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { backlog_tracker_correctness_after_changing_compaction_strategy_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void partial_sstable_run_filtered_out_fn(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    auto s = schema_builder(this_smp_shard_count(), "tests", "partial_sstable_run_filtered_out_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type).build();

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();

    sstables::run_id partial_sstable_run_identifier = sstables::run_id::create_random_id();
    mutation mut(s, partition_key::from_exploded(*s, {to_bytes("alpha")}));
    mut.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), 0);

    sstable_writer_config sst_cfg = env.manager().configure_writer();
    sst_cfg.run_identifier = partial_sstable_run_identifier;
    auto partial_sstable_run_sst = make_sstable_easy(env, make_mutation_reader_from_mutations(s, env.make_reader_permit(), std::move(mut)), sst_cfg);

    column_family_test(cf).add_sstable(partial_sstable_run_sst).get();

    auto generation_exists = [&cf] (sstables::generation_type generation) {
        auto sstables = cf->get_sstables();
        auto entry = std::ranges::find_if(*sstables, [generation] (shared_sstable sst) { return generation == sst->generation(); });
        return entry != sstables->end();
    };

    BOOST_REQUIRE(generation_exists(partial_sstable_run_sst->generation()));

    // register partial sstable run
    run_compaction_task(env, partial_sstable_run_identifier, cf.as_compaction_group_view(), [&cf] (compaction::compaction_data&) {
        return cf->compact_all_sstables(tasks::make_empty_task_info());
    }).get();

    // make sure partial sstable run has none of its fragments compacted.
    BOOST_REQUIRE(generation_exists(partial_sstable_run_sst->generation()));
}

SEASTAR_TEST_CASE(partial_sstable_run_filtered_out_test) {
    return test_env::do_with_async([](test_env& env) { partial_sstable_run_filtered_out_fn(env); });
}

SEASTAR_TEST_CASE(partial_sstable_run_filtered_out_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { partial_sstable_run_filtered_out_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(partial_sstable_run_filtered_out_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { partial_sstable_run_filtered_out_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

// Make sure that a custom tombstone-gced-only writer will be fed with gc'able tombstone
// from the regular compaction's input sstable.
void purged_tombstone_consumer_sstable_fn(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    auto builder = schema_builder(this_smp_shard_count(), "tests", "purged_tombstone_consumer_sstable_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    class compacting_sstable_writer_test {
        shared_sstable& _sst;
        sstable_writer _writer;
    public:
        explicit compacting_sstable_writer_test(const schema_ptr& s, shared_sstable& sst, sstables_manager& manager)
            : _sst(sst),
              _writer(sst->get_writer(*s, 1, manager.configure_writer("test"), encoding_stats{})) {}

        void consume_new_partition(const dht::decorated_key& dk) { _writer.consume_new_partition(dk); }
        void consume(tombstone t) { _writer.consume(t); }
        stop_iteration consume(static_row&& sr, tombstone, bool) { return _writer.consume(std::move(sr)); }
        stop_iteration consume(clustering_row&& cr, row_tombstone tomb, bool) { return _writer.consume(std::move(cr)); }
        stop_iteration consume(range_tombstone_change&& rtc) { return _writer.consume(std::move(rtc)); }

        stop_iteration consume_end_of_partition() { return _writer.consume_end_of_partition(); }
        void consume_end_of_stream() { _writer.consume_end_of_stream(); _sst->open_data().get(); }
    };

    std::optional<gc_clock::time_point> gc_before;
    auto max_purgeable_ts = api::max_timestamp;
    auto is_tombstone_purgeable = [&gc_before, max_purgeable_ts](const tombstone& t) {
        bool can_gc = t.deletion_time < *gc_before;
        return t && can_gc && t.timestamp < max_purgeable_ts;
    };

    auto compact = [&] (std::vector<shared_sstable> all) -> std::pair<shared_sstable, shared_sstable> {
        auto max_purgeable_func = [max_purgeable_ts] (const dht::decorated_key& dk, is_shadowable) -> max_purgeable {
            return max_purgeable(max_purgeable_ts);
        };

        auto non_purged = env.make_sstable(s);
        auto purged_only = env.make_sstable(s);

        auto cr = compacting_sstable_writer_test(s, non_purged, env.manager());
        auto purged_cr = compacting_sstable_writer_test(s, purged_only, env.manager());

        auto gc_now = gc_clock::now();
        gc_before = gc_now - s->gc_grace_seconds();

        auto cfc = compact_for_compaction<compacting_sstable_writer_test, compacting_sstable_writer_test>(
                *s, gc_now, max_purgeable_func, tombstone_gc_state::for_tests(), std::move(cr), std::move(purged_cr));

        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, s->compaction_strategy_options());
        auto compacting = make_lw_shared<sstables::sstable_set>(env.make_sstable_set(cs, s));
        for (auto&& sst : all) {
            compacting->insert(std::move(sst));
        }
        auto r = compacting->make_range_sstable_reader(s,
            env.make_reader_permit(),
            query::full_partition_range,
            s->full_slice(),
            nullptr,
            ::streamed_mutation::forwarding::no,
            ::mutation_reader::forwarding::no);

        auto close_r = deferred_close(r);
        r.consume_in_thread(std::move(cfc));

        return {std::move(non_purged), std::move(purged_only)};
    };

    auto next_timestamp = [] {
        static thread_local api::timestamp_type next = 1;
        return next++;
    };

    auto make_insert = [&] (partition_key key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), next_timestamp());
        return m;
    };

    auto make_delete = [&] (partition_key key) -> std::pair<mutation, tombstone> {
        mutation m(s, key);
        tombstone tomb(next_timestamp(), gc_clock::now());
        m.partition().apply(tomb);
        return {m, tomb};
    };

    auto alpha = partition_key::from_exploded(*s, {to_bytes("alpha")});
    auto beta = partition_key::from_exploded(*s, {to_bytes("beta")});

    auto ttl = 5;

    auto assert_that_produces_purged_tombstone = [&] (auto& sst, partition_key& key, tombstone tomb) {
        auto reader = make_lw_shared<mutation_reader>(sstable_reader(sst, s, env.make_reader_permit()));
        read_mutation_from_mutation_reader(*reader).then([reader, s, &key, is_tombstone_purgeable, &tomb] (mutation_opt m) {
            BOOST_REQUIRE(m);
            BOOST_REQUIRE(m->key().equal(*s, key));
            auto rows = m->partition().clustered_rows();
            BOOST_REQUIRE_EQUAL(rows.calculate_size(), 0);
            BOOST_REQUIRE(is_tombstone_purgeable(m->partition().partition_tombstone()));
            BOOST_REQUIRE(m->partition().partition_tombstone() == tomb);
            return (*reader)();
        }).then([reader, s] (mutation_fragment_v2_opt m) {
            BOOST_REQUIRE(!m);
        }).finally([reader] {
            return reader->close();
        }).get();
    };

    // gc'ed tombstone for alpha will go to gc-only consumer, whereas live data goes to regular consumer.
    {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_insert(beta);
        auto [mut3, mut3_tombstone] = make_delete(alpha);

        std::vector<shared_sstable> sstables = {
            make_sstable_containing(env.make_sstable(s), {mut1, mut2}).get(),
            make_sstable_containing(env.make_sstable(s), {mut3}).get()
        };

        forward_jump_clocks(std::chrono::seconds(ttl));

        auto [non_purged, purged_only] = compact(std::move(sstables));

        assert_that(sstable_reader(non_purged, s, env.make_reader_permit()))
                .produces(mut2)
                .produces_end_of_stream();

        assert_that_produces_purged_tombstone(purged_only, alpha, mut3_tombstone);
    }
}

SEASTAR_TEST_CASE(purged_tombstone_consumer_sstable_test) {
    return test_env::do_with_async([](test_env& env) { purged_tombstone_consumer_sstable_fn(env); });
}

SEASTAR_TEST_CASE(purged_tombstone_consumer_sstable_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { purged_tombstone_consumer_sstable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(purged_tombstone_consumer_sstable_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { purged_tombstone_consumer_sstable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

/*  Make sure data is not resurrected.
    sstable 1 with key A and key B and key C
    sstable 2 with expired (GC'able) tombstone for key A

    use max_sstable_size = 1;

    so key A and expired tombstone for key A are compacted away.
    key B is written into a new sstable, and sstable 2 is removed.

    Need to stop compaction at this point!!!

    Result: sstable 1 is alive in the table, whereas sstable 2 is gone.

    if key A can be read from table, data was resurrected.
 */

void incremental_compaction_data_resurrection_fn(test_env& env) {
    // In a column family with gc_grace_seconds set to 0, check that a tombstone
    // is purged after compaction.
    auto builder = schema_builder(this_smp_shard_count(), "tests", "incremental_compaction_data_resurrection_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto next_timestamp = [] {
        static thread_local api::timestamp_type next = 1;
        return next++;
    };

    auto make_insert = [&] (const dht::decorated_key& key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), next_timestamp());
        return m;
    };

    auto deletion_time = gc_clock::now();
    auto make_delete = [&] (const dht::decorated_key& key) {
        mutation m(s, key);
        tombstone tomb(next_timestamp(), deletion_time);
        m.partition().apply(tomb);
        return m;
    };

    const auto keys = tests::generate_partition_keys(4, s);
    const auto& alpha = keys[0];
    const auto& beta = keys[1];
    const auto& gamma = keys[2];
    const auto& zetta = keys[3];

    auto ttl = 5;

    auto mut1 = make_insert(alpha);
    auto mut2 = make_insert(beta);
    auto mut3 = make_insert(gamma);
    auto mut4 = make_insert(zetta);
    auto mut1_deletion = make_delete(alpha);

    auto non_expired_sst = make_sstable_containing(sst_gen, {mut1, mut2, mut3}).get();
    auto non_expired_sst_2 = make_sstable_containing(sst_gen, {mut4}).get();
    auto expired_sst = make_sstable_containing(sst_gen, {mut1_deletion}).get();

    std::vector<shared_sstable> sstables = {
            non_expired_sst,
            non_expired_sst_2,
            expired_sst,
    };

    // make mut1_deletion gc'able.
    forward_jump_clocks(std::chrono::seconds(ttl));

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();
    cf->set_compaction_strategy(compaction::compaction_strategy_type::null);

    // since we use compacting_reader expired tombstones shouldn't be read from sstables
    // so we just check there are no live (resurrected for this test) rows in partition
    auto is_partition_dead = [&s, &cf, &env] (const dht::decorated_key& key) {
        replica::column_family::const_mutation_partition_ptr mp = cf->find_partition(s, env.make_reader_permit(), key).get();
        return mp && mp->live_row_count(*s, gc_clock::time_point::max()) == 0;
    };

    cf->add_sstable_and_update_cache(non_expired_sst).get();
    BOOST_REQUIRE(!is_partition_dead(alpha));
    cf->add_sstable_and_update_cache(expired_sst).get();
    BOOST_REQUIRE(is_partition_dead(alpha));

    auto replacer = [&] (compaction::compaction_completion_desc desc) {
        auto old_sstables = std::move(desc.old_sstables);
        auto new_sstables = std::move(desc.new_sstables);
        // expired_sst is exhausted, and a new sstable is written with mut 2.
        // The expired tombstone is routed to a GC-only sstable.
        BOOST_REQUIRE_EQUAL(old_sstables.size(), 1);
        BOOST_REQUIRE(old_sstables.front() == expired_sst);
        BOOST_REQUIRE_EQUAL(new_sstables.size(), 1);
        BOOST_REQUIRE_EQUAL(desc.new_gc_sstables.size(), 1);
        assert_that(sstable_reader(new_sstables.front(), s, env.make_reader_permit()))
            .produces(mut2)
            .produces_end_of_stream();
        new_sstables.insert(new_sstables.end(), desc.new_gc_sstables.begin(), desc.new_gc_sstables.end());
        column_family_test(cf).rebuild_sstable_list(cf.as_compaction_group_view(), new_sstables, old_sstables).get();
        // force compaction failure after sstable containing expired tombstone is removed from set.
        throw std::runtime_error("forcing compaction failure on early replacement");
    };

    // make ssts belong to same run for compaction to enable incremental approach.
    // That needs to happen after fragments were inserted into sstable_set, as they'll placed into different runs due to detected overlapping.
    auto run_id = sstables::run_id::create_random_id();
    sstables::test(non_expired_sst).set_run_identifier(run_id);
    sstables::test(non_expired_sst_2).set_run_identifier(run_id);

    bool swallowed = false;
    try {
        // The goal is to have one sstable generated for each mutation to trigger the issue.
        auto max_sstable_size = 0;
        auto result = compact_sstables(env, compaction::compaction_descriptor(sstables, 0, max_sstable_size), cf, sst_gen, replacer).get().new_sstables;
        BOOST_REQUIRE_EQUAL(2, result.size());
    } catch (...) {
        // swallow exception
        swallowed = true;
    }
    BOOST_REQUIRE(swallowed);
    // check there's no data resurrection
    BOOST_REQUIRE(is_partition_dead(alpha));
}

SEASTAR_TEST_CASE(incremental_compaction_data_resurrection_test) {
    return test_env::do_with_async([](test_env& env) { incremental_compaction_data_resurrection_fn(env); });
}

SEASTAR_TEST_CASE(incremental_compaction_data_resurrection_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { incremental_compaction_data_resurrection_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(incremental_compaction_data_resurrection_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { incremental_compaction_data_resurrection_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void twcs_major_compaction_fn(test_env& env) {
    // Tests that two mutations that were written a month apart are compacted
    // to two different SSTables, whereas two mutations that were written 1ms apart
    // are compacted to the same SSTable.
    // In a column family with gc_grace_seconds set to 0, check that a tombstone
    // is purged after compaction.
    auto builder = schema_builder(this_smp_shard_count(), "tests", "twcs_major")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto next_timestamp = [] (auto step) {
        using namespace std::chrono;
        return (api::timestamp_clock::now().time_since_epoch() - duration_cast<microseconds>(step)).count();
    };

    auto make_insert = [&] (api::timestamp_clock::duration step) {
        static thread_local int32_t value = 1;

        auto key = tests::generate_partition_key(s);

        mutation m(s, key);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_timestamp(step));
        return m;
    };


    // Two mutations, one of them 30 days ago. Should be split when
    // compacting
    auto mut1 = make_insert(0ms);
    auto mut2 = make_insert(720h);

    // Two mutations, close together. Should end up in the same SSTable
    auto mut3 = make_insert(0ms);
    auto mut4 = make_insert(1ms);

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();
    cf->set_compaction_strategy(compaction::compaction_strategy_type::time_window);

    auto original_together = make_sstable_containing(sst_gen, {mut3, mut4}).get();

    auto ret = compact_sstables(env, compaction::compaction_descriptor({original_together}), cf, sst_gen, replacer_fn_no_op()).get();
    BOOST_REQUIRE(ret.new_sstables.size() == 1);

    auto original_apart = make_sstable_containing(sst_gen, {mut1, mut2}).get();
    ret = compact_sstables(env, compaction::compaction_descriptor({original_apart}), cf, sst_gen, replacer_fn_no_op()).get();
    BOOST_REQUIRE(ret.new_sstables.size() == 2);
}

SEASTAR_TEST_CASE(twcs_major_compaction_test) {
    return test_env::do_with_async([](test_env& env) { twcs_major_compaction_fn(env); });
}

SEASTAR_TEST_CASE(twcs_major_compaction_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { twcs_major_compaction_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(twcs_major_compaction_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { twcs_major_compaction_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void autocompaction_control_fn(test_env& env) {
    auto s = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family)
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type)
            .build();

    auto cf = env.make_table_for_tests(s);
    auto& cm = cf->get_compaction_manager();
    auto close_cf = deferred_stop(cf);
    cf->set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);

    // no compactions done yet
    auto& ss = cm.get_stats();
    BOOST_REQUIRE(cm.get_stats().pending_tasks == 0 && cm.get_stats().active_tasks == 0 && ss.completed_tasks == 0);
    // auto compaction is enabled by default
    BOOST_REQUIRE(!cf->is_auto_compaction_disabled_by_user());
    // disable auto compaction by user
    cf->disable_auto_compaction().get();
    // check it is disabled
    BOOST_REQUIRE(cf->is_auto_compaction_disabled_by_user());

    auto make_insert = [&] (const dht::decorated_key& key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), 1 /* ts */);
        return m;
    };
    auto min_threshold = cf->schema()->min_compaction_threshold();
    const auto keys = tests::generate_partition_keys(1, s);
    for (auto i = 0; i < 2 * min_threshold; ++i) {
        auto mut = make_insert(keys[0]);
        auto sst = make_sstable_containing(env.make_sstable(s), {mut}).get();
        cf->add_sstable_and_update_cache(sst).wait();
    }

    // check compaction manager does not receive background compaction submissions
    cf->start();
    auto stop_cf = deferred_stop(*cf);
    cf->trigger_compaction();
    cm.submit(cf.as_compaction_group_view());
    BOOST_REQUIRE(cm.get_stats().pending_tasks == 0 && cm.get_stats().active_tasks == 0 && ss.completed_tasks == 0);
    // enable auto compaction
    cf->enable_auto_compaction();
    // check enabled
    BOOST_REQUIRE(!cf->is_auto_compaction_disabled_by_user());
    // trigger background compaction
    cf->trigger_compaction();
    // wait until compaction finished
    do_until([&ss] { return ss.completed_tasks > 0 && ss.pending_tasks == 0; }, [] {
        return sleep(std::chrono::milliseconds(1));
    }).wait();
    // test no more running compactions
    BOOST_REQUIRE(ss.active_tasks == 0);
    // test compaction successfully finished
    BOOST_REQUIRE(ss.errors == 0);
    BOOST_REQUIRE(ss.completed_tasks == 1);
}

SEASTAR_TEST_CASE(autocompaction_control_test) {
    return test_env::do_with_async([](test_env& env) { autocompaction_control_fn(env); });
}

SEASTAR_TEST_CASE(autocompaction_control_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { autocompaction_control_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(autocompaction_control_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { autocompaction_control_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

//
// Test that https://github.com/scylladb/scylla/issues/6472 is gone
//

void test_bug_6472_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "test_bug_6472")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    std::map<sstring, sstring> opts = {
        { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
        { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
    };
    builder.set_compaction_strategy_options(std::move(opts));
    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto next_timestamp = [] (auto step) {
        using namespace std::chrono;
        return (gc_clock::now().time_since_epoch() - duration_cast<microseconds>(step)).count();
    };

    auto key = tests::generate_partition_key(s);

    auto make_expiring_cell = [&] (std::chrono::hours step) {
        static thread_local int32_t value = 1;

        mutation m(s, key);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_timestamp(step), gc_clock::duration(step + 5s));
        return m;
    };

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();

    // Make 100 expiring cells which belong to different time windows
    utils::chunked_vector<mutation> muts;
    muts.reserve(101);
    for (auto i = 1; i < 101; i++) {
        muts.push_back(make_expiring_cell(std::chrono::hours(i)));
    }
    muts.push_back(make_expiring_cell(std::chrono::hours(110)));

    //
    // Reproduce issue 6472 by making an input set which causes both interposer and GC writer to be enabled
    //
    std::vector<shared_sstable> sstables_spanning_many_windows = {
        make_sstable_containing(sst_gen, muts).get(),
        make_sstable_containing(sst_gen, muts).get(),
    };
    sstables::run_id run_id = sstables::run_id::create_random_id();
    for (auto& sst : sstables_spanning_many_windows) {
        sstables::test(sst).set_run_identifier(run_id);
    }

    // Make sure everything we wanted expired is expired by now.
    forward_jump_clocks(std::chrono::hours(101));

    auto ret = compact_sstables(env, compaction::compaction_descriptor(sstables_spanning_many_windows), cf, sst_gen, replacer_fn_no_op()).get();
    BOOST_REQUIRE(ret.new_sstables.size() == 1);
}

SEASTAR_TEST_CASE(test_bug_6472) {
    return test_env::do_with_async([](test_env& env) { test_bug_6472_fn(env); });
}

SEASTAR_TEST_CASE(test_bug_6472_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_bug_6472_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_bug_6472_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_bug_6472_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void sstable_needs_cleanup_fn(test_env& env) {
    auto s = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family).with_column("p1", utf8_type, column_kind::partition_key).build();
    const auto keys = tests::generate_partition_keys(10, s);

    auto sst_gen = [&env, s] (const dht::decorated_key& first, const dht::decorated_key& last) mutable {
        return sstable_for_overlapping_test(env, s, first.key(), last.key());
    };
    auto token_range = [&] (size_t first, size_t last) -> dht::token_range {
        return dht::token_range::make(keys[first].token(), keys[last].token());
    };

    {
        auto local_ranges = { token_range(0, 9) };
        auto sst = sst_gen(keys[0], keys[9]);
        BOOST_REQUIRE(!compaction::needs_cleanup(sst, local_ranges));
    }

    {
        auto local_ranges = { token_range(0, 1), token_range(3, 4), token_range(5, 6) };

        auto sst = sst_gen(keys[0], keys[1]);
        BOOST_REQUIRE(!compaction::needs_cleanup(sst, local_ranges));

        auto sst2 = sst_gen(keys[2], keys[2]);
        BOOST_REQUIRE(compaction::needs_cleanup(sst2, local_ranges));

        auto sst3 = sst_gen(keys[0], keys[6]);
        BOOST_REQUIRE(compaction::needs_cleanup(sst3, local_ranges));

        auto sst5 = sst_gen(keys[7], keys[7]);
        BOOST_REQUIRE(compaction::needs_cleanup(sst5, local_ranges));
    }
}

SEASTAR_TEST_CASE(sstable_needs_cleanup_test) {
    return test_env::do_with_async([](test_env& env) { sstable_needs_cleanup_fn(env); });
}

SEASTAR_TEST_CASE(sstable_needs_cleanup_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { sstable_needs_cleanup_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(sstable_needs_cleanup_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { sstable_needs_cleanup_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void test_twcs_partition_estimate_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "test_bug_6472")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    std::map<sstring, sstring> opts = {
        { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
        { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
    };
    builder.set_compaction_strategy_options(std::move(opts));
    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    const auto rows_per_partition = 200;

    auto sst_gen = env.make_sst_factory(s);

    auto next_timestamp = [] (int sstable_idx, int ck_idx) {
        using namespace std::chrono;
        auto window = hours(sstable_idx * rows_per_partition + ck_idx);
        return (gc_clock::now().time_since_epoch() - duration_cast<microseconds>(window)).count();
    };

    auto keys = tests::generate_partition_keys(4, s);

    auto make_sstable = [&] (int sstable_idx) -> future<shared_sstable> {
        static thread_local int32_t value = 1;

        auto key = keys[sstable_idx];

        mutation m(s, key);
        for (auto ck = 0; ck < rows_per_partition; ++ck) {
            auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
            m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_timestamp(sstable_idx, ck));
        }
        co_return co_await make_sstable_containing(sst_gen, {m});
    };

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();

    auto ceil_div = [] (int dividend, int divisor) { return (dividend + divisor - 1) / divisor; };

    auto estimation_test = [ceil_div] (schema_ptr s, uint64_t window_count) {
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, s->compaction_strategy_options());
        mutation_source_metadata ms_metadata{};
        const int partitions = 100;
        BOOST_REQUIRE_EQUAL(cs.adjust_partition_estimate(ms_metadata, partitions, s),
                            ceil_div(partitions, window_count));
    };
    {
        static constexpr int window_count = 20;
        builder.set_default_time_to_live(std::chrono::duration_cast<std::chrono::seconds>(std::chrono::hours(window_count)));
        auto s = builder.build();
        estimation_test(s, window_count);
    }

    {
        builder.set_default_time_to_live(0s);
        auto s = builder.build();
        estimation_test(s, compaction::time_window_compaction_strategy::max_data_segregation_window_count);
    }

    std::vector<shared_sstable> sstables_spanning_many_windows(4);
    parallel_for_each(std::views::iota(0, 4), [&](int i) -> future<> {
        sstables_spanning_many_windows[i] = co_await make_sstable(i);
    }).get();

    auto ret = compact_sstables(env, compaction::compaction_descriptor(sstables_spanning_many_windows), cf, sst_gen, replacer_fn_no_op()).get();
    // The real test here is that we don't SCYLLA_ASSERT() in
    // sstables::prepare_summary() with the compact_sstables() call above,
    // this is only here as a sanity check.
    BOOST_REQUIRE_EQUAL(ret.new_sstables.size(), std::min(sstables_spanning_many_windows.size() * rows_per_partition,
                compaction::time_window_compaction_strategy::max_data_segregation_window_count));
}

SEASTAR_TEST_CASE(test_twcs_partition_estimate) {
    return test_env::do_with_async([](test_env& env) { test_twcs_partition_estimate_fn(env); });
}

SEASTAR_TEST_CASE(test_twcs_partition_estimate_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_twcs_partition_estimate_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_twcs_partition_estimate_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_twcs_partition_estimate_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

static compaction::compaction_descriptor get_reshaping_job(compaction::compaction_strategy& cs, const std::vector<shared_sstable>& input,
                                               const schema_ptr& s, compaction::reshape_mode mode, uint64_t free_storage_space = std::numeric_limits<uint64_t>::max()) {
    compaction::reshape_config cfg {
        .mode = mode,
        .free_storage_space = free_storage_space,
    };
    return cs.get_reshaping_job(input, s, cfg);
}

void stcs_reshape_fn(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    std::vector<shared_sstable> sstables;
    sstables.reserve(s->max_compaction_threshold());
    const auto keys = tests::generate_partition_keys(s->max_compaction_threshold() + 2, s);
    for (auto gen = 1; gen <= s->max_compaction_threshold(); gen++) {
        auto sst = env.make_sstable(s);
        sstables::test(sst).set_data_file_size(1);
        sstables::test(sst).set_values(keys[gen - 1].key(), keys[gen + 1].key(), stats_metadata{});
        sstables.push_back(std::move(sst));
    }

    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered,
                                                s->compaction_strategy_options());

    BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size());
    BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::relaxed).sstables.size());
}

SEASTAR_TEST_CASE(stcs_reshape_test) {
    return test_env::do_with_async([](test_env& env) { stcs_reshape_fn(env); });
}

SEASTAR_TEST_CASE(stcs_reshape_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { stcs_reshape_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(stcs_reshape_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { stcs_reshape_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void lcs_reshape_fn(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    const auto keys = tests::generate_partition_keys(256, s);
    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::leveled,
                                                 s->compaction_strategy_options());

    // non overlapping
    {
        std::vector <shared_sstable> sstables;
        for (auto i = 0; i < 256; i++) {
            auto sst = env.make_sstable(s);
            auto key = keys[i].key();
            sstables::test(sst).set_values_for_leveled_strategy(1 /* size */, 0 /* level */, 0 /* max ts */, key, key);
            sstables.push_back(std::move(sst));
        }

        BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size() == 256);
    }
    // all overlapping
    {
        std::vector <shared_sstable> sstables;
        for (auto i = 0; i < 256; i++) {
            auto sst = env.make_sstable(s);
            auto key = keys[0].key();
            sstables::test(sst).set_values_for_leveled_strategy(1 /* size */, 0 /* level */, 0 /* max ts */, key, key);
            sstables.push_back(std::move(sst));
        }

        BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size() == uint64_t(s->max_compaction_threshold()));
    }
    // single sstable
    {
        auto sst = env.make_sstable(s);
        auto key = keys[0].key();
        sstables::test(sst).set_values_for_leveled_strategy(1 /* size */, 0 /* level */, 0 /* max ts */, key, key);

        BOOST_REQUIRE(get_reshaping_job(cs, { sst }, s, compaction::reshape_mode::strict).sstables.size() == 0);
    }
}

// When level 0 holds a run of many fragments, which ICS doesn't reshape, the higher levels
// must still be checked for overlapping sstables.
SEASTAR_TEST_CASE(lcs_reshape_checks_higher_levels_past_l0_run_test) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        const unsigned l0_fragments = s->min_compaction_threshold() + 1;
        const auto keys = tests::generate_partition_keys(l0_fragments, s);
        auto run_identifier = sstables::run_id::create_random_id();
        std::vector<shared_sstable> sstables;
        for (auto& key : keys) {
            auto sst = sstable_for_overlapping_test(env, s, key.key(), key.key(), 0);
            sstables::test(sst).set_run_identifier(run_identifier);
            sstables.push_back(std::move(sst));
        }
        // Two overlapping sstables in level 1.
        std::vector<shared_sstable> l1 = {
            sstable_for_overlapping_test(env, s, keys[0].key(), keys[2].key(), 1),
            sstable_for_overlapping_test(env, s, keys[1].key(), keys[3].key(), 1),
        };
        sstables.insert(sstables.end(), l1.begin(), l1.end());

        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::leveled, {});
        auto job = get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict);
        BOOST_REQUIRE_EQUAL(job.level, 1);
        BOOST_REQUIRE(std::ranges::is_permutation(job.sstables, l1));
    });
}

SEASTAR_TEST_CASE(lcs_reshape_test) {
    return test_env::do_with_async([](test_env& env) { lcs_reshape_fn(env); });
}

SEASTAR_TEST_CASE(lcs_reshape_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { lcs_reshape_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(lcs_reshape_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { lcs_reshape_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

future<> test_twcs_interposer_on_memtable_flush(bool split_during_flush, test_env_config cfg = {}) {
    return test_env::do_with_async([split_during_flush] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "test_twcs_interposer_on_flush")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", int32_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
        std::map<sstring, sstring> opts = {
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
        };
        builder.set_compaction_strategy_options(std::move(opts));
        auto s = builder.build();

        auto next_timestamp = [] (auto step) {
            using namespace std::chrono;
            return (gc_clock::now().time_since_epoch() - duration_cast<microseconds>(step)).count();
        };
        auto key = tests::generate_partition_key(s);

        auto make_row = [&] (std::chrono::hours step) {
            static thread_local int32_t value = 1;

            mutation m(s, key);
            auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
            m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_timestamp(step));
            return m;
        };

        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        cf->start();

        size_t target_windows_span = (split_during_flush) ? 10 : 1;
        constexpr size_t rows_per_window = 10;

        for (unsigned i = 1; i <= target_windows_span; i++) {
            for (unsigned j = 0; j < rows_per_window; j++) {
                cf->apply(make_row(std::chrono::hours(i)));
            }
        }
        cf->flush().get();

        auto expected_ssts = (split_during_flush) ? target_windows_span : 1;
        testlog.info("split_during_flush={}, actual={}, expected={}", split_during_flush, cf->get_sstables()->size(), expected_ssts);
        assert_table_sstable_count(cf, expected_ssts);
  }, std::move(cfg));
}

SEASTAR_TEST_CASE(test_twcs_interposer_on_memtable_flush_split) {
    return test_twcs_interposer_on_memtable_flush(true);
}

SEASTAR_TEST_CASE(test_twcs_interposer_on_memtable_flush_split_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_twcs_interposer_on_memtable_flush(true, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_twcs_interposer_on_memtable_flush_split_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_twcs_interposer_on_memtable_flush(true, test_env_config{.storage = make_test_object_storage_options("GS")});
}

SEASTAR_TEST_CASE(test_twcs_interposer_on_memtable_flush_no_split) {
    return test_twcs_interposer_on_memtable_flush(false);
}

SEASTAR_TEST_CASE(test_twcs_interposer_on_memtable_flush_no_split_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_twcs_interposer_on_memtable_flush(false, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_twcs_interposer_on_memtable_flush_no_split_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_twcs_interposer_on_memtable_flush(false, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void test_twcs_compaction_across_buckets_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "test_twcs_compaction_across_buckets")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    std::map<sstring, sstring> opts = {
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
    };
    builder.set_compaction_strategy_options(std::move(opts));
    auto s = builder.build();

    auto next_timestamp = [] (std::chrono::hours step = std::chrono::hours(0)) {
        return (gc_clock::now().time_since_epoch() - std::chrono::duration_cast<std::chrono::microseconds>(step)).count();
    };

    auto sst_gen = env.make_sst_factory(s);
    auto pkey = tests::generate_partition_key(s);

    auto make_row = [&] (std::chrono::hours step) {
        static thread_local int32_t value = 1;
        mutation m(s, pkey);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_timestamp(step));
        return m;
    };

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);

    constexpr unsigned windows = 10;

    std::vector<shared_sstable> sstables_spanning_many_windows;
    sstables_spanning_many_windows.reserve(windows + 1);

    for (unsigned w = 0; w < windows; w++) {
        sstables_spanning_many_windows.push_back(make_sstable_containing(sst_gen, {make_row(std::chrono::hours((w + 1) * 2))}).get());
    }
    auto deletion_mut = [&] () {
        mutation m(s, pkey);
        tombstone tomb(next_timestamp(), gc_clock::now());
        m.partition().apply(tomb);
        return m;
    }();
    sstables_spanning_many_windows.push_back(make_sstable_containing(sst_gen, {deletion_mut}).get());

    auto ret = compact_sstables(env, compaction::compaction_descriptor(std::move(sstables_spanning_many_windows)), cf, sst_gen, replacer_fn_no_op(), can_purge_tombstones::no).get();

    BOOST_REQUIRE(ret.new_sstables.size() == 1);
    assert_that(sstable_reader(ret.new_sstables[0], s, env.make_reader_permit()))
        .produces(deletion_mut)
        .produces_end_of_stream();
}

SEASTAR_TEST_CASE(test_twcs_compaction_across_buckets) {
    return test_env::do_with_async([](test_env& env) { test_twcs_compaction_across_buckets_fn(env); });
}

// A TWCS compaction whose output fills an output sstable must continue writing
// the rest of its input into further sstables, and not stop and lose it.
// TWCS limits the output sstable size of a compaction within a single window
// (to sstable_size_in_mb), and such a compaction, without the garbage-collected
// sstable writer, passes its output writer directly to the reader. That writer
// used to stop the read as soon as the first output sstable was full, so the
// compaction completed with one output sstable and the rest of its input was
// lost. Reproduces SCYLLADB-6641.
SEASTAR_TEST_CASE(test_twcs_single_window_compaction_writes_all_input) {
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "test_twcs_single_window_compaction_writes_all_input")
                .with_column("pk", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type)
                // The bug isn't specific to uncompressed tables: it also loses
                // data with compression. We disable compression only to keep the
                // test's data small: the output sstable size is checked on the
                // size of the data file, which in a compressed sstable grows only
                // when a whole compressed chunk is written. With compression, this
                // test's few tiny partitions would never fill even one chunk, so
                // the size limit would never be reached and the test would need
                // much more data to fail.
                .set_compressor_params(compression_parameters::no_compression());
        builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
        builder.set_compaction_strategy_options({
                { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
                { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
        });
        auto s = builder.build();
        auto sst_gen = env.make_sst_factory(s);
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);

        // All the data has one timestamp, so it is all in one window.
        const auto ts = api::new_timestamp();
        constexpr unsigned n_sstables = 4;
        constexpr unsigned partitions_per_sstable = 10;
        auto keys = tests::generate_partition_keys(n_sstables * partitions_per_sstable, s);
        std::vector<shared_sstable> ssts;
        for (unsigned i = 0; i < n_sstables; i++) {
            utils::chunked_vector<mutation> muts;
            for (unsigned j = 0; j < partitions_per_sstable; j++) {
                mutation m(s, keys[i * partitions_per_sstable + j]);
                m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(i)), ts);
                muts.push_back(std::move(m));
            }
            ssts.push_back(make_sstable_containing(sst_gen, std::move(muts)).get());
        }

        // An output sstable size of one byte fills each output sstable with
        // its first partition.
        compaction::compaction_descriptor desc(std::move(ssts), compaction::compaction_descriptor::default_level, 1);
        auto ret = compact_sstables(env, std::move(desc), cf, sst_gen, replacer_fn_no_op(), can_purge_tombstones::no).get();

        // Check that every partition of the input was written to the output.
        std::set<dht::decorated_key, dht::decorated_key::less_comparator> written{dht::decorated_key::less_comparator(s)};
        for (auto& sst : ret.new_sstables) {
            auto reader = sstable_reader(sst, s, env.make_reader_permit());
            auto close_reader = deferred_close(reader);
            while (auto mfopt = read_mutation_from_mutation_reader(reader).get()) {
                written.insert(mfopt->decorated_key());
            }
        }
        BOOST_REQUIRE_EQUAL(written.size(), keys.size());
    });
}

SEASTAR_TEST_CASE(test_twcs_compaction_across_buckets_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_twcs_compaction_across_buckets_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_twcs_compaction_across_buckets_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_twcs_compaction_across_buckets_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void test_offstrategy_sstable_compaction_fn(test_env& env) {
    auto tmpdirs = std::vector<decltype(tmpdir())>();
    for (const auto version : writable_sstable_versions) {
        tmpdirs.push_back(tmpdir());
        auto& tmp = tmpdirs.back();
        simple_schema ss;
        auto s = ss.schema();

        auto pk = tests::generate_partition_key(s);
        auto mut = mutation(s, pk);
        ss.add_row(mut, ss.make_ckey(0), "val");

        auto cf = env.make_table_for_tests(s, tmp.path().string());
        auto close_cf = deferred_stop(cf);
        auto sst_gen = [&] () mutable {
            return env.make_sstable(cf->schema(), version);
        };

        cf->start();

        auto threshold = cf->schema()->max_compaction_threshold();
        std::vector<sstables::shared_sstable> ssts(threshold);
        parallel_for_each(std::views::iota(0, threshold), [&](int i) -> future<> {
            ssts[i] = co_await make_sstable_containing(sst_gen, {mut});
        }).get();
        for (auto& sst : ssts) {
            cf->add_sstable_and_update_cache(std::move(sst), sstables::offstrategy::yes).get();
        }
        BOOST_REQUIRE(cf->perform_offstrategy_compaction(tasks::make_empty_task_info()).get());
    }
}

SEASTAR_TEST_CASE(test_offstrategy_sstable_compaction) {
    return test_env::do_with_async([](test_env& env) { test_offstrategy_sstable_compaction_fn(env); });
}

SEASTAR_TEST_CASE(test_offstrategy_sstable_compaction_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_offstrategy_sstable_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_offstrategy_sstable_compaction_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_offstrategy_sstable_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void twcs_reshape_with_disjoint_set_fn(test_env& env, unsigned disjoint_sstable_count = 256) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "twcs_reshape_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", ::timestamp_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    std::map <sstring, sstring> opts = {
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS"},
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "8"},
            {"min_sstable_size", "1"},
    };
    builder.set_compaction_strategy_options(std::move(opts));
    size_t min_threshold = tests::random::get_int(4, 8);
    builder.set_min_compaction_threshold(min_threshold);
    auto s = builder.build();
    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, s->compaction_strategy_options());

    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> distrib(1, 3600*24);

    using namespace std::chrono;

    // Make it easier to reproduce timing-based issues by running this test multiple times.
    auto offset_duration = duration_cast<microseconds>(minutes(distrib(gen)));

    auto now = gc_clock::now().time_since_epoch() + offset_duration;
    // The twcs is configured with 8-hours time window. If the starting time
    // is not aligned with that then some buckets may get less than this
    // number of sstables in and potentially hit the minimal threshold of
    // 4 sstables. Align the starting time not to make this happen.
    auto now_in_minutes = duration_cast<minutes>(now);
    constexpr auto window_size_in_minutes = 8 * 60;
    forward_jump_clocks(minutes(window_size_in_minutes - now_in_minutes.count() % window_size_in_minutes));
    now = gc_clock::now().time_since_epoch() + offset_duration;
    SCYLLA_ASSERT(std::chrono::duration_cast<minutes>(now).count() % window_size_in_minutes == 0);

    auto next_timestamp = [now](auto step) {
        return (now + duration_cast<seconds>(step)).count();
    };

    const auto keys = tests::generate_partition_keys(disjoint_sstable_count, s);

    auto make_row = [&](unsigned token_idx, auto step) {
        static thread_local int32_t value = 1;
        auto key = keys[token_idx];

        mutation m(s, key);
        auto next_ts = next_timestamp(step);
        auto c_key = clustering_key::from_exploded(*s, {::timestamp_type->decompose(next_ts)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value++)), next_ts);
        return m;
    };

    auto sst_gen = env.make_sst_factory(s);

    {
        // create set of disjoint ssts that belong to the same time window and expect that twcs reshape allows them all to be compacted at once

        std::vector<sstables::shared_sstable> sstables(disjoint_sstable_count);
        parallel_for_each(std::views::iota(0u, disjoint_sstable_count), [&](unsigned i) -> future<> {
            sstables[i] = co_await make_sstable_containing(sst_gen, {make_row(i, std::chrono::hours(1))});
        }).get();

        BOOST_REQUIRE_EQUAL(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size(), disjoint_sstable_count);
    }

    {
        // create set of disjoint ssts that belong to different windows and expect that twcs reshape allows them all to be compacted at once

        std::vector<sstables::shared_sstable> sstables(disjoint_sstable_count);
        parallel_for_each(std::views::iota(0u, disjoint_sstable_count), [&](unsigned i) -> future<> {
            sstables[i] = co_await make_sstable_containing(sst_gen, {make_row(i, std::chrono::hours(i))});
        }).get();

        auto reshaping_count = get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size();
        BOOST_REQUIRE_GE(reshaping_count, disjoint_sstable_count - min_threshold + 1);
        BOOST_REQUIRE_LE(reshaping_count, disjoint_sstable_count);
    }

    {
        // create set of disjoint ssts that belong to different windows with none over the threshold and expect that twcs reshape selects none of them

        std::vector<sstables::shared_sstable> sstables(disjoint_sstable_count);
        parallel_for_each(std::views::iota(0u, disjoint_sstable_count / 2), [&](unsigned pair_idx) -> future<> {
            unsigned i = pair_idx * 2;
            sstables[i] = co_await make_sstable_containing(sst_gen, {make_row(i, std::chrono::hours(24*i))});
            sstables[i+1] = co_await make_sstable_containing(sst_gen, {make_row(i+1, std::chrono::hours(24*(i+1) + 1))});
        }).get();

        BOOST_REQUIRE_EQUAL(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size(), 0);
    }

    {
        // create set of overlapping ssts that belong to the same time window and expect that twcs reshape allows only 32 to be compacted at once

        std::vector<sstables::shared_sstable> sstables(disjoint_sstable_count);
        parallel_for_each(std::views::iota(0u, disjoint_sstable_count), [&](unsigned i) -> future<> {
            sstables[i] = co_await make_sstable_containing(sst_gen, {make_row(0, std::chrono::hours(1))});
        }).get();

        BOOST_REQUIRE_EQUAL(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size(), uint64_t(s->max_compaction_threshold()));
    }

    {
        // create set of 64 files which size is either small or big. as STCS reshape logic reused by TWCS favor compaction of smaller files
        // first, verify that only 32 small (similar-sized) files are returned

        utils::chunked_vector<mutation> mutations_for_small_files;
        mutations_for_small_files.push_back(make_row(0, std::chrono::hours(1)));

        utils::chunked_vector<mutation> mutations_for_big_files;
        for (unsigned i = 0; i < keys.size(); i++) {
            mutations_for_big_files.push_back(make_row(i, std::chrono::hours(1)));
        }

        std::unordered_set<sstables::generation_type> generations_for_small_files;

        std::vector<sstables::shared_sstable> sstables(64);

        // Track which indices are small files
        parallel_for_each(std::views::iota(0u, 64u), [&](unsigned i) -> future<> {
            if (i % 2 == 0) {
                sstables[i] = co_await make_sstable_containing(sst_gen, mutations_for_small_files);
            } else {
                sstables[i] = co_await make_sstable_containing(sst_gen, mutations_for_big_files);
            }
        }).get();

        for (unsigned i = 0; i < 64; i++) {
            if (i % 2 == 0) {
                generations_for_small_files.insert(sstables[i]->generation());
            }
        }

        auto check_mode_correctness = [&] (compaction::reshape_mode mode) {
            auto ret = get_reshaping_job(cs, sstables, s, mode);
            BOOST_REQUIRE_EQUAL(ret.sstables.size(), uint64_t(s->max_compaction_threshold()));
            // fail if any file doesn't belong to set of small files
            bool has_big_sized_files = std::ranges::any_of(ret.sstables, [&] (const sstables::shared_sstable& sst) {
                return !generations_for_small_files.contains(sst->generation());
            });
            BOOST_REQUIRE(!has_big_sized_files);
        };

        check_mode_correctness(compaction::reshape_mode::strict);
        check_mode_correctness(compaction::reshape_mode::relaxed);
    }

    {
        // create set of disjoint ssts that spans multiple windows (essentially what happens in off-strategy during node op)

        std::vector<sstables::shared_sstable> sstables(disjoint_sstable_count);
        parallel_for_each(std::views::iota(0u, disjoint_sstable_count), [&](unsigned i) -> future<> {
            utils::chunked_vector<mutation> muts;
            muts.reserve(5);
            for (auto j = 0; j < 5; j++) {
                muts.push_back(make_row(i, std::chrono::hours(j * 8)));
            }
            sstables[i] = co_await make_sstable_containing(sst_gen, std::move(muts));
        }).get();

        auto job_size = [] (auto&& sst_range) {
            return std::ranges::fold_left(sst_range | std::views::transform(std::mem_fn(&sstable::bytes_on_disk)), uint64_t(0), std::plus{});
        };
        auto free_space_for_reshaping_sstables = [&job_size] (auto&& sst_range) {
            return job_size(std::move(sst_range)) * (compaction::time_window_compaction_strategy::reshape_target_space_overhead * 100);
        };

        // all sstables can be reshaped in a single round if there's enough space
        {
            uint64_t free_space = free_space_for_reshaping_sstables(std::ranges::subrange(sstables));
            BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict, free_space).sstables.size() == sstables.size());
        }

        // only a subset can be reshaped in a single round to respect the 10% space overhead
        {
            const size_t sstables_that_fit_in_target_overhead = 10;
            uint64_t free_space = free_space_for_reshaping_sstables(std::ranges::subrange(sstables.begin(), sstables.begin() + sstables_that_fit_in_target_overhead));
            auto target_space_overhead = free_space * compaction::time_window_compaction_strategy::reshape_target_space_overhead;
            auto job = get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict, free_space);
            BOOST_REQUIRE(job.sstables.size() < sstables.size());
            BOOST_REQUIRE(job_size(std::ranges::subrange(job.sstables)) <= target_space_overhead);
        }
    }
}

SEASTAR_TEST_CASE(twcs_reshape_with_disjoint_set_test) {
    return test_env::do_with_async([](test_env& env) { twcs_reshape_with_disjoint_set_fn(env); });
}

SEASTAR_TEST_CASE(twcs_reshape_with_disjoint_set_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { twcs_reshape_with_disjoint_set_fn(env, 64); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

// A compaction spanning multiple time windows writes an sstable for each window. Each of them
// must be a run of its own. Otherwise, after the window is widened, the reshape of the wider
// window, done by ICS which counts runs, sees them as a single run and doesn't compact them.
void twcs_reshape_after_multi_window_compaction_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "twcs_reshape_after_multi_window_compaction")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    builder.set_compaction_strategy_options({
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
    });
    auto s = builder.build();

    constexpr unsigned windows = 8;
    // Start at a day boundary, so that all the hourly windows fall in a single daily window.
    using namespace std::chrono;
    const auto day = duration_cast<days>(api::timestamp_clock::now().time_since_epoch()) - days(1);
    auto pkey = tests::generate_partition_key(s);
    auto make_row = [&] (unsigned hour) {
        mutation m(s, pkey);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(int32_t(hour))});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(hour)), duration_cast<microseconds>(day + hours(hour)).count());
        return m;
    };

    auto sst_gen = env.make_sst_factory(s);
    utils::chunked_vector<mutation> muts;
    for (unsigned w = 0; w < windows; w++) {
        muts.push_back(make_row(w));
    }
    auto input = make_sstable_containing(sst_gen, std::move(muts)).get();

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    auto ret = compact_sstables(env, compaction::compaction_descriptor({input}), cf, sst_gen, replacer_fn_no_op()).get();
    BOOST_REQUIRE_EQUAL(ret.new_sstables.size(), windows);
    auto run_ids = ret.new_sstables | std::views::transform(std::mem_fn(&sstable::run_identifier)) | std::ranges::to<std::unordered_set>();
    BOOST_REQUIRE_EQUAL(run_ids.size(), windows);

    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, {
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "DAYS" },
            { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
    });
    BOOST_REQUIRE_EQUAL(get_reshaping_job(cs, ret.new_sstables, s, compaction::reshape_mode::strict).sstables.size(), windows);
}

SEASTAR_TEST_CASE(twcs_reshape_after_multi_window_compaction_test) {
    return test_env::do_with_async([](test_env& env) { twcs_reshape_after_multi_window_compaction_fn(env); });
}

// A window compacted into a single run of many fragments has nothing to reshape, even when the
// fragments are disjoint and outnumber the reshape threshold. Reshaping it would rewrite the
// window into a whole sstable.
SEASTAR_TEST_CASE(twcs_reshape_skips_window_of_single_run_test) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        const unsigned fragments = s->max_compaction_threshold() + 1;
        const auto keys = tests::generate_partition_keys(fragments, s);
        auto run_identifier = sstables::run_id::create_random_id();
        std::vector<shared_sstable> sstables;
        for (auto& key : keys) {
            auto sst = env.make_sstable(s);
            sstables::test(sst).set_values_for_leveled_strategy(1 /* size */, 0 /* level */, 0 /* max_timestamp */, key.key(), key.key());
            sstables::test(sst).set_run_identifier(run_identifier);
            sstables.push_back(std::move(sst));
        }

        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, {});
        BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.empty());
        BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::relaxed).sstables.empty());
    });
}

SEASTAR_FIXTURE_TEST_CASE(twcs_reshape_with_disjoint_set_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { twcs_reshape_with_disjoint_set_fn(env, 64); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void stcs_reshape_overlapping_fn(test_env& env, unsigned disjoint_sstable_count = 256) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "stcs_reshape_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", ::timestamp_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);
    auto s = builder.build();
    std::map<sstring, sstring> opts;
    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::size_tiered, std::move(opts));

    auto keys = tests::generate_partition_keys(disjoint_sstable_count, s);

    auto make_row = [&](unsigned token_idx) {
        auto key = keys[token_idx];

        mutation m(s, key);
        auto value = 1;
        auto next_ts = 1;
        auto c_key = clustering_key::from_exploded(*s, {::timestamp_type->decompose(next_ts)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_ts);
        return m;
    };

    auto sst_gen = env.make_sst_factory(s);

    {
        // create set of disjoint ssts and expect that stcs reshape allows them all to be compacted at once

        std::vector<sstables::shared_sstable> sstables(disjoint_sstable_count);
        parallel_for_each(std::views::iota(0u, disjoint_sstable_count), [&](unsigned i) -> future<> {
            sstables[i] = co_await make_sstable_containing(sst_gen, {make_row(i)});
        }).get();

        BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size() == disjoint_sstable_count);
    }

    {
        // create set of overlapping ssts and expect that stcs reshape allows only 32 to be compacted at once

        std::vector<sstables::shared_sstable> sstables(disjoint_sstable_count);
        parallel_for_each(std::views::iota(0u, disjoint_sstable_count), [&](unsigned i) -> future<> {
            sstables[i] = co_await make_sstable_containing(sst_gen, {make_row(0)});
        }).get();

        BOOST_REQUIRE(get_reshaping_job(cs, sstables, s, compaction::reshape_mode::strict).sstables.size() == uint64_t(s->max_compaction_threshold()));
    }
}

SEASTAR_TEST_CASE(stcs_reshape_overlapping_test) {
    return test_env::do_with_async([](test_env& env) { stcs_reshape_overlapping_fn(env); });
}

SEASTAR_TEST_CASE(stcs_reshape_overlapping_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { stcs_reshape_overlapping_fn(env, 64); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(stcs_reshape_overlapping_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { stcs_reshape_overlapping_fn(env, 64); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

// Regression test for #8432

void test_twcs_single_key_reader_filtering_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "twcs_single_key_reader_filtering")
            .with_column("pk", int32_type, column_kind::partition_key)
            .with_column("ck", int32_type, column_kind::clustering_key)
            .with_column("v", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto make_row = [&] (int32_t pk, int32_t ck) {
        mutation m(s, partition_key::from_single_value(*s, int32_type->decompose(pk)));
        m.set_clustered_cell(clustering_key::from_single_value(*s, int32_type->decompose(ck)), to_bytes("v"), int32_t(0), api::new_timestamp());
        return m;
    };

    auto sst1 = make_sstable_containing(sst_gen, {make_row(0, 0)}).get();
    auto sst2 = make_sstable_containing(sst_gen, {make_row(0, 1)}).get();
    auto dkey = sst1->get_first_decorated_key();

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();

    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, {});

    auto set = cs.make_sstable_set(cf.as_compaction_group_view());
    set.insert(std::move(sst1));
    set.insert(std::move(sst2));

    reader_permit permit = env.make_reader_permit();
    utils::estimated_histogram eh;
    auto pr = dht::partition_range::make_singular(dkey);

    auto slice = partition_slice_builder(*s)
                .with_range(query::clustering_range {
                    query::clustering_range::bound { clustering_key_prefix::from_single_value(*s, int32_type->decompose(0)) },
                    query::clustering_range::bound { clustering_key_prefix::from_single_value(*s, int32_type->decompose(1)) },
                }).build();

    auto reader = set.create_single_key_sstable_reader(
            &*cf, s, permit, eh, pr, slice,
            tracing::trace_state_ptr(), ::streamed_mutation::forwarding::no,
            ::mutation_reader::forwarding::no);
    auto close_reader = deferred_close(reader);

    auto& cf_stats = cf.cf_stats();
    auto checked_by_ck = cf_stats.sstables_checked_by_clustering_filter;
    auto surviving_after_ck = cf_stats.surviving_sstables_after_clustering_filter;

    // consume all fragments
    while (reader().get());

    // At least sst2 should be checked by the CK filter during fragment consumption and should pass.
    // With the bug in #8432, sst2 wouldn't even be checked by the CK filter since it would pass right after checking the PK filter.
    BOOST_REQUIRE_GE(cf_stats.sstables_checked_by_clustering_filter - checked_by_ck, 1);
    BOOST_REQUIRE_EQUAL(
            cf_stats.surviving_sstables_after_clustering_filter - surviving_after_ck,
            cf_stats.sstables_checked_by_clustering_filter - checked_by_ck);
}

SEASTAR_TEST_CASE(test_twcs_single_key_reader_filtering) {
    return test_env::do_with_async([](test_env& env) { test_twcs_single_key_reader_filtering_fn(env); });
}

SEASTAR_TEST_CASE(test_twcs_single_key_reader_filtering_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_twcs_single_key_reader_filtering_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_twcs_single_key_reader_filtering_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_twcs_single_key_reader_filtering_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void max_ongoing_compaction_fn(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);

    auto make_schema = [] (auto idx) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", std::to_string(idx))
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
        builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
        std::map <sstring, sstring> opts = {
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY,                  "HOURS"},
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY,                  "1"},
            {compaction::time_window_compaction_strategy_options::EXPIRED_SSTABLE_CHECK_FREQUENCY_SECONDS_KEY, "0"},
        };
        builder.set_compaction_strategy_options(std::move(opts));
        builder.set_gc_grace_seconds(0);
        return builder.build();
    };

    // makes sure all data belonging to a table falls into the same time bucket.
    auto now = gc_clock::now();
    auto next_timestamp = [&now] (auto step) {
        using namespace std::chrono;
        return (now.time_since_epoch() - duration_cast<microseconds>(step)).count();
    };
    auto make_expiring_cell = [&] (schema_ptr s, std::chrono::hours step) {
        static thread_local int32_t value = 1;

        auto key = tests::generate_partition_key(s);

        mutation m(s, key);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_timestamp(step), gc_clock::duration(step + 5s));
        return m;
    };

    constexpr size_t num_tables = 10;
    std::vector<schema_ptr> schemas;
    std::vector<table_for_tests> tables;
    auto stop_tables = defer([&tables] noexcept {
        for (auto& t : tables) {
            t.stop().get();
        }
    });

    // Make tables
    for (unsigned idx = 0; idx < num_tables; idx++) {
        auto s = make_schema(idx);
        schemas.push_back(s);
        auto cf = env.make_table_for_tests(s);
        tables.push_back(cf);
    }

    auto sst_gen = [&] (size_t idx) mutable {
        auto t = tables[idx];
        return t->make_sstable();
    };

    auto add_single_fully_expired_sstable_to_table = [&] (auto idx) {
        auto s = schemas[idx];
        auto cf = tables[idx];
        auto muts = { make_expiring_cell(s, std::chrono::hours(1)) };
        auto sst = make_sstable_containing([&sst_gen, idx] { return sst_gen(idx); }, muts).get();
        column_family_test(cf).add_sstable(sst).get();
    };

    for (unsigned i = 0; i < num_tables; i++) {
        add_single_fully_expired_sstable_to_table(i);
    }

    // Make sure everything is expired
    forward_jump_clocks(std::chrono::hours(100));
    now = gc_clock::now();

    auto compact_all_tables = [&] (size_t expected_before, size_t expected_after) {
        for (auto& t : tables) {
            BOOST_REQUIRE_EQUAL(t->sstables_count(), expected_before);
            t->trigger_compaction();
        }

        size_t max_ongoing_compaction = 0;
        auto& cm = env.test_compaction_manager().get_compaction_manager();

        // wait for submitted jobs to finish.
        auto end = [&cm, &tables, expected_after] {
            return cm.get_stats().pending_tasks == 0 && cm.get_stats().active_tasks == 0
                && std::ranges::all_of(tables, [expected_after] (auto& t) { return t->sstables_count() == expected_after; });
        };
        while (!end()) {
            if (!cm.get_stats().pending_tasks && !cm.get_stats().active_tasks) {
                for (auto& t : tables) {
                    if (t->sstables_count()) {
                        t->trigger_compaction();
                    }
                }
            }
            max_ongoing_compaction = std::max(cm.get_stats().active_tasks, max_ongoing_compaction);
            yield().get();
        }
        BOOST_REQUIRE(cm.get_stats().errors == 0);
        return max_ongoing_compaction;
    };

    // Allow fully expired sstables to be compacted in parallel, as they have the same weight 0 (== weightless).
    BOOST_REQUIRE_LE(compact_all_tables(1, 0), num_tables);

    auto add_sstables_to_table = [&] (auto idx, size_t num_sstables) {
        auto s = schemas[idx];
        auto cf = tables[idx];
        auto cft = column_family_test(cf);
        for (size_t i = 0; i < num_sstables; i++) {
            auto muts = { make_expiring_cell(s, std::chrono::hours(1)) };
            cft.add_sstable(make_sstable_containing([&sst_gen, idx] { return sst_gen(idx); }, muts).get()).get();
        }
    };

    for (size_t i = 0; i < num_tables; i++) {
        add_sstables_to_table(i, DEFAULT_MIN_COMPACTION_THRESHOLD);
    }

    // All buckets are expected to have the same weight (>0)
    // and therefore their compaction is expected to be serialized
    BOOST_REQUIRE_EQUAL(compact_all_tables(DEFAULT_MIN_COMPACTION_THRESHOLD, 1), 1);
}

SEASTAR_TEST_CASE(max_ongoing_compaction_test) {
    return test_env::do_with_async([](test_env& env) { max_ongoing_compaction_fn(env); });
}

SEASTAR_TEST_CASE(max_ongoing_compaction_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { max_ongoing_compaction_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(max_ongoing_compaction_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { max_ongoing_compaction_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void compound_sstable_set_incremental_selector_fn(test_env& env) {
    auto s = schema_builder(this_smp_shard_count(), some_keyspace, some_column_family).with_column("p1", utf8_type, column_kind::partition_key).build();
    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::leveled, s->compaction_strategy_options());
    const auto keys = tests::generate_partition_keys(8, s);

    auto new_sstable = [&] (lw_shared_ptr<sstable_set> set, size_t k0, size_t k1, uint32_t level) {
        auto key0 = keys[k0];
        auto tok0 = key0.token();
        auto key1 = keys[k1];
        auto tok1 = key1.token();
        testlog.debug("creating sstable with k[{}] token={} k[{}] token={} level={}", k0, tok0, k1, tok1, level);
        auto sst = sstable_for_overlapping_test(env, s, key0.key(), key1.key(), level);
        set->insert(sst);
        return sst;
    };

    auto check = [&] (sstable_set::incremental_selector& selector, size_t k, std::unordered_set<shared_sstable> expected_ssts) {
        const dht::decorated_key& key = keys[k];
        auto sstables = selector.select(key).sstables;
        testlog.debug("checking sstables for key[{}] token={} found={} expected={}", k, keys[k].token(), sstables.size(), expected_ssts.size());
        BOOST_REQUIRE_EQUAL(sstables.size(), expected_ssts.size());
        for (auto& sst : sstables) {
            BOOST_REQUIRE(expected_ssts.contains(sst));
            expected_ssts.erase(sst);
        }
        BOOST_REQUIRE(expected_ssts.empty());
    };

    {
        auto set1 = make_lw_shared<sstable_set>(env.make_sstable_set(cs, s));
        auto set2 = make_lw_shared<sstable_set>(env.make_sstable_set(cs, s));
        std::vector<shared_sstable> ssts;
        ssts.push_back(new_sstable(set1, 0, 1, 1));
        ssts.push_back(new_sstable(set2, 0, 1, 1));
        ssts.push_back(new_sstable(set1, 3, 4, 1));
        ssts.push_back(new_sstable(set2, 4, 4, 1));
        ssts.push_back(new_sstable(set1, 4, 5, 1));

        sstable_set compound = sstables::make_compound_sstable_set(s, { set1, set2 });
        sstable_set::incremental_selector sel = compound.make_incremental_selector();
        check(sel, 0, std::unordered_set<shared_sstable>{ssts[0], ssts[1]});
        check(sel, 1, std::unordered_set<shared_sstable>{ssts[0], ssts[1]});
        check(sel, 2, std::unordered_set<shared_sstable>{});
        check(sel, 3, std::unordered_set<shared_sstable>{ssts[2]});
        check(sel, 4, std::unordered_set<shared_sstable>{ssts[2], ssts[3], ssts[4]});
        check(sel, 5, std::unordered_set<shared_sstable>{ssts[4]});
        check(sel, 6, std::unordered_set<shared_sstable>{});
        check(sel, 7, std::unordered_set<shared_sstable>{});
    }

    {
        auto set1 = make_lw_shared<sstable_set>(env.make_sstable_set(cs, s));
        auto set2 = make_lw_shared<sstable_set>(env.make_sstable_set(cs, s));
        std::vector<shared_sstable> ssts;
        ssts.push_back(new_sstable(set1, 0, 7, 0)); // simulates L0 sstable spanning most of the range.
        ssts.push_back(new_sstable(set2, 0, 1, 1));
        ssts.push_back(new_sstable(set1, 0, 1, 1));
        ssts.push_back(new_sstable(set2, 3, 4, 1));
        ssts.push_back(new_sstable(set1, 4, 4, 1));
        ssts.push_back(new_sstable(set2, 4, 5, 1));

        sstable_set compound = sstables::make_compound_sstable_set(s, { set1, set2 });
        sstable_set::incremental_selector sel = compound.make_incremental_selector();
        check(sel, 0, std::unordered_set<shared_sstable>{ssts[0], ssts[1], ssts[2]});
        check(sel, 1, std::unordered_set<shared_sstable>{ssts[0], ssts[1], ssts[2]});
        check(sel, 2, std::unordered_set<shared_sstable>{ssts[0]});
        check(sel, 3, std::unordered_set<shared_sstable>{ssts[0], ssts[3]});
        check(sel, 4, std::unordered_set<shared_sstable>{ssts[0], ssts[3], ssts[4], ssts[5]});
        check(sel, 5, std::unordered_set<shared_sstable>{ssts[0], ssts[5]});
        check(sel, 6, std::unordered_set<shared_sstable>{ssts[0]});
        check(sel, 7, std::unordered_set<shared_sstable>{ssts[0]});
    }

    {
        // reproduces use-after-free failure in incremental reader selector with compound set where the next position
        // returned by a set can be used after freed as selector position in another set, producing incorrect results.

        enum class strategy_param : bool {
            ICS = false,
            LCS = true,
        };

        auto incremental_selection_test = [&] (strategy_param param) {
            auto set1 = make_lw_shared<sstable_set>(sstables::make_partitioned_sstable_set(s));
            auto set2 = make_lw_shared<sstable_set>(sstables::make_partitioned_sstable_set(s));
            new_sstable(set1, 1, 1, 1);
            new_sstable(set2, 0, 2, 1);
            new_sstable(set2, 3, 3, 1);
            new_sstable(set2, 4, 4, 1);

            sstable_set compound = sstables::make_compound_sstable_set(s, { set1, set2 });
            sstable_set::incremental_selector sel = compound.make_incremental_selector();

            dht::ring_position_view pos = dht::ring_position_view::min();
            std::unordered_set<sstables::shared_sstable> sstables;
            do {
                auto ret = sel.select(pos);
                pos = ret.next_position;
                sstables.insert(ret.sstables.begin(), ret.sstables.end());
            } while (!pos.is_max());

            BOOST_REQUIRE(sstables.size() == 4);
        };

        incremental_selection_test(strategy_param::ICS);
        incremental_selection_test(strategy_param::LCS);
    }
}

SEASTAR_TEST_CASE(compound_sstable_set_incremental_selector_test) {
    return test_env::do_with_async([](test_env& env) { compound_sstable_set_incremental_selector_fn(env); });
}

SEASTAR_TEST_CASE(compound_sstable_set_incremental_selector_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compound_sstable_set_incremental_selector_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(compound_sstable_set_incremental_selector_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compound_sstable_set_incremental_selector_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void twcs_single_key_reader_through_compound_set_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "single_key_reader_through_compound_set_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", ::timestamp_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    std::map <sstring, sstring> opts = {
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS"},
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1"},
    };
    builder.set_compaction_strategy_options(std::move(opts));
    auto s = builder.build();
    auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, std::move(opts));

    auto next_timestamp = [](auto step) {
        using namespace std::chrono;
        return (gc_clock::now().time_since_epoch() + duration_cast<microseconds>(step)).count();
    };
    auto key = tests::generate_partition_key(s);

    auto make_row = [&](std::chrono::hours step) {
        static thread_local int32_t value = 1;

        mutation m(s, key);
        auto next_ts = next_timestamp(step);
        auto c_key = clustering_key::from_exploded(*s, {::timestamp_type->decompose(next_ts)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value++)), next_ts);
        return m;
    };

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    cf->start();

    auto set1 = make_lw_shared<sstable_set>(cs.make_sstable_set(cf.as_compaction_group_view()));
    auto set2 = make_lw_shared<sstable_set>(cs.make_sstable_set(cf.as_compaction_group_view()));

    auto sst_gen = env.make_sst_factory(s);

    // sstables with same key but belonging to different windows
    auto sst1 = make_sstable_containing(sst_gen, {make_row(std::chrono::hours(1))}).get();
    auto sst2 = make_sstable_containing(sst_gen, {make_row(std::chrono::hours(5))}).get();
    BOOST_REQUIRE(sst1->get_first_decorated_key().token() == sst2->get_last_decorated_key().token());
    auto dkey = sst1->get_first_decorated_key();

    set1->insert(std::move(sst1));
    set2->insert(std::move(sst2));
    sstable_set compound = sstables::make_compound_sstable_set(s, {set1, set2});

    reader_permit permit = env.make_reader_permit();
    utils::estimated_histogram eh;
    auto pr = dht::partition_range::make_singular(dkey);

    auto reader = compound.create_single_key_sstable_reader(&*cf, s, permit, eh, pr, s->full_slice(),
                                                            tracing::trace_state_ptr(), ::streamed_mutation::forwarding::no,
                                                            ::mutation_reader::forwarding::no);
    auto close_reader = deferred_close(reader);
    auto mfopt = read_mutation_from_mutation_reader(reader).get();
    BOOST_REQUIRE(mfopt);
    mfopt = read_mutation_from_mutation_reader(reader).get();
    BOOST_REQUIRE(!mfopt);
    BOOST_REQUIRE(cf.cf_stats().clustering_filter_count > 0);
}

SEASTAR_TEST_CASE(twcs_single_key_reader_through_compound_set_test) {
    return test_env::do_with_async([](test_env& env) { twcs_single_key_reader_through_compound_set_fn(env); });
}

SEASTAR_TEST_CASE(twcs_single_key_reader_through_compound_set_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { twcs_single_key_reader_through_compound_set_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(twcs_single_key_reader_through_compound_set_test_gcs,
                          gcs_fixture,
                          *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { twcs_single_key_reader_through_compound_set_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

// The backlog of a strategy which compacts some subset of its sstables with ICS, given
// min_threshold sstables in that subset, either as fragments of a single run, or as runs
// of their own.
static double backlog_of_runs(test_env& env, compaction::compaction_strategy_type type, bool single_run) {
    static constexpr uint64_t fragment_size = 1UL*1024UL*1024UL*1024UL;
    auto schema = table_for_tests::make_default_schema();
    // The tracker takes the sstables from the table's sstable set.
    table_for_tests cf = env.make_table_for_tests(schema);
    auto stop_cf = defer([&] noexcept { cf.stop().get(); });
    cf->disable_auto_compaction().get();
    auto tracker = compaction::make_compaction_strategy(type, {}).make_backlog_tracker();
    auto keys = tests::generate_partition_keys(schema->min_compaction_threshold(), schema, local_shard_only::yes);
    auto run_identifier = sstables::run_id::create_random_id();
    for (auto& key : keys) {
        auto sst = sstable_for_overlapping_test(env, schema, key.key(), key.key());
        sstables::test(sst).set_data_file_size(fragment_size);
        sstables::test(sst).set_run_identifier(single_run ? run_identifier : sstables::run_id::create_random_id());
        cf->add_sstable_and_update_cache(sst).get();
        tracker.replace_sstables({}, {std::move(sst)});
    }
    return tracker.backlog(cf.as_compaction_backlog_source());
}

// TWCS compacts each window with ICS, so the backlog of a window is that of its runs: a
// window compacted into a single run of many fragments has nothing left to compact, while
// the same data as separate runs of a similar size does.
SEASTAR_TEST_CASE(twcs_backlog_counts_runs_test) {
    return test_env::do_with_async([] (test_env& env) {
        BOOST_REQUIRE_EQUAL(backlog_of_runs(env, compaction::compaction_strategy_type::time_window, true), 0);
        BOOST_REQUIRE_GT(backlog_of_runs(env, compaction::compaction_strategy_type::time_window, false), 0);
    });
}

// LCS size-tiers level 0 with ICS, so the backlog of level 0 is that of its runs.
SEASTAR_TEST_CASE(lcs_backlog_counts_l0_runs_test) {
    return test_env::do_with_async([] (test_env& env) {
        BOOST_REQUIRE_EQUAL(backlog_of_runs(env, compaction::compaction_strategy_type::leveled, true), 0);
        BOOST_REQUIRE_GT(backlog_of_runs(env, compaction::compaction_strategy_type::leveled, false), 0);
    });
}

namespace {

struct fully_compacted_progress : public compaction::backlog_read_progress_manager {
    uint64_t _compacted;
    explicit fully_compacted_progress(uint64_t compacted) : _compacted(compacted) {}
    virtual uint64_t compacted() const override {
        return _compacted;
    }
};

}

// The TWCS backlog of min_threshold runs in each of two windows, while an sstable of the first
// window is being compacted. When shared_run_id is set, that sstable shares its run identifier
// with an sstable of the second window, as the per-window sstables written by an older
// compaction spanning both windows do.
static double twcs_backlog_while_compacting(test_env& env, bool shared_run_id) {
    static constexpr uint64_t data_size = 1UL*1024UL*1024UL*1024UL;
    auto schema = table_for_tests::make_default_schema();
    table_for_tests cf = env.make_table_for_tests(schema);
    auto stop_cf = defer([&] noexcept { cf.stop().get(); });
    cf->disable_auto_compaction().get();
    fully_compacted_progress progress(data_size);
    auto tracker = compaction::make_compaction_strategy(compaction::compaction_strategy_type::time_window, {}).make_backlog_tracker();
    const unsigned per_window = schema->min_compaction_threshold();
    // Disjoint keys in each window, as the table's sstable set would give an sstable overlapping
    // another of its run a run identifier of its own.
    auto keys = tests::generate_partition_keys(2 * per_window, schema, local_shard_only::yes);
    // The default window is a day.
    const int64_t window = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::days(1)).count();
    auto shared_run = sstables::run_id::create_random_id();
    shared_sstable compacting;
    for (unsigned w = 0; w < 2; w++) {
        for (unsigned i = 0; i < per_window; i++) {
            auto& key = keys[w * per_window + i].key();
            auto sst = env.make_sstable(schema);
            sstables::test(sst).set_values_for_leveled_strategy(data_size, 0, w * window, key, key);
            if (i == 0 && (w == 0 || shared_run_id)) {
                sstables::test(sst).set_run_identifier(shared_run);
            }
            if (i == 0 && w == 0) {
                compacting = sst;
            }
            cf->add_sstable_and_update_cache(sst).get();
            tracker.replace_sstables({}, {std::move(sst)});
        }
    }
    tracker.register_compacting_sstable(compacting, progress);
    auto b = tracker.backlog(cf.as_compaction_backlog_source());
    tracker.revert_charges(compacting);
    return b;
}

// The compaction of an sstable is only taken off the backlog of its own window, even when
// another window has an sstable of the same run identifier.
SEASTAR_TEST_CASE(twcs_backlog_of_compaction_in_its_own_window_test) {
    return test_env::do_with_async([] (test_env& env) {
        BOOST_REQUIRE_CLOSE(twcs_backlog_while_compacting(env, true), twcs_backlog_while_compacting(env, false), 0.001);
    });
}

void basic_ics_controller_correctness_fn(test_env& env) {
    static constexpr uint64_t default_fragment_size = 1UL*1024UL*1024UL*1024UL;

    auto backlog = [&env] (compaction::compaction_backlog_tracker backlog_tracker, uint64_t max_fragment_size) {
            auto schema = table_for_tests::make_default_schema();
        table_for_tests cf = env.make_table_for_tests(schema);
        auto stop_cf = defer([&] noexcept { cf.stop().get(); });
        // The sstables below have no files, so they can't be compacted. Only the backlog is tested.
        cf->disable_auto_compaction().get();

        uint64_t current_sstable_size = default_fragment_size;
        uint64_t data_set_size = 0;
        static constexpr uint64_t target_data_set_size = 1000UL*1024UL*1024UL*1024UL;

        while (data_set_size < target_data_set_size) {
            auto run_identifier = sstables::run_id::create_random_id();

            auto expected_fragments = std::max(1UL, current_sstable_size / max_fragment_size);
            uint64_t fragment_size = std::max(default_fragment_size, current_sstable_size / expected_fragments);
            auto tokens = tests::generate_partition_keys(expected_fragments, schema, local_shard_only::yes);

            for (auto i = 0UL; i < expected_fragments; i++) {
                auto sst = sstable_for_overlapping_test(env, cf->schema(), tokens[i].key(), tokens[i].key());
                sstables::test(sst).set_data_file_size(fragment_size);
                sstables::test(sst).set_run_identifier(run_identifier);
                cf->add_sstable_and_update_cache(sst).get();
                backlog_tracker.replace_sstables({}, {std::move(sst)});
            }
            data_set_size += current_sstable_size;
            current_sstable_size *= 2;
        }

        return backlog_tracker.backlog(cf.as_compaction_backlog_source());
    };

    compaction::incremental_compaction_strategy_options ics_options;
    auto fragmented_backlog = backlog(compaction::compaction_backlog_tracker(std::make_unique<compaction::incremental_backlog_tracker>(ics_options)), default_fragment_size);
    auto whole_backlog = backlog(compaction::compaction_backlog_tracker(std::make_unique<compaction::incremental_backlog_tracker>(ics_options)), std::numeric_limits<size_t>::max());

    // don't expect the backlog to depend on whether runs are written as fragments or as whole sstables.
    BOOST_CHECK_CLOSE(fragmented_backlog, whole_backlog, 0.0001);
}

SEASTAR_TEST_CASE(basic_ics_controller_correctness_test) {
    return test_env::do_with_async([](test_env& env) { basic_ics_controller_correctness_fn(env); });
}

SEASTAR_TEST_CASE(basic_ics_controller_correctness_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { basic_ics_controller_correctness_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(basic_ics_controller_correctness_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { basic_ics_controller_correctness_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

namespace {
// A backlog source for trackers whose backlog() doesn't look at it.
struct dummy_backlog_source : public compaction::compaction_backlog_source {
    schema_ptr _s;
    const schema_ptr& schema() const noexcept override { return _s; }
    lw_shared_ptr<const sstables::sstable_set> sstables_for_backlog() const override { return nullptr; }
    compaction::rate_stats rates() const override { return {}; }
    unsigned effective_compaction_min_threshold() const noexcept override { return 2; }
};

// Test double whose backlog() always throws.
struct throwing_backlog_tracker_impl : public compaction::compaction_backlog_tracker::impl {
    std::shared_ptr<int> calls;
    explicit throwing_backlog_tracker_impl(std::shared_ptr<int> c) : calls(std::move(c)) {}
    void replace_sstables(const std::vector<sstables::shared_sstable>&, const std::vector<sstables::shared_sstable>&) override {}
    double backlog(const compaction::compaction_backlog_source&, const compaction::compaction_backlog_tracker::ongoing_writes&, const compaction::compaction_backlog_tracker::ongoing_compactions&) const override {
        (*calls)++;
        throw std::runtime_error("injected backlog computation failure");
    }
    compaction::compaction_rates rates(const compaction::compaction_backlog_source& src) const override {
        return compaction::achieved_compaction_rates(src);
    }
};
}

// A throwing impl must disable the tracker, not propagate to compaction_backlog_manager.
BOOST_AUTO_TEST_CASE(compaction_backlog_tracker_isolates_backlog_exception) {
    dummy_backlog_source src;
    auto calls = std::make_shared<int>(0);
    compaction::compaction_backlog_tracker tracker(std::make_unique<throwing_backlog_tracker_impl>(calls));

    BOOST_REQUIRE_EQUAL(tracker.backlog(src), compaction_controller::disable_backlog);
    BOOST_REQUIRE_EQUAL(*calls, 1);

    // Now disabled: a second call must not reach the (still-throwing) impl again.
    BOOST_REQUIRE_EQUAL(tracker.backlog(src), compaction_controller::disable_backlog);
    BOOST_REQUIRE_EQUAL(*calls, 1);

    // replace_sstables() on a disabled tracker must be a safe no-op.
    tracker.replace_sstables({}, {});
}

namespace {
// Test double whose rates() returns the given ones, or throws when there are none.
struct fixed_rates_backlog_tracker_impl : public compaction::compaction_backlog_tracker::impl {
    std::optional<compaction::compaction_rates> fixed;
    explicit fixed_rates_backlog_tracker_impl(std::optional<compaction::compaction_rates> r) : fixed(r) {}
    void replace_sstables(const std::vector<sstables::shared_sstable>&, const std::vector<sstables::shared_sstable>&) override {}
    double backlog(const compaction::compaction_backlog_source&, const compaction::compaction_backlog_tracker::ongoing_writes&, const compaction::compaction_backlog_tracker::ongoing_compactions&) const override {
        return 0;
    }
    compaction::compaction_rates rates(const compaction::compaction_backlog_source&) const override {
        if (!fixed) {
            throw std::runtime_error("injected rates computation failure");
        }
        return *fixed;
    }
};
}

// The manager sums the rates of the groups of its trackers, which the controller compares
// for the whole shard. A tracker that fails makes the target unknown.
BOOST_AUTO_TEST_CASE(compaction_backlog_manager_sums_rates) {
    using rate = utils::rate<utils::units::bytes>;
    using namespace std::chrono_literals;
    compaction::compaction_backlog_manager manager;
    dummy_backlog_source src;
    auto make_tracker = [] (std::optional<compaction::compaction_rates> r) {
        return compaction::compaction_backlog_tracker(std::make_unique<fixed_rates_backlog_tracker_impl>(r));
    };
    auto a = make_tracker(compaction::compaction_rates{.target = rate(1000, 10s), .achieved = rate(500, 10s)});
    auto b = make_tracker(compaction::compaction_rates{.target = rate(2000, 10s), .achieved = rate(2000, 10s)});
    // A group with nothing pending adds nothing either, not even what it compacted recently.
    auto idle = make_tracker(compaction::compaction_rates{.target = rate(0, 10s), .achieved = rate(5000, 10s)});
    for (auto* t : {&a, &b, &idle}) {
        manager.register_backlog_tracker(*t, src);
    }

    auto rates = manager.rates();
    BOOST_REQUIRE_EQUAL(rates.target.per_second(), 300);
    BOOST_REQUIRE_EQUAL(rates.achieved.per_second(), 250);
    BOOST_REQUIRE(rates.target.interval() == 10s);

    auto failing = make_tracker(std::nullopt);
    manager.register_backlog_tracker(failing, src);
    BOOST_REQUIRE(std::isinf(manager.rates().target.per_second()));
    // It stays unknown while its rates can't be computed.
    BOOST_REQUIRE(std::isinf(manager.rates().target.per_second()));
    // But the tracker isn't disabled: its backlog, which the backlog controller may use, is still known.
    BOOST_REQUIRE_EQUAL(failing.backlog(src), 0);
    BOOST_REQUIRE_EQUAL(manager.rates().achieved.per_second(), 250);
}

namespace {
// A compaction group made of the given sstables, measuring the given rates.
struct fixed_backlog_source : public compaction::compaction_backlog_source {
    schema_ptr s;
    lw_shared_ptr<sstables::sstable_set> set;
    compaction::rate_stats group_rates;
    bool enforce_min_threshold = true;
    const schema_ptr& schema() const noexcept override { return s; }
    lw_shared_ptr<const sstables::sstable_set> sstables_for_backlog() const override { return set; }
    compaction::rate_stats rates() const override { return group_rates; }
    unsigned effective_compaction_min_threshold() const noexcept override {
        return compaction::effective_min_threshold(s->min_compaction_threshold(), enforce_min_threshold);
    }
};
}

// The ICS target: runs * run_size / (min_threshold * run_size / inflow + 1s), summed over the
// tiers with at least min_threshold runs, i.e. about inflow * runs / min_threshold per tier.
// The inflow of every tier is the flushed rate.
SEASTAR_TEST_CASE(incremental_backlog_tracker_rates_test) {
    return test_env::do_with_async([] (test_env& env) {
        using rate = utils::rate<utils::units::bytes>;
        using namespace std::chrono_literals;
        constexpr double KB = 1 << 10;
        constexpr double MB = 1 << 20;
        auto s = schema_builder(this_smp_shard_count(), "tests", "incremental_backlog_tracker_rates")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type)
                .set_min_compaction_threshold(4)
                .set_max_compaction_threshold(6)
                .build();
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, {});
        auto keys = tests::generate_partition_keys(2, s, local_shard_only::yes);

        auto make_source = [&] (std::vector<double> runs, compaction::rate_stats rates) {
            fixed_backlog_source src;
            src.s = s;
            src.set = make_lw_shared<sstables::sstable_set>(env.make_sstable_set(cs, s));
            src.group_rates = rates;
            for (auto run_size : runs) {
                auto sst = sstable_for_overlapping_test(env, s, keys[0].key(), keys[1].key());
                sstables::test(sst).set_data_file_size(run_size);
                sstables::test(sst).set_run_identifier(sstables::run_id::create_random_id());
                src.set->insert(sst);
            }
            return src;
        };
        auto rates_of = [] (const fixed_backlog_source& src) {
            return compaction::incremental_backlog_tracker({}).rates(src);
        };
        // What a tier of the given runs needs from the given inflow: the threshold's worth of
        // runs plus half the excess, over its refill period plus the 1s tax.
        auto needed = [] (double runs, double run_size, double inflow) {
            auto due_runs = 4 + (runs - 4) / 2;
            return due_runs * run_size / (4 * run_size / inflow + 1);
        };
        auto flushing = [&] (double flushed_per_second) {
            return compaction::rate_stats{
                .flushed_bytes = rate(flushed_per_second * 600, 600s),
                .compacted_bytes = rate(5 * MB * 600, 600s),
            };
        };
        auto tier = [] (size_t runs, double size) {
            return std::vector<double>(runs, size);
        };
        auto tiers = [] (std::vector<std::vector<double>> ts) {
            std::vector<double> all;
            for (auto& t : ts) {
                all.insert(all.end(), t.begin(), t.end());
            }
            return all;
        };

        // Three tiers of one run each: nothing to compact, so the target is 0, whatever is flushed.
        auto in_shape = rates_of(make_source(tiers({tier(1, 1600 * MB), tier(1, 400 * MB), tier(1, 100 * MB)}), flushing(10 * MB)));
        BOOST_REQUIRE_EQUAL(in_shape.target.per_second(), 0);
        BOOST_REQUIRE_EQUAL(in_shape.achieved.per_second(), 5 * MB);

        // A tier with min_threshold runs asks for about the ingestion rate: its compaction then
        // ends as the next one is due. The target is never below the ingestion rate while a
        // tier is pending, and covers the flush window.
        auto ready = rates_of(make_source(tiers({tier(1, 1600 * MB), tier(4, 100 * MB)}), flushing(10 * MB)));
        BOOST_REQUIRE_CLOSE(ready.target.per_second(), 10 * MB, 1e-6);
        BOOST_REQUIRE(ready.target.interval() == 600s);

        // Two such tiers ask for twice that. A tier with more runs than the threshold also asks
        // for half the excess, counting at most the runs one compaction takes.
        auto two_ready = rates_of(make_source(tiers({tier(4, 400 * MB), tier(4, 100 * MB)}), flushing(10 * MB)));
        BOOST_REQUIRE_CLOSE(two_ready.target.per_second(), needed(4, 400 * MB, 10 * MB) + needed(4, 100 * MB, 10 * MB), 1e-6);
        auto overdue = rates_of(make_source(tiers({tier(5, 100 * MB)}), flushing(10 * MB)));
        BOOST_REQUIRE_CLOSE(overdue.target.per_second(), needed(5, 100 * MB, 10 * MB), 1e-6);
        auto beyond_max_threshold = rates_of(make_source(tiers({tier(8, 100 * MB)}), flushing(10 * MB)));
        BOOST_REQUIRE_CLOSE(beyond_max_threshold.target.per_second(), needed(6, 100 * MB, 10 * MB), 1e-6);

        // A tier of tiny runs, e.g. of tiny flushes, is charged the whole flush rate too, but its
        // refill tax keeps it to about its size per second.
        auto tiny = rates_of(make_source(tiers({tier(5, 100 * MB), tier(8, 50 * KB)}), flushing(10 * MB)));
        BOOST_REQUIRE_CLOSE(tiny.target.per_second(), needed(5, 100 * MB, 10 * MB) + needed(6, 50 * KB, 10 * MB), 1e-6);
        // Every tier is charged the whole flush rate, whatever the size of its runs.
        auto three_ready = rates_of(make_source(tiers({tier(4, 1600 * MB), tier(4, 400 * MB), tier(4, 100 * MB)}), flushing(10 * MB)));
        BOOST_REQUIRE_CLOSE(three_ready.target.per_second(),
                needed(4, 1600 * MB, 10 * MB) + needed(4, 400 * MB, 10 * MB) + needed(4, 100 * MB, 10 * MB), 1e-6);
        // A tier's refill is taxed with a second: 6 runs of 4 MB refilled every 16 s ask for
        // 5 x 4 MB over 17 s, not 16.
        auto taxed = rates_of(make_source(tier(6, 4 * MB), flushing(1 * MB)));
        BOOST_REQUIRE_CLOSE(taxed.target.per_second(), 5 * 4 * MB / 17, 1e-6);

        // When nothing was flushed within the window, no tier has inflow, and the target is 0,
        // whether the window is missing or saw nothing.
        auto ready_tier = tier(4, 100 * MB);
        BOOST_REQUIRE_EQUAL(rates_of(make_source(ready_tier, {})).target.per_second(), 0);
        auto empty_window = rates_of(make_source(ready_tier, {.flushed_bytes = rate(0, 600s)}));
        BOOST_REQUIRE_EQUAL(empty_window.target.per_second(), 0);

        // The effective threshold can change while the sstables don't, and the tiers are found
        // eligible again by the new one: a pair is compacted only when min_threshold isn't
        // enforced, and then asks for at least the ingestion rate.
        compaction::incremental_backlog_tracker tracker({});
        auto pair = make_source(tier(2, 100 * MB), flushing(10 * MB));
        BOOST_REQUIRE_EQUAL(tracker.rates(pair).target.per_second(), 0);
        pair.enforce_min_threshold = false;
        BOOST_REQUIRE_CLOSE(tracker.rates(pair).target.per_second(), 10 * MB, 1e-6);
        pair.enforce_min_threshold = true;
        BOOST_REQUIRE_EQUAL(tracker.rates(pair).target.per_second(), 0);
    });
}

// rate_matching_compaction_controller scales the shares by (target / achieved)^gain, by up to x2 either
// way, within the bounds, and lowers them while nothing is pending. It raises them only while
// compaction is behind over both the achieved window and the rate window, and lowers them only
// while it is ahead over both, stepping to the nearer of the two.
BOOST_AUTO_TEST_CASE(rate_matching_compaction_controller_next_shares) {
    using rate = utils::rate<utils::units::bytes>;
    using namespace std::chrono_literals;
    const rate_matching_compaction_controller::config cfg;
    auto next = [&cfg] (float shares, double target, double achieved, std::optional<double> achieved_long = {}, float max_shares = 1000) {
        return rate_matching_compaction_controller::next_shares(cfg, shares, {.target = rate(target, 10s), .achieved = rate(achieved, 10s),
                .achieved_long = rate(achieved_long.value_or(achieved), 10s)}, max_shares);
    };
    const auto gain = cfg.gain();
    // Behind the target, or ahead of it.
    BOOST_REQUIRE_CLOSE(next(200, 1500, 1000), 200 * std::pow(1.5, gain), 1e-4);
    BOOST_REQUIRE_CLOSE(next(200, 1000, 1500), 200 * std::pow(1 / 1.5, gain), 1e-4);
    // Keeping up.
    BOOST_REQUIRE_CLOSE(next(200, 1000, 1000), 200, 1e-4);
    // Far behind or far ahead.
    BOOST_REQUIRE_CLOSE(next(200, 1e9, 1), 400, 1e-4);
    BOOST_REQUIRE_CLOSE(next(200, 1, 1e9), 100, 1e-4);
    // Nothing running: the shares have nothing to speed up.
    BOOST_REQUIRE_CLOSE(next(200, 1000, 0), 200, 1e-4);
    BOOST_REQUIRE_CLOSE(next(200, 1000, 0, 500), 200, 1e-4);
    // Nothing pending, whatever was compacted lately: the shares come down.
    BOOST_REQUIRE_CLOSE(next(200, 0, 1000), 100, 1e-4);
    BOOST_REQUIRE_CLOSE(next(200, 0, 0), 100, 1e-4);
    // A pause in compaction after keeping up over the rate window, or catching up after
    // falling behind over it: the shares stay.
    BOOST_REQUIRE_CLOSE(next(200, 1000, 500, 1500), 200, 1e-4);
    BOOST_REQUIRE_CLOSE(next(200, 1000, 1500, 500), 200, 1e-4);
    // Behind or ahead over both: the step is to the nearer.
    BOOST_REQUIRE_CLOSE(next(200, 2000, 500, 1000), 200 * std::pow(2, gain), 1e-4);
    BOOST_REQUIRE_CLOSE(next(200, 500, 2000, 1000), 200 * std::pow(0.5, gain), 1e-4);
    // Within the bounds.
    BOOST_REQUIRE_CLOSE(next(800, 1e9, 1), 1000, 1e-4);
    BOOST_REQUIRE_CLOSE(next(800, 1e9, 1, {}, 1200), 1200, 1e-4);
    BOOST_REQUIRE_CLOSE(next(60, 0, 1000), rate_matching_compaction_controller::min_shares, 1e-4);
    BOOST_REQUIRE_CLOSE(next(60, 0, 0), rate_matching_compaction_controller::min_shares, 1e-4);
    // The pending work is unknown because a tracker failed: the maximum, whatever compaction achieves.
    const auto unknown = std::numeric_limits<double>::infinity();
    BOOST_REQUIRE_CLOSE(next(60, unknown, 1000), 1000, 1e-4);
    BOOST_REQUIRE_CLOSE(next(60, unknown, 0), 1000, 1e-4);
    BOOST_REQUIRE_CLOSE(next(60, unknown, 1000, {}, 1200), 1200, 1e-4);
}

// The settings of rate_matching_compaction_controller replace the defaults, and are rejected out of range.
BOOST_AUTO_TEST_CASE(rate_matching_compaction_controller_config) {
    using rate = utils::rate<utils::units::bytes>;
    using namespace std::chrono_literals;
    const rate_matching_compaction_controller::config cfg{.gain = utils::updateable_value<double>(1), .max_step = utils::updateable_value<double>(4)};
    cfg.validate();
    auto next = [&cfg] (float shares, double target, double achieved) {
        return rate_matching_compaction_controller::next_shares(cfg, shares, {.target = rate(target, 10s), .achieved = rate(achieved, 10s),
                .achieved_long = rate(achieved, 10s)}, 1000);
    };
    BOOST_REQUIRE_CLOSE(next(100, 3000, 1000), 300, 1e-4);
    BOOST_REQUIRE_CLOSE(next(100, 1e9, 1), 400, 1e-4);
    BOOST_REQUIRE_CLOSE(next(400, 0, 1000), 100, 1e-4);

    // gain and max_step can change at runtime, and the next update uses the new values.
    utils::updateable_value_source<double> gain(1);
    utils::updateable_value_source<double> max_step(4);
    const rate_matching_compaction_controller::config live{.gain = utils::updateable_value<double>(gain), .max_step = utils::updateable_value<double>(max_step)};
    auto next_live = [&live] (float shares, double target, double achieved) {
        return rate_matching_compaction_controller::next_shares(live, shares, {.target = rate(target, 10s), .achieved = rate(achieved, 10s),
                .achieved_long = rate(achieved, 10s)}, 1000);
    };
    BOOST_REQUIRE_CLOSE(next_live(100, 3000, 1000), 300, 1e-4);
    gain.set(0.5);
    max_step.set(1.5);
    // (3000 / 1000)^0.5 is about 1.73, held back to 1.5.
    BOOST_REQUIRE_CLOSE(next_live(100, 3000, 1000), 150, 1e-4);

    BOOST_REQUIRE_THROW((rate_matching_compaction_controller::config{.rate_window = 0s}.validate()), std::invalid_argument);
    BOOST_REQUIRE_THROW((rate_matching_compaction_controller::config{.achieved_window = 0s}.validate()), std::invalid_argument);
    BOOST_REQUIRE_THROW((rate_matching_compaction_controller::config{.gain = utils::updateable_value<double>(0)}.validate()), std::invalid_argument);
    BOOST_REQUIRE_THROW((rate_matching_compaction_controller::config{.gain = utils::updateable_value<double>(1.5)}.validate()), std::invalid_argument);
    BOOST_REQUIRE_THROW((rate_matching_compaction_controller::config{.max_step = utils::updateable_value<double>(1)}.validate()), std::invalid_argument);
}

void test_major_does_not_miss_data_in_memtable_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "test_major_does_not_miss_data_in_memtable")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    auto s = builder.build();

    auto pkey = tests::generate_partition_key(s);

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);
    auto sst_gen = [&] () mutable {
        return env.make_sstable(cf->schema());
    };

    auto row_mut = [&] () {
        static thread_local int32_t value = 1;
        mutation m(s, pkey);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), gc_clock::now().time_since_epoch().count());
        return m;
    }();
    auto sst = make_sstable_containing(sst_gen, {std::move(row_mut)}).get();
    cf->add_sstable_and_update_cache(sst).get();
    assert_table_sstable_count(cf, 1);

    auto deletion_mut = [&] () {
        mutation m(s, pkey);
        tombstone tomb(gc_clock::now().time_since_epoch().count(), gc_clock::now());
        m.partition().apply(tomb);
        return m;
    }();
    cf->apply(deletion_mut);

    cf->compact_all_sstables(tasks::make_empty_task_info()).get();
    assert_table_sstable_count(cf, 1);
    auto new_sst = *(cf->get_sstables()->begin());
    BOOST_REQUIRE(new_sst->generation() != sst->generation());
    assert_that(sstable_reader(new_sst, s, env.make_reader_permit()))
            .produces(deletion_mut)
            .produces_end_of_stream();
}

SEASTAR_TEST_CASE(test_major_does_not_miss_data_in_memtable) {
    return test_env::do_with_async([](test_env& env) { test_major_does_not_miss_data_in_memtable_fn(env); });
}

SEASTAR_TEST_CASE(test_major_does_not_miss_data_in_memtable_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_major_does_not_miss_data_in_memtable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_major_does_not_miss_data_in_memtable_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_major_does_not_miss_data_in_memtable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

future<> run_controller_test(compaction::compaction_strategy_type compaction_strategy_type, test_env_config config = {}) {
    return test_env::do_with_async([compaction_strategy_type] (test_env& env) {
        /////////////
        // settings
        static constexpr float disk_memory_ratio = 78.125; /* AWS I3en is ~78.125 */
        static constexpr uint64_t available_memory_per_shard = 8'000'000'000; /* AWS I3en */
        static constexpr float target_disk_usage = 0.50;

        const uint64_t available_disk_size_per_shard = disk_memory_ratio * available_memory_per_shard;
        const uint64_t available_memory = available_memory_per_shard * 0.92; /* 8% is reserved for the OS */
        const uint64_t estimated_flush_size = double(available_memory) * 0.05; /* flush threshold is 5% of available shard mem */
        const uint64_t all_tables_disk_usage = double(available_disk_size_per_shard) * target_disk_usage;

        auto as = abort_source();

        auto task_manager = tasks::task_manager({}, as);
        auto stop_task_manager = deferred_stop(task_manager);
        compaction::compaction_manager::config cfg = {
            .compaction_sched_group = { default_scheduling_group() },
            .maintenance_sched_group = { default_scheduling_group() },
            .available_memory = available_memory,
        };
        auto manager = compaction::compaction_manager(std::move(cfg), as, task_manager);
        auto stop_manager = defer([&] noexcept {
            if (manager.is_running()) {
                manager.stop().get();
            } else {
                manager.get_task_manager_module().stop().get();
            }
        });

        auto add_sstable = [&env] (table_for_tests& t, uint64_t data_size, int level) {
            auto sst = env.make_sstable(t.schema());
            auto key = tests::generate_partition_key(t.schema()).key();
            sstables::test(sst).set_values_for_leveled_strategy(data_size, level, 0 /*max ts*/, key, key);
            SCYLLA_ASSERT(sst->data_size() == data_size);
            auto backlog_before = t.as_compaction_group_view().get_backlog_tracker().backlog(t.as_compaction_backlog_source());
            t->add_sstable_and_update_cache(sst).get();
            testlog.debug("\tNew sstable of size={} level={}; Backlog diff={};",
                          utils::pretty_printed_data_size(data_size), level,
                          t.as_compaction_group_view().get_backlog_tracker().backlog(t.as_compaction_backlog_source()) - backlog_before);
        };

        auto create_table = [&] () {
            auto cf = utils::UUID_gen::get_time_UUID();
            simple_schema ss{"ks", fmt::to_string(cf)};
            auto s = ss.schema();

            auto t = env.make_table_for_tests(s);
            t->start();
            t->set_compaction_strategy(compaction_strategy_type);
            return t;
        };

        const int fan_out = compaction_strategy_type == compaction::compaction_strategy_type::leveled ? compaction::leveled_manifest::leveled_fan_out : 4;

        auto get_size_for_tier = [&] (int tier) -> uint64_t {
            return std::pow(fan_out, tier) * estimated_flush_size;
        };
        auto get_total_tiers = [&] (uint64_t target_size) -> unsigned {
            double inv_log_n = 1.0f / std::log(fan_out);
            return std::ceil(std::log(double(target_size) / estimated_flush_size) * inv_log_n);
        };
        auto normalize_backlog = [&] (double backlog) -> double {
            return backlog / available_memory;
        };

        struct result {
            unsigned table_count;
            uint64_t per_table_max_disk_usage;
            double normalized_backlog;
        };
        std::vector<result> results;

        std::vector<unsigned> target_table_count_s = { 1, 2, 5, 10, 20 };
        for (auto target_table_count : target_table_count_s) {
            const uint64_t per_table_max_disk_usage = std::ceil(all_tables_disk_usage / target_table_count);

            testlog.info("Creating tables, with max size={}", utils::pretty_printed_data_size(per_table_max_disk_usage));

            std::vector<table_for_tests> tables;
            uint64_t tables_total_size = 0;

            for (uint64_t t_idx = 0, available_space = all_tables_disk_usage; available_space >= estimated_flush_size; t_idx++) {
                auto target_disk_usage = std::min(available_space, per_table_max_disk_usage);
                auto tiers = get_total_tiers(target_disk_usage);

                auto t = create_table();
                for (size_t tier_idx = 0; tier_idx < tiers; tier_idx++) {
                    auto tier_size = get_size_for_tier(tier_idx);
                    if (tier_size > available_space) {
                        break;
                    }
                    int level = compaction_strategy_type == compaction::compaction_strategy_type::leveled ? tier_idx : 0;
                    add_sstable(t, tier_size, level);
                    available_space -= std::min(available_space, uint64_t(tier_size));
                }

                auto table_size = t->get_stats().sstables_live_disk_space_used.on_disk;
                testlog.debug("T{}: {} tiers, with total size={}", t_idx, tiers, utils::pretty_printed_data_size(table_size));
                tables.push_back(t);
                tables_total_size += table_size;
            }
            testlog.debug("Created {} tables, with total size={}", tables.size(), utils::pretty_printed_data_size(tables_total_size));
            results.push_back(result{ tables.size(), per_table_max_disk_usage, normalize_backlog(manager.backlog()) });
            for (auto& t : tables) {
                t.stop().get();
            }
        }
        for (auto& r : results) {
            testlog.info("Tables={} with max size={} -> NormalizedBacklog={}", r.table_count, utils::pretty_printed_data_size(r.per_table_max_disk_usage), r.normalized_backlog);
            // Expect 0 backlog as tiers are all perfectly compacted
            // With LCS, the size of levels *set up by the test* can slightly exceed their target size,
            // so let's account for the microscopical amount of backlog returned.
            auto max_expected = compaction_strategy_type == compaction::compaction_strategy_type::leveled ? 0.4f : 0.0f;
            BOOST_REQUIRE(r.normalized_backlog <= max_expected);
        }
    }, std::move(config));
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_size_tiered) {
    return run_controller_test(compaction::compaction_strategy_type::size_tiered);
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_time_window) {
    return run_controller_test(compaction::compaction_strategy_type::time_window);
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_leveled) {
    return run_controller_test(compaction::compaction_strategy_type::leveled);
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_incremental) {
    return run_controller_test(compaction::compaction_strategy_type::incremental);
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_size_tiered_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return run_controller_test(compaction::compaction_strategy_type::size_tiered, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_time_window_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return run_controller_test(compaction::compaction_strategy_type::time_window, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_leveled_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return run_controller_test(compaction::compaction_strategy_type::leveled, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_TEST_CASE(simple_backlog_controller_test_incremental_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return run_controller_test(compaction::compaction_strategy_type::incremental, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(simple_backlog_controller_test_size_tiered_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return run_controller_test(compaction::compaction_strategy_type::size_tiered, test_env_config{.storage = make_test_object_storage_options("GS")});
}

SEASTAR_FIXTURE_TEST_CASE(simple_backlog_controller_test_time_window_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return run_controller_test(compaction::compaction_strategy_type::time_window, test_env_config{.storage = make_test_object_storage_options("GS")});
}

SEASTAR_FIXTURE_TEST_CASE(simple_backlog_controller_test_leveled_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return run_controller_test(compaction::compaction_strategy_type::leveled, test_env_config{.storage = make_test_object_storage_options("GS")});
}

SEASTAR_FIXTURE_TEST_CASE(simple_backlog_controller_test_incremental_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return run_controller_test(compaction::compaction_strategy_type::incremental, test_env_config{.storage = make_test_object_storage_options("GS")});
}

void test_compaction_strategy_cleanup_method_fn(test_env& env, size_t all_files = 64) {
    // Half the files, so a full size tier splits into two jobs.
    const unsigned max_threshold = all_files / 2;

    auto get_cleanup_jobs = [&env, all_files, max_threshold] (compaction::compaction_strategy_type compaction_strategy_type,
                                                std::map<sstring, sstring> strategy_options = {},
                                                const api::timestamp_clock::duration step_base = 0ms,
                                                unsigned sstable_level = 0) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "test_compaction_strategy_cleanup_method")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", int32_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        builder.set_compaction_strategy(compaction_strategy_type);
        builder.set_compaction_strategy_options(std::move(strategy_options));
        builder.set_max_compaction_threshold(max_threshold);
        auto s = builder.build();

        auto _ = env.tempdir().make_sweeper();
        auto keys = tests::generate_partition_keys(all_files, s);

        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto sst_gen = env.make_sst_factory(s);

        using namespace std::chrono;
        auto now = gc_clock::now().time_since_epoch() + duration_cast<microseconds>(seconds(tests::random::get_int(0, 3600*24)));
        auto next_timestamp = [&now] (microseconds step) mutable -> api::timestamp_type {
            return (now + step).count();
        };
        auto make_mutation = [&] (unsigned pkey_idx, api::timestamp_type ts) {
            mutation m(s, keys[pkey_idx]);
            auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(1)});
            m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(1)), ts);
            return m;
        };

        std::vector<sstables::shared_sstable> candidates(all_files);
        parallel_for_each(std::views::iota(size_t(0), all_files), [&](size_t i) -> future<> {
            auto current_step = duration_cast<microseconds>(step_base) * i;
            auto sst = co_await make_sstable_containing(sst_gen, {make_mutation(i, next_timestamp(current_step))});
            // Cleanup operates on existing data, so the sstables are not expected to have been
            // recently written. This is required so that tiny sstables, i.e. those smaller than
            // min_sstable_size, are placed into the same size tier by the strategy.
            sstables::test(sst).set_data_file_write_time(db_clock::now() - std::chrono::hours(2));
            sst->set_sstable_level(sstable_level);
            candidates[i] = std::move(sst);
        }).get();

        auto strategy = cf->get_compaction_strategy();
        auto jobs = strategy.get_cleanup_compaction_jobs(cf.as_compaction_group_view(), candidates);
        return std::make_pair(std::move(candidates), std::move(jobs));
    };

    auto run_cleanup_strategy_test = [&] (compaction::compaction_strategy_type compaction_strategy_type, size_t per_job_files, auto&&... args) {
        testlog.info("Running cleanup test for strategy type {}", compaction::compaction_strategy::name(compaction_strategy_type));
        size_t target_job_count = all_files / per_job_files;
        auto [candidates, descriptors] = get_cleanup_jobs(compaction_strategy_type, std::forward<decltype(args)>(args)...);
        testlog.info("get_cleanup_jobs() returned {} descriptors; expected={}", descriptors.size(), target_job_count);
        BOOST_REQUIRE(descriptors.size() == target_job_count);
        auto generations = candidates | std::views::transform(std::mem_fn(&sstables::sstable::generation)) | std::ranges::to<std::unordered_set<generation_type>>();
        auto check_desc = [&] (const auto& desc) {
            BOOST_REQUIRE(desc.sstables.size() == per_job_files);
            for (auto& sst: desc.sstables) {
                BOOST_REQUIRE(generations.erase(sst->generation()));
            }
        };
        for (auto& desc : descriptors) {
            check_desc(desc);
        }
    };

    // STCS: Check that 2 jobs are returned for a size tier containing 2x more files than max threshold.
    run_cleanup_strategy_test(compaction::compaction_strategy_type::size_tiered, max_threshold);

    // Default implementation: check that it will return one job for each file
    run_cleanup_strategy_test(compaction::compaction_strategy_type::null, 1);

    // TWCS: Check that it will return one job for each time window
    std::map<sstring, sstring> twcs_opts = {
        {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS"},
        {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1"},
    };
    run_cleanup_strategy_test(compaction::compaction_strategy_type::time_window, 1, std::move(twcs_opts), 1h);

    const std::map<sstring, sstring> empty_opts;
    // LCS: Check that 2 jobs are returned for all similar-sized files in level 0.
    run_cleanup_strategy_test(compaction::compaction_strategy_type::leveled, max_threshold, empty_opts, 0ms, 0);
    // LCS: Check that 1 jobs is returned for all non-overlapping files in level 1, as incremental compaction can be employed
    // to limit memory usage and space requirement.
    run_cleanup_strategy_test(compaction::compaction_strategy_type::leveled, all_files, empty_opts, 0ms, 1);

    // ICS: Check that 2 jobs are returned for a size tier containing 2x more files (single-fragment runs) than max threshold.
    run_cleanup_strategy_test(compaction::compaction_strategy_type::incremental, max_threshold);
}

SEASTAR_TEST_CASE(test_compaction_strategy_cleanup_method) {
    return test_env::do_with_async([](test_env& env) { test_compaction_strategy_cleanup_method_fn(env); });
}

SEASTAR_TEST_CASE(test_compaction_strategy_cleanup_method_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_compaction_strategy_cleanup_method_fn(env, 8); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_compaction_strategy_cleanup_method_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_compaction_strategy_cleanup_method_fn(env, 8); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void test_large_partition_splitting_on_compaction_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "test_large_partition_splitting_on_compaction")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compressor_params(compression_parameters::no_compression());
    builder.set_gc_grace_seconds(0); // Don't purge any tombstone
    auto s = builder.build();

    using namespace std::chrono;
    auto next_timestamp = [] (std::chrono::seconds step = 0s) {
        return (gc_clock::now().time_since_epoch() + duration_cast<microseconds>(step)).count();
    };
    auto sst_gen = env.make_sst_factory(s);
    auto pkey = tests::generate_partition_key(s);
    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);

    auto get_next_ckey = [&] {
        static thread_local int32_t row_value = 1;
        return clustering_key::from_exploded(*s, {int32_type->decompose(row_value++)});
    };

    auto make_row = [&] () {
        mutation m(s, pkey);
        auto c_key = get_next_ckey();
        // Use a step to make sure that rows aren't covered by tombstone.
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(0)), next_timestamp(seconds(3600)));
        return m;
    };

    auto make_open_ended_range_tombstone = [&] () {
        mutation m(s, pkey);
        tombstone tomb(api::new_timestamp(), gc_clock::now());
        auto start_key = get_next_ckey();
        auto start_bound = bound_view(start_key, bound_kind::incl_start);
        auto end_bound = bound_view::top();
        range_tombstone rt(start_bound,
                end_bound,
                tomb);
        m.partition().apply_delete(*s, std::move(rt));
        return m;
    };

    auto deletion_mut = [&] () {
        mutation m(s, pkey);
        tombstone tomb(next_timestamp(), gc_clock::now());
        m.partition().apply(tomb);
        return m;
    }();

    utils::chunked_vector<mutation> mutations;
    static constexpr size_t rows = 20;
    mutations.reserve(1 + rows);
    mutations.push_back(std::move(deletion_mut));

    for (size_t i = 0; i < rows; i++) {
        mutations.push_back(make_row());
        mutations.push_back(make_open_ended_range_tombstone());
    }

    auto sst = make_sstable_containing(sst_gen, std::move(mutations)).get();

    auto desc = compaction::compaction_descriptor({ sst });
    // With max_sstable_bytes of 1, we'll perform the splitting of the partition as soon as possible.
    desc.max_sstable_bytes = 1;
    desc.can_split_large_partition = true;
    // Set block size to 1, so promoted index is generated for every row written, allowing the split to happen as soon as possible.
    env.manager().set_promoted_index_block_size(1);

    auto ret = compact_sstables(env, std::move(desc), cf, sst_gen, replacer_fn_no_op(), can_purge_tombstones::no).get();

    testlog.info("Large partition splitting on compaction created {} sstables", ret.new_sstables.size());
    BOOST_REQUIRE(ret.new_sstables.size() > 1);

    sstable_run sst_run;

    std::optional<range_tombstone_entry> last_rt;
    std::optional<position_in_partition> last_pos;
    position_in_partition::tri_compare pos_tri_cmp(*s);

    for (auto& sst : ret.new_sstables) {
        sst = env.reusable_sst(sst).get();
        BOOST_REQUIRE(sst->may_have_partition_tombstones());

        auto reader = sstable_reader(sst, s, env.make_reader_permit());

        mutation_opt m = read_mutation_from_mutation_reader(reader).get();
        BOOST_REQUIRE(m);
        BOOST_REQUIRE(m->decorated_key().equal(*s, pkey));
        // ASSERT that partition tobmstone is replicated to every fragment.
        BOOST_REQUIRE(m->partition().partition_tombstone());
        auto rows = m->partition().clustered_rows();
        BOOST_REQUIRE(rows.calculate_size() >= 1);
        auto& row = rows.begin()->row();
        auto& cells = row.cells();
        BOOST_REQUIRE_EQUAL(cells.size(), 1);
        auto& cdef = *s->get_column_definition("value");
        BOOST_REQUIRE(cells.cell_at(cdef.id).as_atomic_cell(cdef).is_live());

        testlog.info("SSTable of generation {} has position range [{}, {}]", sst->generation(), sst->first_partition_first_position(), sst->last_partition_last_position());

        // Check that if we split partition with active range tombstone, check we will issue properly
        // the end bound in fragment A and re-emit it as start bound in fragment B.
        // Fragment A will contain range [r1, r2]
        // And fragment B will contain range (r2, ...]
        // assuming the split happened when last position was r2.
        auto& current_first_rt = *m->partition().row_tombstones().begin();
        if (auto previous_last_rt = std::exchange(last_rt, *m->partition().row_tombstones().rbegin())) {
            testlog.info("\tprevious last rt's end bound: {}", previous_last_rt->end_bound());
            testlog.info("\tcurrent first rt's start bound: {}", current_first_rt.start_bound());
            BOOST_REQUIRE(previous_last_rt->end_bound().prefix() == current_first_rt.start_bound().prefix());
            BOOST_REQUIRE(previous_last_rt->end_bound().kind() == bound_kind::incl_end);
            BOOST_REQUIRE(current_first_rt.start_bound().kind() == bound_kind::excl_start);
        }
        const auto& current_first_pos = sst->first_partition_first_position();
        if (auto previous_last_pos = std::exchange(last_pos, sst->last_partition_last_position())) {
            testlog.info("\tprevious last pos: {}", previous_last_pos);
            testlog.info("\tcurrent first pos: {}", current_first_pos);
            BOOST_REQUIRE(pos_tri_cmp(*previous_last_pos, current_first_pos) == 0);
        }

        BOOST_REQUIRE(!(reader)().get());

        reader.close().get();

        // CHECK that all fragments generated by compaction are disjoint.
        BOOST_REQUIRE(sst_run.insert(sst) == true);
    }

}

SEASTAR_TEST_CASE(test_large_partition_splitting_on_compaction) {
    return test_env::do_with_async([](test_env& env) { test_large_partition_splitting_on_compaction_fn(env); });
}

SEASTAR_TEST_CASE(test_large_partition_splitting_on_compaction_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_large_partition_splitting_on_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_large_partition_splitting_on_compaction_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_large_partition_splitting_on_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void check_table_sstable_set_includes_maintenance_sstables_fn(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    auto pks = ss.make_pkeys(1);

    auto mut1 = mutation(s, pks[0]);
    mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
    auto sst = make_sstable_containing(env.make_sstable(s), {std::move(mut1)}).get();

    auto cf = env.make_table_for_tests(s);
    auto close_cf = deferred_stop(cf);

    cf->add_sstable_and_update_cache(sst, sstables::offstrategy::yes).get();

    BOOST_REQUIRE(cf->get_sstable_set().all()->size() == 1);
    BOOST_REQUIRE(cf->get_sstable_set().size() == 1);
}

SEASTAR_TEST_CASE(check_table_sstable_set_includes_maintenance_sstables) {
    return test_env::do_with_async([](test_env& env) { check_table_sstable_set_includes_maintenance_sstables_fn(env); });
}

SEASTAR_TEST_CASE(check_table_sstable_set_includes_maintenance_sstables_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { check_table_sstable_set_includes_maintenance_sstables_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(check_table_sstable_set_includes_maintenance_sstables_gcs,
                          gcs_fixture,
                          *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { check_table_sstable_set_includes_maintenance_sstables_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

// Without commit aba475fe1d24d5c, scylla will fail miserably (either with abort or segfault; depends on the version).
void compaction_manager_stop_and_drain_race_fn(test_env& env) {
    abort_source as;

    auto cfg = compaction::compaction_manager::config{ .available_memory = 1 };
    auto task_manager = tasks::task_manager({}, as);
    auto stop_task_manager = deferred_stop(task_manager);
    auto cm = compaction::compaction_manager(cfg, as, task_manager);
    auto stop_cm = deferred_stop(cm);
    cm.enable();

    testlog.info("requesting abort");
    as.request_abort();

    testlog.info("draining compaction manager");
    cm.drain().get();

    testlog.info("stopping compaction manager");
    stop_cm.stop_now();
}

SEASTAR_TEST_CASE(compaction_manager_stop_and_drain_race_test) {
    return test_env::do_with_async([](test_env& env) { compaction_manager_stop_and_drain_race_fn(env); });
}

SEASTAR_TEST_CASE(compaction_manager_stop_and_drain_race_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compaction_manager_stop_and_drain_race_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(compaction_manager_stop_and_drain_race_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compaction_manager_stop_and_drain_race_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void test_print_shared_sstables_vector_fn(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    auto pks = ss.make_pkeys(2);
    auto sst_gen = env.make_sst_factory(s);

    std::vector<sstables::shared_sstable> ssts(2);

    auto mut0 = mutation(s, pks[0]);
    mut0.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
    ssts[0] = make_sstable_containing(sst_gen, {std::move(mut0)}).get();

    auto mut1 = mutation(s, pks[1]);
    mut1.partition().apply_insert(*s, ss.make_ckey(1), ss.new_timestamp());
    ssts[1] = make_sstable_containing(sst_gen, {std::move(mut1)}).get();

    std::string msg = seastar::format("{}", ssts);
    for (const auto& sst : ssts) {
        auto gen_str = format("{}", sst->generation());
        BOOST_REQUIRE(msg.find(gen_str) != std::string::npos);
    }
}

SEASTAR_TEST_CASE(test_print_shared_sstables_vector) {
    return test_env::do_with_async([](test_env& env) { test_print_shared_sstables_vector_fn(env); });
}

SEASTAR_TEST_CASE(test_print_shared_sstables_vector_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { test_print_shared_sstables_vector_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_print_shared_sstables_vector_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { test_print_shared_sstables_vector_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void tombstone_gc_disabled_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "tombstone_purge")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(0);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto compact = [&, s] (bool tombstone_gc_enabled, bool update_tomb_gc_during_compaction, std::vector<shared_sstable> all) -> std::vector<shared_sstable> {
        auto t = env.make_table_for_tests(s);
        auto my_sst_gen = sst_gen;
        if (update_tomb_gc_during_compaction) {
            // update tombstone_gc setting after compaction was initialized,
            // when it creates the first output SSTable, to stress the
            // ability of tombstone gc update taking immediate effect
            // even on ongoing compactions.
            my_sst_gen = [&] () -> sstables::shared_sstable {
                t.set_tombstone_gc_enabled(tombstone_gc_enabled);
                return sst_gen();
            };
        } else {
            t.set_tombstone_gc_enabled(tombstone_gc_enabled);
        }
        auto stop = deferred_stop(t);
        for (auto& sst : all) {
            column_family_test(t).add_sstable(sst).get();
        }
        return compact_sstables(env, compaction::compaction_descriptor(all), t, my_sst_gen).get().new_sstables;
    };

    auto next_timestamp = [] {
        static thread_local api::timestamp_type next = 1;
        return next++;
    };

    auto make_insert = [&] (partition_key key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), next_timestamp());
        return m;
    };

    auto make_delete = [&] (partition_key key) {
        mutation m(s, key);
        tombstone tomb(next_timestamp(), gc_clock::now());
        m.partition().apply(tomb);
        return m;
    };

    auto alpha = partition_key::from_exploded(*s, {to_bytes("alpha")});
    auto beta = partition_key::from_exploded(*s, {to_bytes("beta")});

    auto perform_tombstone_gc_test = [&] (bool tombstone_gc_enabled) {
        auto mut1 = make_insert(alpha);
        auto mut2 = make_delete(alpha);
        auto mut3 = make_insert(beta);

        auto sst1 = make_sstable_containing(sst_gen, {mut1}).get();
        auto sst2 = make_sstable_containing(sst_gen, {mut2, mut3}).get();

        forward_jump_clocks(std::chrono::seconds(1));

        auto do_perform_tombstone_gc_test = [&] (bool update_tomb_gc_during_compaction) {
            auto result = compact(tombstone_gc_enabled, update_tomb_gc_during_compaction, {sst1, sst2});
            BOOST_REQUIRE_EQUAL(1, result.size());

            std::set<mutation, mutation_decorated_key_less_comparator> sorted_mut;
            sorted_mut.insert(mut2);
            sorted_mut.insert(mut3);

            auto r = assert_that(sstable_reader(result[0], s, env.make_reader_permit()));
            for (auto&& mut: sorted_mut) {
                bool is_tombstone = bool(mut.partition().partition_tombstone());
                // if tombstone compaction is enabled, expired tombstone is purged
                if (is_tombstone && tombstone_gc_enabled) {
                    continue;
                }
                r.produces(mut);
            }
            r.produces_end_of_stream();
        };

        do_perform_tombstone_gc_test(false);
        do_perform_tombstone_gc_test(true);
    };

    perform_tombstone_gc_test(false);
    perform_tombstone_gc_test(true);
}

SEASTAR_TEST_CASE(tombstone_gc_disabled_test) {
    return test_env::do_with_async([](test_env& env) { tombstone_gc_disabled_fn(env); });
}

SEASTAR_TEST_CASE(tombstone_gc_disabled_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { tombstone_gc_disabled_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(tombstone_gc_disabled_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { tombstone_gc_disabled_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

// Check that tombstone newer than grace period won't trigger bloom filter check
// against uncompacting sstable, during compaction.

void compaction_optimization_to_avoid_bloom_filter_checks_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "tombstone_purge")
        .with_column("id", utf8_type, column_kind::partition_key)
        .with_column("value", int32_type);
    builder.set_gc_grace_seconds(10000);
    auto s = builder.build();
    auto sst_gen = env.make_sst_factory(s);

    auto compact = [&, s] (std::vector<shared_sstable> all, std::vector<shared_sstable> c) -> compaction::compaction_result {
        auto t = env.make_table_for_tests(s);
        t->disable_auto_compaction().get();
        auto stop = deferred_stop(t);
        for (auto& sst : all) {
            column_family_test(t).add_sstable(sst).get();
        }
        auto desc = compaction::compaction_descriptor(std::move(c));
        desc.enable_garbage_collection(t->get_sstable_set());
        return compact_sstables(env, std::move(desc), t, sst_gen).get();
    };

    auto make_insert = [&] (partition_key key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), api::new_timestamp());
        return m;
    };
    auto make_delete = [&] (partition_key key) {
        mutation m(s, key);
        tombstone tomb(api::new_timestamp(), gc_clock::now());
        m.partition().apply(tomb);
        return m;
    };

    auto uncompacting = make_sstable_containing(sst_gen, { make_insert(partition_key::from_exploded(*s, {to_bytes("pk1")}) )}).get();
    auto compacting = make_sstable_containing(sst_gen, { make_delete(partition_key::from_exploded(*s, {to_bytes("pk1")}) )}).get();

    auto result = compact({uncompacting, compacting}, {compacting});
    BOOST_REQUIRE_EQUAL(1, result.new_sstables.size());
    BOOST_REQUIRE_EQUAL(0, result.stats.bloom_filter_checks);

    forward_jump_clocks(std::chrono::seconds(s->gc_grace_seconds()) + 1s);

    result = compact({uncompacting, compacting}, {compacting});
    BOOST_REQUIRE_EQUAL(1, result.new_sstables.size());
    BOOST_REQUIRE_EQUAL(1, result.stats.bloom_filter_checks);
}

SEASTAR_TEST_CASE(compaction_optimization_to_avoid_bloom_filter_checks) {
    return test_env::do_with_async([](test_env& env) { compaction_optimization_to_avoid_bloom_filter_checks_fn(env); });
}

SEASTAR_TEST_CASE(compaction_optimization_to_avoid_bloom_filter_checks_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { compaction_optimization_to_avoid_bloom_filter_checks_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(compaction_optimization_to_avoid_bloom_filter_checks_gcs,
                          gcs_fixture,
                          *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { compaction_optimization_to_avoid_bloom_filter_checks_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

static future<> run_incremental_compaction_test(sstables::offstrategy offstrategy, std::function<future<>(table_for_tests&, compaction::owned_ranges_ptr)> run_compaction, test_env_config cfg = {}) {
    return test_env::do_with_async([run_compaction = std::move(run_compaction), offstrategy] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "test")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type);
        builder.set_gc_grace_seconds(10000);
        builder.set_compaction_strategy(compaction::compaction_strategy_type::leveled);
        std::map<sstring, sstring> opts = {
            { "sstable_size_in_mb", "0" }, // makes sure that every mutation produces one fragment, to trigger incremental compaction
        };
        builder.set_compaction_strategy_options(std::move(opts));
        auto s = builder.build();
        auto sst_gen = env.make_sst_factory(s);

        auto make_insert = [&] (partition_key key) {
            mutation m(s, key);
            m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), api::new_timestamp());
            return m;
        };

        std::vector<utils::observer<sstable&>> observers;
        std::vector<shared_sstable> ssts;
        size_t sstables_closed = 0;
        size_t sstables_closed_during_cleanup = 0;
        const size_t sstables_nr = s->max_compaction_threshold() * 2;

        dht::token_range_vector owned_token_ranges;

        std::set<mutation, mutation_decorated_key_less_comparator> merged;
        for (unsigned i = 0; i < sstables_nr * 2; i++) {
            merged.insert(make_insert(partition_key::from_exploded(*s, {to_bytes(to_sstring(i))})));
        }

        std::unordered_set<sstables::generation_type> gens; // input sstable generations
        run_id run_identifier = run_id::create_random_id();

        // Pre-extract mutation pairs for parallel SSTable creation
        std::vector<std::pair<mutation, mutation>> mutation_pairs;
        mutation_pairs.reserve(sstables_nr);
        auto merged_it = merged.begin();
        for (unsigned i = 0; i < sstables_nr; i++) {
            auto mut1 = std::move(*merged_it);
            merged_it++;
            auto mut2 = std::move(*merged_it);
            merged_it++;
            mutation_pairs.emplace_back(std::move(mut1), std::move(mut2));
        }

        ssts.resize(sstables_nr);
        parallel_for_each(std::views::iota(size_t(0), sstables_nr), [&](size_t i) -> future<> {
            ssts[i] = co_await make_sstable_containing(sst_gen, {
                std::move(mutation_pairs[i].first),
                std::move(mutation_pairs[i].second)
            });
            sstables::test(ssts[i]).set_run_identifier(run_identifier);
            ssts[i]->set_sstable_level(offstrategy ? 0 : 1);
        }).get();

        for (unsigned i = 0; i < sstables_nr; i++) {
            owned_token_ranges.push_back(dht::token_range::make_singular(ssts[i]->get_last_decorated_key().token()));
            gens.insert(ssts[i]->generation());
        }

        size_t last_input_sstable_count = sstables_nr;
        auto t = env.make_table_for_tests(s);
        {
            auto& cm = t->get_compaction_manager();
            auto stop = deferred_stop(t);
            t->disable_auto_compaction().get();
            const dht::token_range_vector empty_owned_ranges;
            for (auto&& sst : ssts) {
                t->add_sstable_and_update_cache(sst, offstrategy).get();
                testlog.info("run id {}, refcount = {}", sst->run_identifier(), sst->use_count());
                observers.push_back(sst->add_on_closed_handler([&] (sstable& sst) mutable {
                    auto sstables = t->get_sstables();
                    auto input_sstable_count = std::count_if(sstables->begin(), sstables->end(), [&] (const shared_sstable& sst) {
                        return gens.count(sst->generation());
                    });

                    testlog.info("Closing sstable of generation {}, table set size: {}", sst.generation(), input_sstable_count);
                    sstables_closed++;
                    if (std::cmp_less(input_sstable_count, last_input_sstable_count)) {
                        sstables_closed_during_cleanup++;
                        last_input_sstable_count = input_sstable_count;
                    }
                }));
            }
            ssts = {}; // releases references
            auto owned_ranges_ptr = make_lw_shared<const dht::token_range_vector>(std::move(owned_token_ranges));
            run_compaction(t, std::move(owned_ranges_ptr)).get();
            BOOST_REQUIRE(cm.sstables_requiring_cleanup(t->try_get_compaction_group_view_with_static_sharding()).empty());
            testlog.info("Cleanup has finished");
        }

        while (sstables_closed != sstables_nr) {
            yield().get();
        }

        testlog.info("Closed sstables {}, Closed during cleanup {}", sstables_closed, sstables_closed_during_cleanup);

        BOOST_REQUIRE(sstables_closed == sstables_nr);
        BOOST_REQUIRE(sstables_closed_during_cleanup >= sstables_nr / 2);
    }, std::move(cfg));
}

SEASTAR_TEST_CASE(cleanup_incremental_compaction_test) {
    return run_incremental_compaction_test(sstables::offstrategy::no, [](table_for_tests& t, compaction::owned_ranges_ptr owned_ranges) -> future<> {
        return t->perform_cleanup_compaction(std::move(owned_ranges), tasks::make_empty_task_info());
    });
}

SEASTAR_TEST_CASE(cleanup_incremental_compaction_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return run_incremental_compaction_test(
        sstables::offstrategy::no,
        [](table_for_tests& t, compaction::owned_ranges_ptr owned_ranges) -> future<> {
            return t->perform_cleanup_compaction(std::move(owned_ranges), tasks::make_empty_task_info());
        },
        test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(cleanup_incremental_compaction_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return run_incremental_compaction_test(
        sstables::offstrategy::no,
        [](table_for_tests& t, compaction::owned_ranges_ptr owned_ranges) -> future<> {
            return t->perform_cleanup_compaction(std::move(owned_ranges), tasks::make_empty_task_info());
        },
        test_env_config{.storage = make_test_object_storage_options("GS")});
}

SEASTAR_TEST_CASE(offstrategy_incremental_compaction_test) {
    return run_incremental_compaction_test(sstables::offstrategy::yes, [] (table_for_tests& t, compaction::owned_ranges_ptr owned_ranges) -> future<> {
        bool performed = co_await t->perform_offstrategy_compaction(tasks::make_empty_task_info());
        BOOST_REQUIRE(performed);
    });
}

SEASTAR_TEST_CASE(offstrategy_incremental_compaction_s3_test, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return run_incremental_compaction_test(
        sstables::offstrategy::yes,
        [](table_for_tests& t, compaction::owned_ranges_ptr owned_ranges) -> future<> {
            bool performed = co_await t->perform_offstrategy_compaction(tasks::make_empty_task_info());
            BOOST_REQUIRE(performed);
        },
        test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(offstrategy_incremental_compaction_gcs_test, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return run_incremental_compaction_test(
        sstables::offstrategy::yes,
        [](table_for_tests& t, compaction::owned_ranges_ptr owned_ranges) -> future<> {
            bool performed = co_await t->perform_offstrategy_compaction(tasks::make_empty_task_info());
            BOOST_REQUIRE(performed);
        },
        test_env_config{.storage = make_test_object_storage_options("GS")});
}

void cleanup_during_offstrategy_incremental_compaction_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(10000);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::leveled);
    std::map<sstring, sstring> opts = {
        { "sstable_size_in_mb", "0" }, // makes sure that every mutation produces one fragment, to trigger incremental compaction
    };
    builder.set_compaction_strategy_options(std::move(opts));
    auto s = builder.build();
    auto sst_gen = env.make_sst_factory(s);

    auto make_insert = [&] (partition_key key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), api::new_timestamp());
        return m;
    };

    std::vector<shared_sstable> ssts;
    size_t sstables_closed = 0;
    size_t sstables_deleted = 0;
    std::vector<sstring> deleted_filenames;
    static constexpr size_t sstables_nr = 10;

    dht::token_range_vector owned_token_ranges;

    std::set<mutation, mutation_decorated_key_less_comparator> merged;
    for (unsigned i = 0; i < sstables_nr * 2; i++) {
        merged.insert(make_insert(partition_key::from_exploded(*s, {to_bytes(to_sstring(i))})));
    }

    std::unordered_set<sstables::generation_type> gens; // input sstable generations

    // Pre-extract mutation pairs for parallel SSTable creation
    std::vector<std::pair<mutation, mutation>> mutation_pairs;
    mutation_pairs.reserve(sstables_nr);
    auto merged_it = merged.begin();
    for (unsigned i = 0; i < sstables_nr; i++) {
        auto mut1 = std::move(*merged_it);
        merged_it++;
        auto mut2 = std::move(*merged_it);
        merged_it++;
        mutation_pairs.emplace_back(std::move(mut1), std::move(mut2));
    }

    ssts.resize(sstables_nr);
    parallel_for_each(std::views::iota(size_t(0), sstables_nr), [&](size_t i) -> future<> {
        ssts[i] = co_await make_sstable_containing(sst_gen, {
            std::move(mutation_pairs[i].first),
            std::move(mutation_pairs[i].second)
        });
        sstables::test(ssts[i]).set_run_identifier(run_id::create_random_id());
        ssts[i]->set_sstable_level(0);
    }).get();

    for (unsigned i = 0; i < sstables_nr; i++) {
        owned_token_ranges.push_back(dht::token_range::make_singular(ssts[i]->get_last_decorated_key().token()));
        gens.insert(ssts[i]->generation());
    }

    // Build an independent storage instance so we can query for file/object
    // existence after all input sstables (and their owned per-sstable storage)
    // have been destroyed. component_fqn() and exists() derive the target path
    // from the sstable (dir/generation/schema/version) combined with the
    // storage's connection config (dir for local, bucket+location+client for
    // S3/GCS). Because env.make_storage(s) constructs an instance from the
    // same env storage options as the input sstables, it produces the same
    // paths and can query the same locations.
    auto owned_storage = env.make_storage(s);
    const storage& scylla_storage = *owned_storage;
    for (const auto& sst : ssts) {
        auto component_fqn = scylla_storage.component_fqn(*sst, component_type::Data);
        BOOST_REQUIRE_MESSAGE(scylla_storage.exists(component_fqn).get(),
            fmt::format("{} doesnt exist even before cleanup", component_fqn));
    }
    {
        auto t = env.make_table_for_tests(s);
        auto& cm = t->get_compaction_manager();
        std::vector<utils::observer<sstable&>> observers;
        // Signaled from the _on_closed handler below once every sstable has closed.
        // Neither this nor `observers` capture `t`, so both can safely stay connected
        // through t.stop()/~t below -- which is exactly where a straggling transient
        // sstable reference (held by compaction/table bookkeeping outside this
        // function's control) is expected to be dropped, firing a delayed _on_closed.
        seastar::condition_variable sstables_closed_cv;
        t->disable_auto_compaction().get();
        const dht::token_range_vector empty_owned_ranges;
        for (auto&& sst : ssts) {
            testlog.info("run id {}", sst->run_identifier());
            column_family_test(t).add_sstable(sst, sstables::offstrategy::yes).get();
            observers.push_back(sst->add_on_closed_handler([&] (sstable& sst) mutable {
                testlog.info("Closing sstable of generation {}", sst.generation());
                if (++sstables_closed == sstables_nr) {
                    sstables_closed_cv.signal();
                }
            }));
            observers.push_back(sst->add_on_delete_handler([&] (sstable& sst) mutable {
                // The _on_delete callback runs on the reactor (not in a seastar::thread),
                // so it must be purely synchronous. Just capture the fully-qualified
                // component path here and verify its actual removal later, via scylla_storage.exists().
                deleted_filenames.emplace_back(scylla_storage.component_fqn(sst, component_type::Data));
                sstables_deleted++;
            }));
        }
        auto owned_ranges_ptr = make_lw_shared<const dht::token_range_vector>(std::move(owned_token_ranges));
        t->perform_cleanup_compaction(std::move(owned_ranges_ptr), tasks::make_empty_task_info()).get();
        BOOST_REQUIRE(cm.sstables_requiring_cleanup(t->try_get_compaction_group_view_with_static_sharding()).empty());
        testlog.info("Cleanup has finished");
        ssts = {}; // release test-side references; remaining refs are dropped
                   // below, when the table/compaction manager tear down.
        // _on_delete is raised by sstable::unlink(), which every path to it awaits:
        // atomic_deletion::execute() during the compaction above, or close_files()
        // when the last reference goes away just now. Either way the callbacks have
        // already fired, so there is nothing to wait for -- and a deletion that never
        // happened must fail the test rather than spin here forever.
        BOOST_REQUIRE_EQUAL(sstables_deleted, sstables_nr);

        t.stop().get();

        // Unlike _on_delete, _on_closed is raised from sstable::close_files(), which only
        // runs once every shared_sstable reference has been dropped -- possibly only just
        // now, by the stop() above. Wait for it, event-driven and bounded, rather than
        // asserting immediately; a genuine regression still fails deterministically once
        // the timeout below elapses.
        using namespace std::chrono_literals;
        try {
            sstables_closed_cv.wait(10s, [&] { return sstables_closed == sstables_nr; }).get();
        } catch (const seastar::condition_variable_timed_out&) {
            // fall through to the assertion below for a clearer failure message
        }
    }

    testlog.info("Closed sstables {}, deleted {}", sstables_closed, sstables_deleted);

    BOOST_REQUIRE_EQUAL(sstables_closed, sstables_nr);

    // wipe() (invoked from unlink() during compaction's atomic deletion) only
    // marks the sstable for deletion: for filesystem_storage, it renames the
    // TOC to a temporary TOC, and for object_storage backends (S3/GCS), it
    // updates the registry entry of the sstable. The files or objects are
    // removed later by _storage->destroy(), which runs fire-and-forget from
    // sstables_manager::deactivate() when the last shared_sstable reference is
    // dropped. So `sstables_deleted == sstables_nr` (i.e., all _on_delete
    // callbacks fired) does not imply that the files or objects are gone.
    // Poll exists() with a bounded retry budget to let the fire-and-forget
    // destroy chain complete.
    using namespace std::chrono_literals;
    for (const auto& component_location : deleted_filenames) {
        for (int i = 0; i < 100 && scylla_storage.exists(component_location).get(); ++i) {
            seastar::sleep(10ms).get();
        }
        BOOST_REQUIRE_MESSAGE(!scylla_storage.exists(component_location).get(),
            fmt::format("{} still exists after cleanup", component_location));
    }
}

SEASTAR_TEST_CASE(cleanup_during_offstrategy_incremental_compaction_test) {
    return test_env::do_with_async([](test_env& env) { cleanup_during_offstrategy_incremental_compaction_fn(env); });
}

SEASTAR_TEST_CASE(cleanup_during_offstrategy_incremental_compaction_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { cleanup_during_offstrategy_incremental_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(cleanup_during_offstrategy_incremental_compaction_test_gcs,
                          gcs_fixture,
                          *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { cleanup_during_offstrategy_incremental_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

future<> test_sstables_excluding_staging_correctness(test_env_config cfg) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto pks = ss.make_pkeys(2);

        auto make_mut = [&] (auto pkey) {
            auto mut1 = mutation(s, pkey);
            mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
            return mut1;
        };
        std::set<mutation, mutation_decorated_key_less_comparator> sorted_muts;
        sorted_muts.insert(make_mut(pks[0]));
        sorted_muts.insert(make_mut(pks[1]));

        auto t = env.make_table_for_tests(s);
        auto close_t = deferred_stop(t);

        auto sst_gen = env.make_sst_factory(s);

        auto staging_sst = make_sstable_containing(sst_gen, {*sorted_muts.begin()}).get();
        staging_sst->change_state(sstables::sstable_state::staging).get();
        BOOST_REQUIRE(staging_sst->requires_view_building());

        auto regular_sst = make_sstable_containing(sst_gen, {*sorted_muts.rbegin()}).get();

        t->add_sstable_and_update_cache(staging_sst).get();
        t->add_sstable_and_update_cache(regular_sst).get();

        {
            testlog.info("table::as_mutation_source_excluding_staging()");
            auto ms_excluding_staging = t->as_mutation_source_excluding_staging();
            assert_that(ms_excluding_staging.make_mutation_reader(s, env.make_reader_permit(), query::full_partition_range))
                .produces(*sorted_muts.rbegin())
                .produces_end_of_stream();
        }

        {
            testlog.info("table::as_mutation_source()");
            auto ms_inclusive = t->as_mutation_source();
            assert_that(ms_inclusive.make_mutation_reader(s, env.make_reader_permit(), query::full_partition_range))
                    .produces(*sorted_muts.begin())
                    .produces(*sorted_muts.rbegin())
                    .produces_end_of_stream();
        }
    }, std::move(cfg));
}

SEASTAR_TEST_CASE(test_sstables_excluding_staging_correctness_local) {
    return test_sstables_excluding_staging_correctness({});
}

SEASTAR_TEST_CASE(test_sstables_excluding_staging_correctness_s3,
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_sstables_excluding_staging_correctness({ .storage = make_test_object_storage_options("S3") });
}

SEASTAR_FIXTURE_TEST_CASE(test_sstables_excluding_staging_correctness_gs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_sstables_excluding_staging_correctness({ .storage = make_test_object_storage_options("GS") });
}

// Reproducer for https://github.com/scylladb/scylladb/issues/15726.

void produces_optimal_filter_by_estimating_correctly_partitions_per_sstable_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_compressor_params(compression_parameters::no_compression());
    auto s = builder.build();
    auto sst_gen = env.make_sst_factory(s);

    auto compact = [&, s] (std::vector<shared_sstable> c, uint64_t max_size) -> compaction::compaction_result {
        auto t = env.make_table_for_tests(s);
        auto stop = deferred_stop(t);
        t->disable_auto_compaction().get();
        auto desc = compaction::compaction_descriptor(std::move(c));
        desc.max_sstable_bytes = max_size;
        return compact_sstables(env, std::move(desc), t, sst_gen).get();
    };

    auto make_insert = [&] (partition_key key) {
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), api::new_timestamp());
        return m;
    };

    const sstring shared_key_prefix = "832193982198319823hsdjahdashjdsa81923189381931829sdajidjkas812938219jdsalljdadsajk319820";

    utils::chunked_vector<mutation> muts;
    constexpr int keys = 200;
    muts.reserve(keys);
    for (auto i = 0; i < keys; i++) {
        muts.push_back(make_insert(partition_key::from_exploded(*s, {to_bytes(shared_key_prefix + to_sstring(i))})));
    }
    auto sst = make_sstable_containing(sst_gen, std::move(muts)).get();

    testlog.info("index size: {}, data_size: {}", sst->index_size(), sst->ondisk_data_size());

    uint64_t max_sstable_size = std::ceil(double(sst->ondisk_data_size()) / 10);
    auto ret = compact({sst}, max_sstable_size);

    uint64_t partitions_per_sstable = keys / ret.new_sstables.size();
    auto filter = utils::i_filter::get_filter(partitions_per_sstable, s->bloom_filter_fp_chance(), utils::filter_format::m_format);

    auto comp = ret.new_sstables.front()->get_open_info().get();

    // Filter for SSTable generated cannot be lower than the one expected
    testlog.info("filter size: actual={}, expected>={}", comp.components->filter->memory_size(), filter->memory_size());
    BOOST_REQUIRE(comp.components->filter->memory_size() >= filter->memory_size());
}

SEASTAR_TEST_CASE(produces_optimal_filter_by_estimating_correctly_partitions_per_sstable) {
    return test_env::do_with_async([](test_env& env) { produces_optimal_filter_by_estimating_correctly_partitions_per_sstable_fn(env); });
}

SEASTAR_TEST_CASE(produces_optimal_filter_by_estimating_correctly_partitions_per_sstable_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { produces_optimal_filter_by_estimating_correctly_partitions_per_sstable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(produces_optimal_filter_by_estimating_correctly_partitions_per_sstable_gcs,
                          gcs_fixture,
                          *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { produces_optimal_filter_by_estimating_correctly_partitions_per_sstable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void splitting_compaction_fn(test_env& env) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "twcs_splitting")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    auto s = builder.build();

    auto sst_gen = env.make_sst_factory(s);

    auto next_timestamp = [] (auto step) {
        using namespace std::chrono;
        return (api::timestamp_clock::now().time_since_epoch() - duration_cast<microseconds>(step)).count();
    };

    auto make_insert = [&] (const dht::decorated_key& key, api::timestamp_clock::duration step) {
        static thread_local int32_t value = 1;

        mutation m(s, key);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_timestamp(step));
        return m;
    };

    auto keys = tests::generate_partition_keys(100, s);
    utils::chunked_vector<mutation> muts;

    muts.reserve(keys.size() * 2);
    for (auto& k : keys) {
        muts.push_back(make_insert(k, 0ms));
        muts.push_back(make_insert(k, 720h));
    }

    auto t = env.make_table_for_tests(s);
    auto close_table = deferred_stop(t);
    t->start();

    auto input = make_sstable_containing(sst_gen, std::move(muts)).get();

    std::unordered_set<int64_t> groups;
    auto classify_fn = [&groups] (dht::token t) -> mutation_writer::token_group_id {
        auto r = dht::compaction_group_of(1, t);
        if (groups.insert(r).second) {
            testlog.info("Group {} detected!", r);
        }
        return r;
    };

    auto desc = compaction::compaction_descriptor({input});
    desc.options = compaction::compaction_type_options::make_split(classify_fn);

    auto ret = compact_sstables(env, std::move(desc), t, sst_gen, replacer_fn_no_op()).get();

    auto twcs_options = compaction::time_window_compaction_strategy_options(s->compaction_strategy_options());
    auto window_for = [&twcs_options] (api::timestamp_type timestamp) {
        return compaction::time_window_compaction_strategy::get_window_for(twcs_options, timestamp);
    };

    // Assert that data was segregated both by token and timestamp.
    for (auto& sst : ret.new_sstables) {
        testlog.info("{}: token_groups: [{}, {}], windows: [{}, {}]",
                     sst->get_filename(),
                     classify_fn(sst->get_first_decorated_key().token()),
                     classify_fn(sst->get_last_decorated_key().token()),
                     window_for(sst->get_stats_metadata().min_timestamp),
                     window_for(sst->get_stats_metadata().max_timestamp));
        BOOST_REQUIRE_EQUAL(classify_fn(sst->get_first_decorated_key().token()), classify_fn(sst->get_last_decorated_key().token()));
        BOOST_REQUIRE_EQUAL(window_for(sst->get_stats_metadata().min_timestamp), window_for(sst->get_stats_metadata().max_timestamp));
    }
    const size_t expected_output_size = 4; // 2 token groups * 2 windows.
    BOOST_REQUIRE(ret.new_sstables.size() == expected_output_size);

    auto& cm = t->get_compaction_manager();
    auto split_opt = compaction::compaction_type_options::split{classify_fn};
    auto new_ssts = cm.maybe_split_new_sstable(input, t.as_compaction_group_view(), split_opt).get();
    BOOST_REQUIRE(new_ssts.size() == expected_output_size);
    for (auto& sst : new_ssts) {
        // split sstables don't require further split.
        auto ssts = cm.maybe_split_new_sstable(sst, t.as_compaction_group_view(), split_opt).get();
        BOOST_REQUIRE(ssts.size() == 1);
        BOOST_REQUIRE(ssts.front() == sst);
    }
    // test exception propagation
    auto throwing_classifier = [&] (dht::token t) -> mutation_writer::token_group_id {
        // skip first and last token, to not trigger exception when checking if sstable needs split.
        if (t != input->get_first_decorated_key().token() && t != input->get_last_decorated_key().token()) {
            throw std::runtime_error("exception");
        }
        return classify_fn(t);
    };
    BOOST_REQUIRE_THROW(cm.maybe_split_new_sstable(input, t.as_compaction_group_view(), compaction::compaction_type_options::split{throwing_classifier}).get(),
                        std::runtime_error);
}

SEASTAR_TEST_CASE(splitting_compaction_test) {
    return test_env::do_with_async([](test_env& env) { splitting_compaction_fn(env); });
}

SEASTAR_TEST_CASE(splitting_compaction_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { splitting_compaction_fn(env); }, test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(splitting_compaction_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { splitting_compaction_fn(env); }, test_env_config{.storage = make_test_object_storage_options("GS")});
}

// The split of a new sstable is stopped by the abort source of the operation which adds it, and
// leaves the sstable to the caller. Reproduces SCYLLADB-3783.
SEASTAR_TEST_CASE(split_of_new_sstable_is_stopped_by_abort_source_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = schema_builder(this_smp_shard_count(), "tests", "split_of_new_sstable_abort")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type).build();
        auto sst_gen = env.make_sst_factory(s);

        utils::chunked_vector<mutation> muts;
        for (auto& key : tests::generate_partition_keys(100, s)) {
            mutation m(s, key);
            m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), api::timestamp_type(1));
            muts.push_back(std::move(m));
        }

        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();

        auto input = make_sstable_containing(sst_gen, std::move(muts)).get();
        auto classify_fn = [] (dht::token t) -> mutation_writer::token_group_id {
            return dht::compaction_group_of(1, t);
        };
        auto& cm = t->get_compaction_manager();
        auto& view = t.as_compaction_group_view();

        // Aborted in the middle of the split: on a token other than the first and the last one,
        // which are the two used for checking whether the sstable needs a split at all.
        abort_source as;
        auto aborting_classifier = [&] (dht::token t) -> mutation_writer::token_group_id {
            if (t != input->get_first_decorated_key().token() && t != input->get_last_decorated_key().token()) {
                as.request_abort();
            }
            return classify_fn(t);
        };
        BOOST_REQUIRE_THROW(cm.maybe_split_new_sstable(input, view, compaction::compaction_type_options::split{aborting_classifier}, &as).get(),
                            compaction::compaction_stopped_exception);
        BOOST_REQUIRE(as.abort_requested());

        // Aborted before the split starts.
        auto split_opt = compaction::compaction_type_options::split{classify_fn};
        BOOST_REQUIRE_THROW(cm.maybe_split_new_sstable(input, view, split_opt, &as).get(), compaction::compaction_stopped_exception);

        // A stopped split doesn't consume its input, so the sstable can still be split.
        abort_source not_aborted;
        auto new_ssts = cm.maybe_split_new_sstable(input, view, split_opt, &not_aborted).get();
        BOOST_REQUIRE_EQUAL(new_ssts.size(), 2u);
        for (auto& sst : new_ssts) {
            BOOST_REQUIRE_EQUAL(classify_fn(sst->get_first_decorated_key().token()), classify_fn(sst->get_last_decorated_key().token()));
        }
    });
}

void unsealed_sstable_compaction_fn(test_env& env) {
    BOOST_REQUIRE(this_smp_shard_count() == 1);
    auto s = schema_builder(this_smp_shard_count(), "tests", "unsealed_sstable_compaction_test")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type).build();

    auto t = env.make_table_for_tests(s);
    auto close_t = deferred_stop(t);
    t->start();

    mutation mut(s, partition_key::from_exploded(*s, {to_bytes("alpha")}));
    mut.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), 0);

    sstable_writer_config sst_cfg = env.manager().configure_writer();
    sst_cfg.leave_unsealed = true;
    auto unsealed_sstable = make_sstable_easy(env, make_mutation_reader_from_mutations(s, env.make_reader_permit(), std::move(mut)), sst_cfg);

    if (env.get_storage_options().is_local_type()) {
        BOOST_REQUIRE(unsealed_sstable->get_storage().exists(*unsealed_sstable, sstables::component_type::TemporaryTOC).get());
    } else {
        env.manager()
            .sstables_registry()
            .sstables_registry_list(s->id(),
                                    env.manager().get_local_host_id(),
                                    [&unsealed_sstable](sstring status, sstable_state, entry_descriptor desc) {
                                        if (desc.generation == unsealed_sstable->generation()) {
                                            BOOST_REQUIRE_EQUAL(status, "creating");
                                        }
                                        return make_ready_future();
                                    })
            .get();
    }

    auto sst_gen = env.make_sst_factory(s);
    auto info = compact_sstables(env, compaction::compaction_descriptor({ unsealed_sstable }), t, sst_gen).get();
    BOOST_REQUIRE(info.new_sstables.size() == 1);
}

SEASTAR_TEST_CASE(unsealed_sstable_compaction_test) {
    return test_env::do_with_async([](test_env& env) { unsealed_sstable_compaction_fn(env); });
}

SEASTAR_TEST_CASE(unsealed_sstable_compaction_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { unsealed_sstable_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(unsealed_sstable_compaction_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { unsealed_sstable_compaction_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void sstable_clone_leaving_unsealed_dest_sstable_fn(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    auto pk = ss.make_pkey();

    auto mut1 = mutation(s, pk);
    mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
    auto sst = make_sstable_containing(env.make_sstable(s), {std::move(mut1)}).get();
    sst->change_state(sstable_state::staging).get();

    auto table = env.make_table_for_tests(s);
    auto close_table = deferred_stop(table);

    sstables::sstable_generation_generator gen_generator;

    bool leave_unsealed = true;
    auto d = sst->clone(gen_generator(), leave_unsealed).get();
    BOOST_REQUIRE(d.state == sst->state());

    auto sst2 = table->get_sstables_manager().make_sstable(s, table->get_table_storage(), d.generation, d.state.value(), d.version);
    sst2->load(s->get_sharder(), sstable_open_config{ .unsealed_sstable = leave_unsealed }).get();
    BOOST_REQUIRE(!sst2->get_storage().exists(*sst2, sstables::component_type::TOC).get());
    BOOST_REQUIRE(sst2->get_storage().exists(*sst2, sstables::component_type::TemporaryTOC).get());

    leave_unsealed = false;
    d = sst->clone(gen_generator(), leave_unsealed).get();
    BOOST_REQUIRE(d.state == sst->state());

    auto sst3 = table->get_sstables_manager().make_sstable(s, table->get_table_storage(), d.generation, d.state.value(), d.version);
    sst3->load(s->get_sharder(), sstable_open_config{ .unsealed_sstable = leave_unsealed }).get();
    BOOST_REQUIRE(sst3->get_storage().exists(*sst3, sstables::component_type::TOC).get());
    BOOST_REQUIRE(!sst3->get_storage().exists(*sst3, sstables::component_type::TemporaryTOC).get());
}

SEASTAR_TEST_CASE(sstable_clone_leaving_unsealed_dest_sstable) {
    return test_env::do_with_async([](test_env& env) { sstable_clone_leaving_unsealed_dest_sstable_fn(env); });
}

void object_storage_sstable_clone_leaving_unsealed_dest_sstable(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    auto pk = ss.make_pkey();

    auto mut1 = mutation(s, pk);
    mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
    auto sst = make_sstable_containing(env.make_sstable(s), {std::move(mut1)}).get();

    auto table = env.make_table_for_tests(s);
    auto close_table = deferred_stop(table);

    sstable_generation_generator gen_generator;

    bool leave_unsealed = true;
    auto d = sst->clone(gen_generator(), leave_unsealed).get();

    auto sst2 = env.make_sstable(s, d.generation, d.version);
    {
        bool checked = false;
        env.manager()
            .sstables_registry()
            .sstables_registry_list(table.schema()->id(),
                                    env.manager().get_local_host_id(),
                                    [&checked, sst_desc = sst2->get_descriptor(component_type::TOC)](
                                        sstring status, sstable_state state, entry_descriptor desc) {
                                        if (desc.generation == sst_desc.generation) {
                                            checked = true;
                                            BOOST_REQUIRE_EQUAL(status, "creating");
                                        }
                                        return make_ready_future();
                                    })
            .get();
        BOOST_REQUIRE(checked);
    }

    leave_unsealed = false;
    d = sst->clone(gen_generator(), leave_unsealed).get();

    auto sst3 = env.make_sstable(s, d.generation, d.version);
    {
        bool checked = false;
        env.manager()
            .sstables_registry()
            .sstables_registry_list(table.schema()->id(),
                                    env.manager().get_local_host_id(),
                                    [&checked, sst_desc = sst3->get_descriptor(component_type::TOC)](
                                        sstring status, sstable_state, entry_descriptor desc) {
                                        if (desc.generation == sst_desc.generation) {
                                            checked = true;
                                            BOOST_REQUIRE_EQUAL(status, "sealed");
                                        }
                                        return make_ready_future();
                                    })
            .get();
        BOOST_REQUIRE(checked);
    }
}

SEASTAR_TEST_CASE(sstable_clone_leaving_unsealed_dest_sstable_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { object_storage_sstable_clone_leaving_unsealed_dest_sstable(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(sstable_clone_leaving_unsealed_dest_sstable_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { object_storage_sstable_clone_leaving_unsealed_dest_sstable(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

void failure_when_adding_new_sstable_fn(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    auto pk = ss.make_pkey();

    auto mut1 = mutation(s, pk);
    mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
    auto sst = make_sstable_containing(env.make_sstable(s), {mut1}).get();

    auto table = env.make_table_for_tests(s);
    auto close_table = deferred_stop(table);

    auto on_add = [] (sstables::shared_sstable) { throw std::runtime_error("fail to seal"); return make_ready_future<>(); };
    BOOST_REQUIRE_THROW(table->add_new_sstable_and_update_cache(sst, on_add).get(), std::runtime_error);

    if (env.get_storage_options().is_local_type()) {
        // Verify new sstable was unlinked on failure.
        BOOST_REQUIRE(!sst->get_storage().exists(*sst, sstables::component_type::Data).get());
    } else {
        // wipe() transitions the registry entry to "removing"; verify it is
        // present with that status (not "sealed").  The entry will be cleaned
        // by garbage_collect() on next startup.
        sstring sst_status;
        env.manager()
            .sstables_registry()
            .sstables_registry_list(table.schema()->id(), env.manager().get_local_host_id(),
                                    [&sst_status, sst_desc = sst->get_descriptor(component_type::Data)](sstring status, sstable_state, entry_descriptor desc) {
                                        if (desc.generation == sst_desc.generation) {
                                            sst_status = std::move(status);
                                        }
                                        return make_ready_future();
                                    })
            .get();
        BOOST_REQUIRE_EQUAL(sst_status, "removing");
    }

    auto sst2 = make_sstable_containing(env.make_sstable(s), {mut1}).get();
    auto sst3 = make_sstable_containing(env.make_sstable(s), {mut1}).get();
    BOOST_REQUIRE_THROW(table->add_new_sstables_and_update_cache({sst2, sst3}, on_add).get(), std::runtime_error);

    if (env.get_storage_options().is_local_type()) {
        // Verify both sstables are unlinked on failure.
        BOOST_REQUIRE(!sst2->get_storage().exists(*sst2, sstables::component_type::Data).get());
        BOOST_REQUIRE(!sst3->get_storage().exists(*sst3, sstables::component_type::Data).get());
    } else {
        // wipe() transitions registry entries to "removing"; verify both are
        // present with that status (not "sealed").
        sstring sst2_status, sst3_status;
        env.manager()
            .sstables_registry()
            .sstables_registry_list(table.schema()->id(), env.manager().get_local_host_id(),
                                    [&sst2_status, &sst3_status,
                                     sst2_desc = sst2->get_descriptor(component_type::Data),
                                     sst3_desc = sst3->get_descriptor(component_type::Data)](sstring status, sstable_state, entry_descriptor desc) {
                                        if (desc.generation == sst2_desc.generation) {
                                            sst2_status = status;
                                        }
                                        if (desc.generation == sst3_desc.generation) {
                                            sst3_status = status;
                                        }
                                        return make_ready_future();
                                    })
            .get();
        BOOST_REQUIRE_EQUAL(sst2_status, "removing");
        BOOST_REQUIRE_EQUAL(sst3_status, "removing");
    }
}

SEASTAR_TEST_CASE(failure_when_adding_new_sstable_test) {
    return test_env::do_with_async([](test_env& env) { failure_when_adding_new_sstable_fn(env); });
}

SEASTAR_TEST_CASE(failure_when_adding_new_sstable_test_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([](test_env& env) { failure_when_adding_new_sstable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(failure_when_adding_new_sstable_test_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([](test_env& env) { failure_when_adding_new_sstable_fn(env); },
                                   test_env_config{.storage = make_test_object_storage_options("GS")});
}

static future<> test_perform_component_rewrite_single_sstable(sstables::update_sstable_id update_id) {
    return test_env::do_with_async([update_id] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto pk = ss.make_pkey();

        auto mut1 = mutation(s, pk);
        mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
        auto original_sst = make_sstable_containing(env.make_sstable(s), {mut1}).get();

        BOOST_REQUIRE(original_sst->get_sstable_level() == 0);

        // Sanity: a freshly written sstable has its Scylla features set (e.g.
        // ShadowableTombstones). The rewrite must preserve them.
        auto original_features = original_sst->features().enabled_features;
        BOOST_REQUIRE(original_features != 0);
        BOOST_REQUIRE(original_sst->has_shadowable_tombstones());

        auto table = env.make_table_for_tests(s);
        auto close_table = deferred_stop(table);

        table->add_sstable_and_update_cache(original_sst).get();

        auto all_sstables = table->get_sstables();
        BOOST_REQUIRE(all_sstables->size() == 1);
        BOOST_REQUIRE(all_sstables->contains(original_sst));

        auto& cm = table->get_compaction_manager();

        uint32_t new_level = 5;
        auto modifier = [new_level] (sstable& sst) {
            sst.mutate_sstable_level(new_level);
        };

        auto& compaction_group_view = table->compaction_group_view_for_sstable(original_sst);

        auto filter = [&] (const sstables::shared_sstable& sst) {
            return sst == original_sst;
        };
        auto rewritten_map = cm.perform_component_rewrite(compaction_group_view,
                                                          tasks::make_empty_task_info(),
                                                          filter,
                                                          component_type::Statistics,
                                                          std::move(modifier),
                                                          update_id).get();

        BOOST_REQUIRE(rewritten_map.size() == 1);
        auto it = rewritten_map.find(original_sst);
        BOOST_REQUIRE(it != rewritten_map.end());

        auto new_sst = it->second;
        BOOST_REQUIRE(new_sst->get_sstable_level() == new_level);
        // The rewritten sstable must keep the Scylla features of the original
        // (see the _features handling in link_with_rewritten_component /
        // write_component_with_metadata / copy_components).
        BOOST_REQUIRE_EQUAL(new_sst->features().enabled_features, original_features);
        BOOST_REQUIRE(new_sst->has_shadowable_tombstones());
        BOOST_REQUIRE(new_sst->generation() != original_sst->generation());
        if (update_id) {
            BOOST_REQUIRE(new_sst->sstable_identifier() != original_sst->sstable_identifier());
        } else {
            BOOST_REQUIRE(new_sst->sstable_identifier() == original_sst->sstable_identifier());
        }

        all_sstables = table->get_sstables();
        BOOST_REQUIRE(all_sstables->size() == 1);
        BOOST_REQUIRE(!all_sstables->contains(original_sst));
        BOOST_REQUIRE(all_sstables->contains(new_sst));
    });
}

static void require_sstable_toc_object_attributes(test_env& env, const sstables::shared_sstable& sst) {
    auto storage_map = env.get_storage_options().to_map();
    auto client = env.manager().get_endpoint_client(env.db_config().object_storage_endpoints().front().key());
    auto sid = sst->sstable_identifier();
    BOOST_REQUIRE(sid);
    auto prefix = storage_map.contains("prefix") ? storage_map["prefix"] : "sstables";
    auto object = sstables::object_name(storage_map["bucket"], prefix, *sid, sstable_version_constants::TOC_SUFFIX);
    auto attributes = client->get_object_metadata(object).get();
    BOOST_REQUIRE_EQUAL(attributes.at(sstring(object_storage_sstable_version_attribute)), fmt::format("{}", sst->get_disk_version()));
    BOOST_REQUIRE_EQUAL(attributes.at(sstring(object_storage_sstable_format_attribute)), fmt::format("{}", sst->get_format()));
}

SEASTAR_TEST_CASE(test_perform_component_rewrite_single_sstable_with_backup) {
    return test_perform_component_rewrite_single_sstable(sstables::update_sstable_id::yes);
}

SEASTAR_TEST_CASE(test_perform_component_rewrite_single_sstable_without_backup) {
    return test_perform_component_rewrite_single_sstable(sstables::update_sstable_id::no);
}

// Component rewrite bypasses the regular compaction machinery, so it has to
// fill in the result consumed by compaction_manager::update_history() by itself.
SEASTAR_TEST_CASE(test_component_rewrite_compaction_result) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto mut = mutation(s, ss.make_pkey());
        mut.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
        auto sst = make_sstable_containing(env.make_sstable(s), {mut}).get();

        auto table = env.make_table_for_tests(s);
        auto close_table = deferred_stop(table);
        table->add_sstable_and_update_cache(sst).get();

        auto desc = compaction::compaction_descriptor({sst});
        desc.options = compaction::compaction_type_options::make_component_rewrite(component_type::Statistics,
                [] (sstable& new_sst) { new_sst.mutate_sstable_level(5); });
        auto res = compact_sstables(env, std::move(desc), table, [&] { return env.make_sstable(s); }).get();

        BOOST_REQUIRE_EQUAL(res.new_sstables.size(), 1);
        auto new_sst = res.new_sstables.front();
        BOOST_REQUIRE_EQUAL(res.shard_id, this_shard_id());
        BOOST_REQUIRE(res.type == compaction::compaction_type::RewriteComponent);
        BOOST_REQUIRE_EQUAL(res.sstables_in.size(), 1);
        BOOST_REQUIRE(res.sstables_in[0].generation == sst->generation());
        BOOST_REQUIRE_EQUAL(res.sstables_in[0].size, sst->bytes_on_disk());
        BOOST_REQUIRE_EQUAL(res.sstables_out.size(), 1);
        BOOST_REQUIRE(res.sstables_out[0].generation == new_sst->generation());
        BOOST_REQUIRE_EQUAL(res.sstables_out[0].size, new_sst->bytes_on_disk());
        BOOST_REQUIRE_EQUAL(res.stats.start_size, sst->bytes_on_disk());
        BOOST_REQUIRE_EQUAL(res.stats.end_size, new_sst->bytes_on_disk());
        BOOST_REQUIRE(res.stats.started_at.time_since_epoch().count() > 0);
        BOOST_REQUIRE(res.stats.started_at <= res.stats.ended_at);
    });
}

void do_test_component_rewrite_failure(test_env& env) {
    simple_schema ss;
    auto s = ss.schema();
    auto pk = ss.make_pkey();

    auto mut1 = mutation(s, pk);
    mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
    auto sst = make_sstable_containing(env.make_sstable(s), {mut1}).get();

    auto table = env.make_table_for_tests(s);
    auto close_table = deferred_stop(table);

    table->add_sstable_and_update_cache(sst).get();

    auto all_sstables = table->get_sstables();
    BOOST_REQUIRE(all_sstables->size() == 1);
    BOOST_REQUIRE(all_sstables->contains(sst));

    auto modifier = [] (sstables::sstable& sst) {
        sst.update_repaired_at(1);
    };

    scoped_error_injection abort_retry_wait{"compaction_task_executor_compaction_retry_sleep_aborted"};
    table->perform_component_rewrite(
        dht::token_range::make_open_ended_both_sides(),
        tasks::make_empty_task_info(),
        [] (const auto&) { return true; },
        sstables::component_type::Statistics,
        std::move(modifier)
    ).get();

    auto res = sstables::validate_checksums_and_digests(sst, env.make_reader_permit()).get();
    BOOST_REQUIRE(res.status == sstables::validate_checksums_status::valid);
}

SEASTAR_TEST_CASE(test_component_rewrite_replacer_failure) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return test_env::do_with_async([] (test_env& env) {
        scoped_error_injection replacer_error{"update_sstable_sets_on_compaction_completion_fail"};
        do_test_component_rewrite_failure(env);
    });
}

SEASTAR_TEST_CASE(test_component_rewrite_failure) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return test_env::do_with_async([] (test_env& env) {
        scoped_error_injection rewrite_error{"link_with_rewritten_component_fail"};
        do_test_component_rewrite_failure(env);
    });
}

static void object_storage_perform_component_rewrite_single_sstable_fn(test_env& env) {
    // Regression test for SCYLLADB-3420.
    //
    // On object storage the component objects of an sstable are keyed by its
    // sstable_id, and the id persisted in the Scylla component is the one used
    // to locate them when the sstable is opened again.  Before the fix, the
    // component rewrite copied the components under the new sstable's id but
    // stamped the rewritten Scylla metadata with a freshly generated,
    // unrelated id, and created no registry entry for the new sstable.  The
    // in-memory id was right all along, so it is the persisted id and the
    // registry entry that need to be checked here.
    simple_schema ss;
    auto s = ss.schema();
    auto pk = tests::generate_partition_key(s).key();

    auto mut1 = mutation(s, pk);
    mut1.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
    auto original_sst = make_sstable_containing(env.make_sstable(s), {std::move(mut1)}).get();
    require_sstable_toc_object_attributes(env, original_sst);

    uint32_t new_level = 5;
    auto modifier = [new_level] (sstable& sst) {
        sst.mutate_sstable_level(new_level);
    };

    auto creator = [&env] (shared_sstable sst) {
        return env.make_sstable(sst->get_schema());
    };
    auto new_sst = original_sst->link_with_rewritten_component(std::move(creator),
            component_type::Statistics,
            std::move(modifier),
            sstables::update_sstable_id::yes).get();

    BOOST_REQUIRE(new_sst->sstable_identifier());
    BOOST_REQUIRE(new_sst->sstable_identifier() != original_sst->sstable_identifier());
    BOOST_REQUIRE(new_sst->get_sstable_level() == new_level);
    BOOST_REQUIRE(new_sst->generation() != original_sst->generation());
    // The rewritten sstable is created fresh, so it takes its identifier from
    // its own generation, and its component objects are keyed by it.
    BOOST_REQUIRE(new_sst->sstable_identifier() == sstable_id(new_sst->generation().as_uuid()));

    // The rewritten sstable must be registered under its own identifier,
    // otherwise it cannot be found after restart.
    std::optional<sstring> registered_status;
    optimized_optional<sstable_id> registered_sid;
    env.manager()
        .sstables_registry()
        .sstables_registry_list(s->id(), env.manager().get_local_host_id(),
                                [&registered_status, &registered_sid, new_gen = new_sst->generation()]
                                        (sstring status, sstable_state, entry_descriptor desc) {
                                    if (desc.generation == new_gen) {
                                        registered_status = std::move(status);
                                        registered_sid = desc.sid;
                                    }
                                    return make_ready_future<>();
                                })
        .get();
    BOOST_REQUIRE(registered_status);
    BOOST_REQUIRE_EQUAL(*registered_status, "sealed");
    BOOST_REQUIRE(registered_sid == new_sst->sstable_identifier());

    // Re-open the rewritten sstable to verify that the identifier persisted in
    // its Scylla component - the one its components are looked up by - is the
    // identifier they were written under.  This used to be an unrelated id.
    auto reloaded_sst = env.reusable_sst(s, new_sst).get();
    BOOST_REQUIRE(reloaded_sst->sstable_identifier() == new_sst->sstable_identifier());
    // The rewritten Statistics component, not the original one, is the one that
    // was persisted under the new identifier.
    BOOST_REQUIRE(reloaded_sst->get_sstable_level() == new_level);
    require_sstable_toc_object_attributes(env, new_sst);
}

SEASTAR_TEST_CASE(test_object_storage_perform_component_rewrite_single_sstable_s3, *boost::unit_test::precondition(tests::has_scylla_test_env)
        *seastar::testing::async_fixture<s3_fixture>()) {
    return test_env::do_with_async([] (test_env& env) { object_storage_perform_component_rewrite_single_sstable_fn(env); },
            test_env_config{.storage = make_test_object_storage_options("S3")});
}

SEASTAR_FIXTURE_TEST_CASE(test_object_storage_perform_component_rewrite_single_sstable_gcs, gcs_fixture, *tests::check_run_test_decorator("ENABLE_GCP_STORAGE_TEST", true)) {
    return test_env::do_with_async([] (test_env& env) { object_storage_perform_component_rewrite_single_sstable_fn(env); },
            test_env_config{.storage = make_test_object_storage_options("GS")});
}

SEASTAR_TEST_CASE(test_perform_component_rewrite_multiple_sstables) {
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();

        // Generate 10 sstables
        std::vector<sstables::shared_sstable> all_sstables;
        for (int i = 0; i < 10; ++i) {
            auto pk = ss.make_pkey(i);
            auto mut = mutation(s, pk);
            mut.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
            auto sst = make_sstable_containing(env.make_sstable(s), {mut}).get();
            all_sstables.push_back(sst);
        }

        auto table = env.make_table_for_tests(s);
        auto close_table = deferred_stop(table);

        table->disable_auto_compaction().get();

        for (auto& sst : all_sstables) {
            table->add_sstable_and_update_cache(sst).get();
        }

        auto current_sstables = table->get_sstables();
        BOOST_REQUIRE(current_sstables->size() == 10);

        std::vector<sstables::shared_sstable> sstables_to_rewrite;
        std::vector<sstables::shared_sstable> sstables_to_keep;
        for (int i = 0; i < 10; ++i) {
            if (i % 2 == 0) {
                sstables_to_rewrite.push_back(all_sstables[i]);
            } else {
                sstables_to_keep.push_back(all_sstables[i]);
            }
        }

        BOOST_REQUIRE(sstables_to_rewrite.size() == 5);
        BOOST_REQUIRE(sstables_to_keep.size() == 5);

        std::map<compaction::compaction_group_view*, std::vector<sstables::shared_sstable>> groups;
        for (auto& sst : sstables_to_rewrite) {
            auto& cg_view = table->compaction_group_view_for_sstable(sst);
            groups[&cg_view].push_back(sst);
        }

        auto& cm = table->get_compaction_manager();
        uint32_t new_level = 3;

        std::map<sstables::shared_sstable, sstables::shared_sstable> merged_rewritten_map;
        for (auto& [cg_view, ssts] : groups) {
            auto modifier = [new_level] (sstable& sst) {
                sst.mutate_sstable_level(new_level);
            };
            std::unordered_set<sstables::shared_sstable> sst_set(ssts.begin(), ssts.end());
            auto filter = [sst_set = std::move(sst_set)] (const sstables::shared_sstable& sst) {
                return sst_set.contains(sst);
            };
            auto rewritten_map = cm.perform_component_rewrite(*cg_view,
                                                              tasks::make_empty_task_info(),
                                                              std::move(filter),
                                                              component_type::Statistics,
                                                              std::move(modifier)).get();
            merged_rewritten_map.insert(rewritten_map.begin(), rewritten_map.end());
        }

        BOOST_REQUIRE(merged_rewritten_map.size() == 5);
        for (const auto& [old_sst, new_sst] : merged_rewritten_map) {
            BOOST_REQUIRE(new_sst->get_sstable_level() == new_level);
            BOOST_REQUIRE(new_sst->generation() != old_sst->generation());
        }

        // Verify the table now contains exactly 10 sstables
        current_sstables = table->get_sstables();
        BOOST_REQUIRE(current_sstables->size() == 10);

        // Verify that the 5 rewritten sstables were replaced
        for (const auto& [old_sst, new_sst] : merged_rewritten_map) {
            BOOST_REQUIRE(current_sstables->contains(new_sst));
            BOOST_REQUIRE(!current_sstables->contains(old_sst));
        }

        // Verify that the 5 sstables we didn't rewrite still exist
        for (auto& sst : sstables_to_keep) {
            BOOST_REQUIRE(current_sstables->contains(sst));
        }
    });
}

// A component rewrite must not stop ongoing compactions of views that have no candidate.
SEASTAR_TEST_CASE(test_component_rewrite_skips_barrier_on_views_without_candidates) {
    return test_env::do_with_async([] (test_env& env) {
        using namespace std::chrono_literals;
        simple_schema ss;
        auto s = ss.schema();
        auto mut = mutation(s, ss.make_pkey(0));
        mut.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());
        auto sst = make_sstable_containing(env.make_sstable(s), {mut}).get();

        auto table = env.make_table_for_tests(s);
        auto close_table = deferred_stop(table);
        table->disable_auto_compaction().get();
        table->add_sstable_and_update_cache(sst).get();

        auto& holding = table->compaction_group_view_for_sstable(sst);
        std::vector<compaction::compaction_group_view*> others;
        table->parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& v) -> future<> {
            if (&v != &holding) {
                others.push_back(&v);
            }
            return make_ready_future<>();
        }).get();
        BOOST_REQUIRE(!others.empty());

        auto& cm = table->get_compaction_manager();
        auto modifier = [] (sstable& sst) {
            sst.mutate_sstable_level(1);
        };

        // Hold a compaction on `view` until it is stopped or released; `stopped` is captured before returning.
        auto hold = [&] (compaction::compaction_group_view& view, bool& started, bool& stopped, bool& release) {
            return run_compaction_task(env, sstables::run_id::create_random_id(), view,
                    [&started, &stopped, &release] (compaction::compaction_data& d) -> future<> {
                started = true;
                while (!release && !d.is_stop_requested()) {
                    co_await seastar::sleep(1ms);
                }
                stopped = d.is_stop_requested();
            });
        };

        auto wait_started = [] (bool& started) {
            for (int i = 0; !started && i < 10000; ++i) {
                seastar::sleep(1ms).get();
            }
            BOOST_REQUIRE(started);
        };

        // A rewrite on a view with no candidate must not stop that view's own compactions.
        {
            bool started = false, stopped = false, release = false;
            auto held = hold(*others.front(), started, stopped, release);
            {
                // Drain before the bools go out of scope, even if wait_started() throws.
                auto drain = defer([&] () noexcept { release = true; try { held.get(); } catch (...) {} });
                wait_started(started);
                auto res = cm.perform_component_rewrite(*others.front(), tasks::make_empty_task_info(),
                        [] (const sstables::shared_sstable&) { return true; },
                        component_type::Statistics, modifier).get();
                BOOST_REQUIRE(res.empty());
                BOOST_REQUIRE(!held.available());
            }
            BOOST_REQUIRE(!stopped);
        }

        // Same on a view holding sstables when the filter matches none of them.
        {
            bool started = false, stopped = false, release = false;
            auto held = hold(holding, started, stopped, release);
            {
                auto drain = defer([&] () noexcept { release = true; try { held.get(); } catch (...) {} });
                wait_started(started);
                auto res = cm.perform_component_rewrite(holding, tasks::make_empty_task_info(),
                        [] (const sstables::shared_sstable&) { return false; },
                        component_type::Statistics, modifier).get();
                BOOST_REQUIRE(res.empty());
                BOOST_REQUIRE(!held.available());
            }
            BOOST_REQUIRE(!stopped);
        }

        // Positive control: the view with a candidate does stop its compactions.
        {
            bool started = false, stopped = false, release = false;
            auto held = hold(holding, started, stopped, release);
            {
                auto drain = defer([&] () noexcept { release = true; try { held.get(); } catch (...) {} });
                wait_started(started);
                auto res = cm.perform_component_rewrite(holding, tasks::make_empty_task_info(),
                        [sst] (const sstables::shared_sstable& c) { return c == sst; },
                        component_type::Statistics, modifier).get();
                BOOST_REQUIRE_EQUAL(res.size(), 1u);
            }
            BOOST_REQUIRE(stopped);
        }
    });
}

// Reproducer: the last garbage-collected sstable of a *successful* compaction
// is leaked on disk.
//
// When incremental compaction is active, compaction runs a second "garbage
// collection" writer that parks its sealed output in
// _unused_garbage_collected_sstables.  Those only ever get attached to the
// table (and therefore only ever get deleted afterwards) inside
// maybe_replace_exhausted_sstables_by_sst():
//
//     auto exhausted = std::partition(_sstables.begin(), _sstables.end(), not_exhausted);
//     if (exhausted != _sstables.end()) {          // <-- guard
//         ...
//         auto unused_gc_sstables = consume_unused_garbage_collected_sstables();
//         _new_unused_sstables.insert(...);        // <-- only path to attachment
//
// At end of stream mutation_compactor.hh seals the GC writer *first* and the
// regular writer second:
//
//     gc_consumer.consume_end_of_stream();
//     return consumer.consume_end_of_stream();
//
// so a GC sstable sealed at EOS is only consumed if the regular writer still
// has an open sstable at that point (which drives stop_sstable_writer() ->
// maybe_replace_exhausted_sstables_by_sst()).  If the tail of the compacted
// stream is entirely purgeable, the regular writer has already rotated shut
// and never reopens, so nothing consumes the final GC sstable:
//
//   * replace_remaining_exhausted_sstables() folds in only
//     used_garbage_collected_sstables(), never _unused_...
//   * delete_sstables_for_interrupted_compaction() scans only
//     _new_partial_sstables / _new_unused_sstables, neither GC vector.
//   * stop_gc_compaction_writer() already called consume_end_of_stream(),
//     which seals the sstable and so clears mark_for_deletion::implicit --
//     ~sstable() will not unlink it.
//
// Result: a sealed, complete sstable that is never attached, never deleted and
// never marked, produced by a compaction that reports success.  No exception,
// no interruption, no log line -- which is why this is invisible in production
// until the next restart rescans the data directory.
namespace {

// Every sstable a compaction created, and the subset it handed to the replacer.
struct compaction_output_census {
    struct created_sst { sstring toc; sstring origin; };
    std::vector<created_sst> created;
    std::unordered_set<sstring> handed_over_tocs;

    // The sstables that were written but never attached: on disk, referenced by
    // nothing, and loaded again by the next restart.
    std::vector<created_sst> orphaned() const {
        std::vector<created_sst> ret;
        for (const auto& info : created) {
            if (!handed_over_tocs.contains(info.toc) && fs::exists(fs::path(std::string(info.toc)))) {
                ret.push_back(info);
            }
        }
        return ret;
    }

    std::optional<created_sst> find_by_origin(std::string_view origin) const {
        auto it = std::ranges::find_if(created, [&] (const created_sst& sst) { return sst.origin == origin; });
        return it == created.end() ? std::nullopt : std::optional(*it);
    }
};

// Runs a compaction that ends up holding a garbage-collected sstable it never
// attached, and reports what it created and what it handed over.
compaction_output_census compact_leaving_unused_gc_sstable(test_env& env) {
    auto builder = schema_builder(1, "tests", "gc_sstable_leak")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type);
    builder.set_gc_grace_seconds(0);          // make tombstones immediately purgeable
    auto s = builder.build();

    auto cf = env.make_table_for_tests(s);
    auto stop_cf = deferred_stop(cf);
    auto base_sst_gen = env.make_sst_factory(s);

    // Record every sstable the compaction creates.  create_gc_compaction_writer()
    // uses the same _sstable_creator as the regular writer, so this captures the
    // garbage-collected output too; they are told apart by get_origin().
    std::vector<shared_sstable> created;
    auto sst_gen = [&] {
        auto sst = base_sst_gen();
        created.push_back(sst);
        return sst;
    };

    api::timestamp_type ts = 1;
    auto key_for = [&] (int i) {
        return partition_key::from_exploded(*s, {to_bytes(format("key{:05d}", i))});
    };
    // Order keys by token: the compaction stream is token-ordered, and we
    // need the purgeable partitions to come *last*.
    std::vector<partition_key> keys;
    for (int i = 0; i < 24; i++) {
        keys.push_back(key_for(i));
    }
    std::ranges::sort(keys, [&] (const partition_key& a, const partition_key& b) {
        return dht::get_token(*s, a) < dht::get_token(*s, b);
    });

    auto make_live = [&] (const partition_key& k) {
        mutation m(s, k);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), ts++);
        return m;
    };
    // Fully-deleted partition with an already-expired deletion time: this is
    // what the garbage-collection writer picks up.
    auto make_purgeable = [&] (const partition_key& k) {
        mutation m(s, k);
        m.partition().apply(tombstone(ts++, gc_clock::time_point(gc_clock::duration(0))));
        return m;
    };

    // Lowest-token half is live, highest-token half is a purgeable
    // tombstone-only tail, so the end of the stream produces GC output only.
    // The two inputs must be *disjoint*: an sstable run is a set of
    // non-overlapping fragments, and an overlapping pair gets re-assigned a
    // fresh run id on insertion ("Generating a new run identifier..."),
    // which would disable the GC writer.
    utils::chunked_vector<mutation> live, purgeable;
    for (size_t i = 0; i < keys.size(); i++) {
        if (i < keys.size() / 2) {
            live.push_back(make_live(keys[i]));
        } else {
            purgeable.push_back(make_purgeable(keys[i]));
        }
    }

    auto sst1 = make_sstable_containing(base_sst_gen, std::move(live)).get();
    auto sst2 = make_sstable_containing(base_sst_gen, std::move(purgeable)).get();
    // Same run id on both inputs => _contains_multi_fragment_runs, which is
    // a precondition of enable_garbage_collected_sstable_writer().
    auto run = sstables::run_id::create_random_id();
    sstables::test(sst1).set_run_identifier(run);
    sstables::test(sst2).set_run_identifier(run);

    column_family_test(cf).add_sstable(sst1).get();
    column_family_test(cf).add_sstable(sst2).get();

    // A real replacer, so the compaction's incremental replacements actually
    // take effect (a no-op replacer would make every output look orphaned).
    // Record everything the compaction ever hands over.
    std::unordered_set<shared_sstable> handed_over;
    auto replacer = [&] (compaction::compaction_completion_desc ccd) {
        handed_over.insert(ccd.new_sstables.begin(), ccd.new_sstables.end());
        handed_over.insert(ccd.old_sstables.begin(), ccd.old_sstables.end());
        column_family_test(cf).rebuild_sstable_list(cf.as_compaction_group_view(),
                                                    ccd.new_sstables, ccd.old_sstables).get();
        env.test_compaction_manager().propagate_replacement(cf.as_compaction_group_view(),
                                                            ccd.old_sstables, ccd.new_sstables);
    };

    // max_sstable_bytes = 0 forces ~one partition per output sstable (see
    // partitions_per_sstable()), so the regular writer rotates shut after
    // every partition and is therefore already closed once the purgeable
    // tail of the stream is reached -- meaning its consume_end_of_stream()
    // is a no-op and never drives maybe_replace_exhausted_sstables_by_sst().
    compaction::compaction_descriptor desc({sst1, sst2},
            compaction::compaction_descriptor::default_level,
            /* max_sstable_bytes */ 0);
    desc.enable_garbage_collection(cf->get_sstable_set());
    auto res = compact_sstables(env, std::move(desc), cf, sst_gen, replacer,
                                can_purge_tombstones::yes).get();

    for (auto& sst : res.new_sstables) {
        handed_over.insert(sst);
    }

    // Sanity check: the scenario must actually have exercised the GC writer,
    // otherwise the test proves nothing.
    auto gc_created = std::ranges::count_if(created, [] (const shared_sstable& sst) {
        return sst->get_origin() == "garbage_collection";
    });
    BOOST_REQUIRE_MESSAGE(gc_created > 0, "no garbage-collected sstable was produced; "
                                          "test scenario did not exercise the GC writer");

    // Snapshot identities before dropping references.  An sstable that was
    // only marked for deletion is unlinked when its last reference goes away,
    // so the caller must not keep any of its own -- otherwise a correctly
    // handled sstable would still look like a leak.
    compaction_output_census census;
    for (auto& sst : created) {
        census.created.push_back({sstring(fmt::to_string(sst->toc_filename())), sstring(sst->get_origin())});
    }
    for (auto& sst : handed_over) {
        census.handed_over_tocs.insert(sstring(fmt::to_string(sst->toc_filename())));
    }
    created.clear();
    handed_over.clear();
    res.new_sstables.clear();
    return census;
}

} // anonymous namespace

SEASTAR_TEST_CASE(test_last_gc_sstable_is_not_leaked_on_successful_compaction) {
    return test_env::do_with_async([] (test_env& env) {
        auto census = compact_leaving_unused_gc_sstable(env);

        // Every sstable the compaction created must either have gone through the
        // replacer (attached, and removed again through the normal path) or have
        // had its files removed from disk.  Anything else was written, sealed and
        // then forgotten: it survives on disk unreferenced, and the next restart
        // will load it.  Deletion may complete in the background, hence the retry
        // loop.
        (void) eventually_true([&] { return census.orphaned().empty(); });

        auto extra = census.orphaned();
        BOOST_REQUIRE_MESSAGE(extra.empty(),
                fmt::format("compaction created sstable(s) it never attached nor deleted: [{}]",
                            fmt::join(extra | std::views::transform([] (const auto& info) {
                                return format("{} (origin: {})", info.toc, info.origin);
                            }), ", ")));
    });
}

// Reproducer for SCYLLADB-4025
//
// Deleting the leaked garbage-collected sstable has to survive a crash.
//
// mark_for_deletion() does not: it records the intent in memory only, and the
// files are unlinked once the last reference to the sstable object goes away.
// A crash in between leaves a sealed, complete sstable that the next restart
// picks up from the data directory again -- the very leak
// test_last_gc_sstable_is_not_leaked_on_successful_compaction() is about.
//
// The deletion therefore goes through sstables::atomic_deletion, which first
// commits the intent to a pending_delete log.  This test injects a failure right
// after that commit -- i.e. it simulates dying before anything was unlinked --
// and checks that the log is on disk and names the leaked sstable, which is what
// makes the restart finish the deletion (see
// test_distributed_loader_with_pending_delete for the replay itself).
SEASTAR_TEST_CASE(test_unused_gc_sstable_deletion_is_crash_safe) {
    return test_env::do_with_async([] (test_env& env) {
        constexpr auto injection = "delete_atomically_after_prepare";
        scoped_error_injection inject(injection);
        if (!utils::get_local_injector().is_enabled(injection)) {
            testlog.info("Skipping test: error injection is not compiled in");
            return;
        }

        auto census = compact_leaving_unused_gc_sstable(env);

        auto leaked = census.find_by_origin("garbage_collection");
        BOOST_REQUIRE_MESSAGE(leaked.has_value(), "no garbage-collected sstable was produced");
        BOOST_REQUIRE_MESSAGE(!census.handed_over_tocs.contains(leaked->toc),
                fmt::format("{} was attached; the scenario no longer leaves an unused GC sstable", leaked->toc));

        auto toc = fs::path(std::string(leaked->toc));
        auto pending_delete_dir = toc.parent_path() / sstables::pending_delete_dir;
        BOOST_REQUIRE_MESSAGE(fs::exists(pending_delete_dir),
                fmt::format("{} was not created, so nothing tells a restart to delete {}",
                            pending_delete_dir, toc));

        // The log names TOCs relative to the table's base directory.
        bool listed = false;
        for (const auto& entry : fs::directory_iterator(pending_delete_dir)) {
            auto text = seastar::util::read_entire_file_contiguous(entry.path()).get();
            if (text.find(std::string(toc.filename())) != std::string::npos) {
                listed = true;
                break;
            }
        }
        BOOST_REQUIRE_MESSAGE(listed,
                fmt::format("no pending_delete log in {} names {}, so a restart would load it again",
                            pending_delete_dir, toc));

        // The commit reported failure, so the compaction fell back to the in-memory
        // mark, which must still remove the files while the node stays up.
        (void) eventually_true([&] { return census.orphaned().empty(); });
        BOOST_REQUIRE_MESSAGE(census.orphaned().empty(),
                fmt::format("{} was not deleted after its deletion failed to commit", toc));
    });
}

namespace {

// Runs a compaction that gives up part way through, after it has sealed some
// output but before any of it was handed to the replacer, and reports what it
// created.
//
// Sealed output waits in _new_unused_sstables until an input sstable becomes
// exhausted, at which point maybe_replace_exhausted_sstables_by_sst() hands it
// over. With a single single-fragment input that never happens: early
// replacement is disabled altogether (enable_garbage_collected_sstable_writer()
// is false), so everything sealed before the failure is still sitting in that
// vector when delete_sstables_for_interrupted_compaction() runs.
//
// The interruption is produced by failing the sstable creator, which is what a
// real one looks like from the compaction's point of view: an exception out of
// consumption and into compaction::run()'s handler. `fail_after` is the number of
// sstables that get created before that happens.
//
// `before_failure`, if given, runs in the compaction's thread right before the
// failing creation, with the table and the sstables created so far.
compaction_output_census compact_interrupted_after_sealing(test_env& env, size_t fail_after,
        std::function<void(table_for_tests&, const std::vector<shared_sstable>&)> before_failure = {}) {
    auto s = schema_builder(1, "tests", "interrupted_compaction")
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", int32_type)
            .build();

    auto cf = env.make_table_for_tests(s);
    auto stop_cf = deferred_stop(cf);
    auto base_sst_gen = env.make_sst_factory(s);

    std::vector<shared_sstable> created;
    auto sst_gen = [&] {
        if (created.size() >= fail_after) {
            if (before_failure) {
                before_failure(cf, created);
            }
            throw std::runtime_error("test: sstable creation failed");
        }
        auto sst = base_sst_gen();
        created.push_back(sst);
        return sst;
    };

    api::timestamp_type ts = 1;
    utils::chunked_vector<mutation> muts;
    for (int i = 0; i < 24; i++) {
        auto key = partition_key::from_exploded(*s, {to_bytes(format("key{:05d}", i))});
        mutation m(s, key);
        m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), ts++);
        muts.push_back(std::move(m));
    }
    // A single input, so early replacement is disabled and nothing the
    // compaction seals gets handed over before it fails.
    auto sst = make_sstable_containing(base_sst_gen, std::move(muts)).get();
    column_family_test(cf).add_sstable(sst).get();

    std::unordered_set<shared_sstable> handed_over;
    auto replacer = [&] (compaction::compaction_completion_desc ccd) {
        handed_over.insert(ccd.new_sstables.begin(), ccd.new_sstables.end());
        handed_over.insert(ccd.old_sstables.begin(), ccd.old_sstables.end());
    };

    // max_sstable_bytes = 0 gives ~one partition per output sstable, so the
    // compaction seals several before it reaches the failing creation.
    compaction::compaction_descriptor desc({sst},
            compaction::compaction_descriptor::default_level,
            /* max_sstable_bytes */ 0);
    bool threw = false;
    try {
        compact_sstables(env, std::move(desc), cf, sst_gen, replacer, can_purge_tombstones::yes).get();
    } catch (...) {
        threw = true;
    }
    BOOST_REQUIRE_MESSAGE(threw, "the compaction was expected to fail, so nothing was interrupted");

    compaction_output_census census;
    for (auto& created_sst : created) {
        census.created.push_back({sstring(fmt::to_string(created_sst->toc_filename())), sstring(created_sst->get_origin())});
    }
    for (auto& handed_over_sst : handed_over) {
        census.handed_over_tocs.insert(sstring(fmt::to_string(handed_over_sst->toc_filename())));
    }
    // The base sstable factory is shared with the input, which the compaction
    // never created; only what sst_gen produced is under test.
    created.clear();
    handed_over.clear();
    return census;
}

} // anonymous namespace

// Regression test for SCYLLADB-4025
//
// An interrupted compaction must not leave behind the output it had already
// sealed. Those sstables have a complete TOC, so a restart that finds them cannot
// tell them from live ones and loads them.
SEASTAR_TEST_CASE(test_interrupted_compaction_does_not_leak_sealed_sstables) {
    return test_env::do_with_async([] (test_env& env) {
        constexpr size_t fail_after = 3;
        auto census = compact_interrupted_after_sealing(env, fail_after);

        // Sanity check: the scenario has to have sealed something, or it proves
        // nothing about the cleanup.
        BOOST_REQUIRE_EQUAL(census.created.size(), fail_after);
        BOOST_REQUIRE_MESSAGE(census.handed_over_tocs.empty(),
                "the compaction handed sstables over, so none of them was left unattached");

        // Deletion of an unreferenced sstable can complete in the background,
        // hence the retry loop.
        (void) eventually_true([&] { return census.orphaned().empty(); });

        auto extra = census.orphaned();
        BOOST_REQUIRE_MESSAGE(extra.empty(),
                fmt::format("interrupted compaction left sealed sstable(s) behind: [{}]",
                            fmt::join(extra | std::views::transform([] (const auto& info) {
                                return format("{} (origin: {})", info.toc, info.origin);
                            }), ", ")));
    });
}

// Reproducer for SCYLLADB-4025
//
// ... and that deletion has to survive a crash, for the same reason as on the
// successful path: mark_for_deletion() records the intent in memory only. Inject a
// failure right after the commit -- i.e. simulate dying before anything was
// unlinked -- and check the pending_delete log names what was left over.
SEASTAR_TEST_CASE(test_interrupted_compaction_sstable_deletion_is_crash_safe) {
    return test_env::do_with_async([] (test_env& env) {
        constexpr auto injection = "delete_atomically_after_prepare";
        scoped_error_injection inject(injection);
        if (!utils::get_local_injector().is_enabled(injection)) {
            testlog.info("Skipping test: error injection is not compiled in");
            return;
        }

        constexpr size_t fail_after = 3;
        auto census = compact_interrupted_after_sealing(env, fail_after);
        BOOST_REQUIRE_EQUAL(census.created.size(), fail_after);

        auto pending_delete_dir = fs::path(std::string(census.created.front().toc)).parent_path() / sstables::pending_delete_dir;
        BOOST_REQUIRE_MESSAGE(fs::exists(pending_delete_dir),
                fmt::format("{} was not created, so nothing tells a restart to delete the leftovers", pending_delete_dir));

        std::string logs;
        for (const auto& entry : fs::directory_iterator(pending_delete_dir)) {
            logs += seastar::util::read_entire_file_contiguous(entry.path()).get();
        }
        for (const auto& info : census.created) {
            auto name = std::string(fs::path(std::string(info.toc)).filename());
            BOOST_REQUIRE_MESSAGE(logs.find(name) != std::string::npos,
                    fmt::format("no pending_delete log in {} names {}, so a restart would load it again",
                                pending_delete_dir, name));
        }

        // The commit reported failure, so the compaction fell back to the in-memory
        // mark, which must still remove the files while the node stays up.
        (void) eventually_true([&] { return census.orphaned().empty(); });
        BOOST_REQUIRE_MESSAGE(census.orphaned().empty(),
                "the sealed output was not deleted after its deletion failed to commit");
    });
}

// Deleting the unattached sstables synchronously is less forgiving than the
// in-memory mark: if the compaction's bookkeeping ever left an sstable that is in
// the table's sstable set on its unattached lists, a committed deletion would
// unlink files that reads still use. Play that bug by attaching one of the sealed
// outputs behind the compaction's back right before it is interrupted, and check
// that the attached sstable is left alone while the rest still goes away.
SEASTAR_TEST_CASE(test_interrupted_compaction_does_not_delete_attached_sstable) {
    return test_env::do_with_async([] (test_env& env) {
        // The violation is reported through on_internal_error_noexcept(), which
        // aborts by default in tests. Let it log and continue, as in production.
        seastar::testing::scoped_no_abort_on_internal_error no_abort;

        constexpr size_t fail_after = 3;
        shared_sstable attached;
        sstring attached_toc;
        auto census = compact_interrupted_after_sealing(env, fail_after,
                [&] (table_for_tests& cf, const std::vector<shared_sstable>& created) {
            attached = created.front();
            attached_toc = sstring(fmt::to_string(attached->toc_filename()));
            column_family_test(cf).add_sstable(attached).get();
        });
        BOOST_REQUIRE_EQUAL(census.created.size(), fail_after);
        BOOST_REQUIRE(attached);

        // Checked on the object, which this test keeps alive: a mark would only
        // unlink the files once the last reference is gone.
        BOOST_REQUIRE_MESSAGE(!attached->marked_for_deletion(),
                fmt::format("{} is in the sstable set, yet the interrupted compaction marked it for deletion", attached_toc));
        BOOST_REQUIRE_MESSAGE(fs::exists(fs::path(std::string(attached_toc))),
                fmt::format("{} is in the sstable set, yet the interrupted compaction deleted it", attached_toc));

        auto pending_delete_dir = fs::path(std::string(attached_toc)).parent_path() / sstables::pending_delete_dir;
        if (fs::exists(pending_delete_dir)) {
            auto name = std::string(fs::path(std::string(attached_toc)).filename());
            for (const auto& entry : fs::directory_iterator(pending_delete_dir)) {
                auto text = seastar::util::read_entire_file_contiguous(entry.path()).get();
                BOOST_REQUIRE_MESSAGE(text.find(name) == std::string::npos,
                        fmt::format("{} names {}, so a restart would delete an attached sstable", entry.path(), name));
            }
        }

        // The rest of the batch falls back to the mark, so it still goes away.
        auto only_attached_left = [&] {
            auto left = census.orphaned();
            return left.size() == 1 && left.front().toc == attached_toc;
        };
        (void) eventually_true(only_attached_left);
        BOOST_REQUIRE_MESSAGE(only_attached_left(),
                fmt::format("expected only {} to be left, found: [{}]", attached_toc,
                            fmt::join(census.orphaned() | std::views::transform([] (const auto& info) { return info.toc; }), ", ")));
    });
}

SEASTAR_TEST_CASE(test_size_tiering_for_tiny_sstables) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = schema_builder(this_smp_shard_count(), "tests", "tiny_sstables")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type)
                .build();

        auto make_sstable = [&] (uint64_t data_size) {
            auto sst = env.make_sstable(s, "/nowhere/in/particular", env.new_generation(), sstable_version_types::md);
            auto keys = tests::generate_partition_keys(2, s, local_shard_only::yes);
            sstables::test(sst).set_values(keys[0].key(), keys[1].key(), stats_metadata{}, data_size);
            return sst;
        };

        constexpr uint64_t min_sstable_size = 50 * 1024 * 1024;
        constexpr uint64_t tiny_sstable_size = 1 * 1024 * 1024;
        constexpr uint64_t medium_sstable_size = 40 * 1024 * 1024;
        static_assert(tiny_sstable_size < min_sstable_size && medium_sstable_size < min_sstable_size);

        auto tiny_sst = make_sstable(tiny_sstable_size);
        auto medium_sst = make_sstable(medium_sstable_size);

        // Build compaction strategy options with a specific min_sstable_age, keeping all other defaults.
        auto make_options = [] (std::chrono::seconds min_sstable_age) {
            std::map<sstring, sstring> options = {
                { "min_sstable_age", std::to_string(min_sstable_age.count()) },
            };
            return compaction::incremental_compaction_strategy_options(options);
        };

        auto expect_buckets = [&] (unsigned expected_bucket_count, db_clock::time_point write_time, std::chrono::seconds min_sstable_age) {
            sstables::test(tiny_sst).set_data_file_write_time(write_time);
            sstables::test(medium_sst).set_data_file_write_time(write_time);

            auto ics_options = make_options(min_sstable_age);

            // SSTables of 1M and 40M, both smaller than min_sstable_size (50M), must end up
            // in the same tier only if they were not written within the last min_sstable_age.
            // Otherwise, they must stay in distinct tiers so that similarly sized sstables are
            // compacted together.
            std::vector<sstables::frozen_sstable_run> runs = {
                make_lw_shared<const sstables::sstable_run>(sstables::sstable_run(tiny_sst)),
                make_lw_shared<const sstables::sstable_run>(sstables::sstable_run(medium_sst)),
            };
            auto ics_buckets = compaction::incremental_compaction_strategy::get_buckets(runs, ics_options);
            BOOST_REQUIRE_EQUAL(ics_buckets.size(), expected_bucket_count);
        };

        constexpr std::chrono::seconds age_1h = std::chrono::hours(1);
        constexpr std::chrono::seconds age_10h = std::chrono::hours(10);
        const auto now = db_clock::now();

        // With the default min_sstable_age of 1h, tiny sstables written recently must stay in
        // their own tiers, while those written more than 1h ago can be squashed into the same tier.
        expect_buckets(2, now, age_1h);
        expect_buckets(1, now - std::chrono::hours(2), age_1h);

        // A longer min_sstable_age keeps tiny sstables in their own tiers for longer: 2h-old
        // sstables are still "recent" under a 10h window, whereas 12h-old ones are squashed.
        expect_buckets(2, now - std::chrono::hours(2), age_10h);
        expect_buckets(1, now - std::chrono::hours(12), age_10h);
    });
}

// Returns the sealed sstables present in `dir`, identified by their TOC file.
// An sstable whose deletion already started is renamed to
// "<...>-TemporaryTOC.txt" first and is reclaimed by the sstable directory scan
// on boot, so it is deliberately not counted here: only fully sealed leftovers
// -- the ones that survive a restart and get loaded again -- are.
static std::vector<sstring> list_sealed_sstables(const fs::path& dir) {
    std::vector<sstring> tocs;
    for (const auto& de : fs::directory_iterator(dir)) {
        auto name = de.path().filename().string();
        if (name.ends_with("-TOC.txt")) {
            tocs.push_back(sstring(name));
        }
    }
    std::ranges::sort(tocs);
    return tocs;
}

// Reproducer for SCYLLADB-3531
//
// When compaction_group::update_sstable_sets_on_compaction_completion() fails
// to attach a compaction's output sstable(s) to the table, the sealed output
// is neither attached to the table nor scheduled for deletion, so its file(s)
// stay on disk forever: it is sealed already, and seal_sstable() clears
// mark_for_deletion::implicit, so ~sstable() does not unlink it either.
//
// Nothing is logged on this path, since no deletion is ever attempted.
//
// Trigger this here the same way it happens in production: hand a completion
// descriptor whose old_sstables aren't actually part of the compaction
// group's sstable set to on_compaction_completion(). This is exactly the
// "Unable to remove input SSTable" guard in sstable_list_updater::prepare(),
// which is one of the reachable failure modes of this function (the same
// thing happens for real e.g. when a tablet split or migration moves an
// sstable out from under a running compaction). The leaked output is a
// complete, loadable sstable, so on tablet tables the directory scan picks it
// up on the next restart and can trip on it there instead.
SEASTAR_TEST_CASE(test_compaction_output_is_not_leaked_when_attach_fails) {
    return test_env::do_with_async([] (test_env& env) {
        // Single-shard sharder so the fixed keys below are always owned by the
        // shard running the test, regardless of --smp.
        auto builder = schema_builder(1, "tests", "replacer_failure")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type);
        auto s = builder.build();

        auto cf = env.make_table_for_tests(s);
        auto stop_cf = deferred_stop(cf);
        auto sst_gen = env.make_sst_factory(s);

        auto make_mut = [&] (std::string_view key, int32_t value) {
            mutation m(s, partition_key::from_exploded(*s, {to_bytes(sstring(key))}));
            m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(value), api::new_timestamp());
            return m;
        };

        auto sst1 = make_sstable_containing(sst_gen, {make_mut("a", 1)}).get();
        column_family_test(cf).add_sstable(sst1).get();

        // Stands in for a compaction's old_sstables that no longer belong to
        // this group's sstable set by the time on_compaction_completion() runs,
        // e.g. because a split or migration moved it away. It is sealed on disk
        // like a real input, but deliberately never added to the table.
        auto phantom_old_sstable = make_sstable_containing(sst_gen, {make_mut("b", 2)}).get();
        // Stands in for the compaction's sealed output.
        auto new_sstable = make_sstable_containing(sst_gen, {make_mut("c", 3)}).get();

        const auto dir = tests::table_dir(*cf);
        const auto before = list_sealed_sstables(dir);
        BOOST_REQUIRE_EQUAL(before.size(), 3u);

        compaction::compaction_completion_desc desc {
            .old_sstables = {phantom_old_sstable},
            .new_sstables = {new_sstable},
        };
        // The failure below goes through on_internal_error(), which aborts by
        // default in test binaries. Disable that so it throws instead, like it
        // does in production (abort_on_internal_error defaults to false there).
        const auto prev_abort = seastar::set_abort_on_internal_error(false);
        auto reset_abort = defer([prev_abort] noexcept { seastar::set_abort_on_internal_error(prev_abort); });
        BOOST_REQUIRE_THROW(
            cf.as_compaction_group_view().on_compaction_completion(std::move(desc), sstables::offstrategy::no).get(),
            std::runtime_error);

        // on_compaction_completion() failed, so its output is unreachable and
        // must not be left behind on disk. An unreferenced sstable is unlinked
        // by a background task, hence the retry loop.
        const auto new_sstable_toc = sstring(new_sstable->component_basename(sstables::component_type::TOC));
        auto leaked = [&] {
            auto sealed = list_sealed_sstables(dir);
            return std::ranges::find(sealed, new_sstable_toc) != sealed.end();
        };
        (void) eventually_true([&] { return !leaked(); });

        // Fails today: the output sstable's TOC file is still there.
        BOOST_REQUIRE_MESSAGE(!leaked(),
                fmt::format("compaction output leaked on disk after failed attach: [{}]", new_sstable_toc));

        // sst1 was untouched by the failed call: only the output sstable was unlinked,
        // and the phantom old sstable (never part of any set) was left alone too.
        auto after = list_sealed_sstables(dir);
        auto expected = before;
        std::erase(expected, new_sstable_toc);
        BOOST_REQUIRE_EQUAL(after, expected);
    });
}

// Reproducer for SCYLLADB-7227
//
// A completion descriptor can list the same sstable as both input and output:
// off-strategy uses one to move sstables from the maintenance set to the main
// set, and so does the split bypass to move an sstable into its new group. If
// attaching then fails, the sstable must not be unlinked like a compaction
// output, as it is still part of the table.
SEASTAR_TEST_CASE(test_failed_attach_does_not_unlink_sstable_moved_across_sets) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return test_env::do_with_async([] (test_env& env) {
        simple_schema ss;
        auto s = ss.schema();
        auto mut = mutation(s, ss.make_pkey());
        mut.partition().apply_insert(*s, ss.make_ckey(0), ss.new_timestamp());

        auto table = env.make_table_for_tests(s);
        auto stop_table = deferred_stop(table);
        auto sst = make_sstable_containing(env.make_sstable(s), {mut}).get();
        table->add_sstable_and_update_cache(sst, sstables::offstrategy::yes).get();

        const auto dir = tests::table_dir(*table);
        const auto before = list_sealed_sstables(dir);
        BOOST_REQUIRE_EQUAL(before.size(), 1u);

        compaction::compaction_completion_desc desc {
            .old_sstables = {sst},
            .new_sstables = {sst},
        };
        {
            scoped_error_injection attach_error{"update_sstable_sets_on_compaction_completion_fail"};
            BOOST_REQUIRE_THROW(
                table.as_compaction_group_view().on_compaction_completion(std::move(desc), sstables::offstrategy::yes).get(),
                std::runtime_error);
        }

        // The sstable is still in the maintenance set, so its files must be intact.
        BOOST_REQUIRE(table->get_sstable_set().all()->contains(sst));
        BOOST_REQUIRE_EQUAL(list_sealed_sstables(dir), before);
        BOOST_REQUIRE(!sst->unlinked_at());
    });
}

BOOST_AUTO_TEST_SUITE_END()
