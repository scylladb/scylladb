/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <boost/test/unit_test.hpp>
#include <fmt/ranges.h>
#include <boost/range/iterator_range_core.hpp>
#include <filesystem>
#include <memory>
#include <utility>

#include <seastar/core/sstring.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/do_with.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sleep.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/testing/thread_test_case.hh>
#include "sstables/sstables.hh"
#include "compaction/incremental_compaction_strategy.hh"
#include "compaction/time_window_compaction_strategy.hh"
#include "schema/schema.hh"
#include "replica/database.hh"
#include "compaction/compaction_manager.hh"
#include "sstable_test.hh"
#include "sstables/metadata_collector.hh"
#include "test/lib/tmpdir.hh"
#include "replica/cell_locking.hh"
#include "test/lib/mutation_reader_assertions.hh"
#include "test/lib/key_utils.hh"
#include "service/storage_proxy.hh"
#include "test/lib/sstable_run_based_compaction_strategy_for_tests.hh"
#include "dht/i_partitioner.hh"
#include "dht/murmur3_partitioner.hh"
#include "db/large_data_handler.hh"
#include "db/config.hh"
#include "repair/incremental.hh"

#include "test/lib/sstable_utils.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/test_services.hh"
#include "test/lib/eventually.hh"
#include "test/lib/log.hh"

namespace fs = std::filesystem;

using namespace sstables;

static mutation_reader sstable_reader(reader_permit permit, shared_sstable sst, schema_ptr s) {
    return sst->as_mutation_source().make_mutation_reader(s, std::move(permit), query::full_partition_range, s->full_slice());

}

class strategy_control_for_test : public compaction::strategy_control {
    bool _has_ongoing_compaction;
public:
    explicit strategy_control_for_test(bool has_ongoing_compaction) noexcept : _has_ongoing_compaction(has_ongoing_compaction) {}

    bool has_ongoing_compaction(compaction::compaction_group_view& table_s) const noexcept override {
        return _has_ongoing_compaction;
    }
    virtual future<std::vector<sstables::shared_sstable>> candidates(compaction::compaction_group_view& t) const override {
        auto main_set = co_await t.main_sstable_set();
        co_return boost::copy_range<std::vector<sstables::shared_sstable>>(*main_set->all());
    }
    virtual future<std::vector<sstables::frozen_sstable_run>> candidates_as_runs(compaction::compaction_group_view& t) const override {
        auto main_set = co_await t.main_sstable_set();
        co_return main_set->all_sstable_runs();
    }
};

static std::unique_ptr<compaction::strategy_control> make_strategy_control_for_test(bool has_ongoing_compaction) {
    return std::make_unique<strategy_control_for_test>(has_ongoing_compaction);
}

SEASTAR_TEST_CASE(incremental_compaction_test) {
    return sstables::test_env::do_with_async([&] (sstables::test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "incremental_compaction_test")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", int32_type)
                .with_partitioner("org.apache.cassandra.dht.Murmur3Partitioner")
                .with_sharder(this_smp_shard_count(), 0);
        auto s = builder.build();

        // The sstables manager removes the files of deleted sstables in the
        // background, until it is closed. So the directory must outlive it.
        auto& tmp = env.tempdir();
        auto sst_gen = [&env, s, &tmp] () mutable {
            auto sst = env.make_sstable(s, tmp.path().string(), env.new_generation(), sstable_version_types::md, big);
            return sst;
        };

        table_for_tests cf = env.make_table_for_tests(s, tmp.path().string());
        auto close_cf = deferred_stop(cf);
        cf->set_compaction_strategy(compaction::compaction_strategy_type::size_tiered);
        auto compact = [&, s] (std::vector<shared_sstable> all, auto replacer) -> std::vector<shared_sstable> {
            auto desc = compaction::compaction_descriptor(std::move(all), 1, 0);
            desc.enable_garbage_collection(cf->get_sstable_set());
            return compact_sstables(env, std::move(desc), cf, sst_gen, replacer).get().new_sstables;
        };
        auto make_insert = [&] (auto p) {
            auto key = p.key();
            mutation m(s, key);
            m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(int32_t(1)), 1 /* ts */);
            BOOST_REQUIRE(m.decorated_key().token() == p.token());
            return m;
        };

        auto tokens = tests::generate_partition_keys(16, s, local_shard_only::yes, tests::key_size{8, 8});
        std::unordered_set<shared_sstable> sstables;
        std::vector<utils::observer<sstable&>> observers;
        sstables::sstable_run_based_compaction_strategy_for_tests cs;

        auto do_replace = [&] (const std::vector<shared_sstable>& old_sstables, const std::vector<shared_sstable>& new_sstables) {
            for (auto& old_sst : old_sstables) {
                BOOST_REQUIRE(sstables.count(old_sst));
                sstables.erase(old_sst);
            }
            for (auto& new_sst : new_sstables) {
                BOOST_REQUIRE(!sstables.count(new_sst));
                sstables.insert(new_sst);
            }
            column_family_test(cf).rebuild_sstable_list(cf.as_compaction_group_view(), new_sstables, old_sstables).get();
            env.test_compaction_manager().propagate_replacement(cf.as_compaction_group_view(), old_sstables, new_sstables);
        };

        auto do_incremental_replace = [&] (auto old_sstables, auto new_sstables, auto& expected_sst, auto& closed_sstables_tracker) {
            // that's because each sstable will contain only 1 mutation.
            BOOST_REQUIRE(old_sstables.size() == 1);
            BOOST_REQUIRE(new_sstables.size() == 1);
            auto old_sstable = old_sstables.front();
            // check that sstable replacement follows token order
            BOOST_REQUIRE(*expected_sst == old_sstable->generation());
            expected_sst++;
            // check that previously released sstables were already closed
            BOOST_REQUIRE(*closed_sstables_tracker == old_sstable->generation());

            do_replace(old_sstables, new_sstables);

            observers.push_back(old_sstable->add_on_closed_handler([&] (sstable& sst) {
                BOOST_TEST_MESSAGE(fmt::format("Closing sstable of generation {}", sst.generation()));
                closed_sstables_tracker++;
            }));

            BOOST_TEST_MESSAGE(fmt::format("Removing sstable of generation {}, refcnt: {}", old_sstables.front()->generation(), old_sstables.front()->use_count()));
        };

        auto do_compaction = [&] (size_t expected_input, size_t expected_output) -> std::vector<shared_sstable> {
            auto control = make_strategy_control_for_test(false);
            auto desc = cs.get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get();

            // nothing to compact, move on.
            if (desc.sstables.empty()) {
                return {};
            }
            std::unordered_set<sstables::run_id> run_ids;
            bool incremental_enabled = std::any_of(desc.sstables.begin(), desc.sstables.end(), [&run_ids] (shared_sstable& sst) {
                return !run_ids.insert(sst->run_identifier()).second;
            });

            BOOST_REQUIRE(desc.sstables.size() == expected_input);
            auto sstable_run = desc.sstables
                | std::views::transform([] (auto& sst) { return sst->generation(); })
                | std::ranges::to<std::set>();
            auto expected_sst = sstable_run.begin();
            auto closed_sstables_tracker = sstable_run.begin();
            auto replacer = [&] (compaction::compaction_completion_desc ccd) {
                BOOST_REQUIRE(expected_sst != sstable_run.end());
                if (incremental_enabled) {
                    do_incremental_replace(std::move(ccd.old_sstables), std::move(ccd.new_sstables), expected_sst, closed_sstables_tracker);
                } else {
                    do_replace(std::move(ccd.old_sstables), std::move(ccd.new_sstables));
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
        for (auto i = 0U; i < tokens.size(); i++) {
            auto sst = make_sstable_containing(sst_gen, { make_insert(tokens[i]) }).get();
            sst->set_sstable_level(1);
            BOOST_REQUIRE(sst->get_sstable_level() == 1);
            column_family_test(cf).add_sstable(sst).get();
            sstables.insert(std::move(sst));
            do_compaction(4, 4);
        }
        BOOST_REQUIRE(sstables.size() == 16);

        // Generate 1 sstable run from 4 sstables runs of similar size
        auto result = do_compaction(16, 16);
        BOOST_REQUIRE(result.size() == 16);
        for (auto i = 0U; i < tokens.size(); i++) {
            assert_that(sstable_reader(env.semaphore().make_tracking_only_permit(s, "test reader", db::no_timeout, tracing::trace_state_ptr()), result[i], s))
                .produces(make_insert(tokens[i]))
                .produces_end_of_stream();
        }
    });
}

SEASTAR_THREAD_TEST_CASE(incremental_compaction_sag_test) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", "incremental_compaction_test")
        .with_column("id", utf8_type, column_kind::partition_key)
        .with_column("value", int32_type);
    auto s = builder.build();

    struct sag_test {
        test_env& _env;
        mutable table_for_tests _cf;
        compaction::incremental_compaction_strategy _ics;
        const unsigned min_threshold = 4;
        const size_t data_set_size = 1'000'000'000;

        static compaction::incremental_compaction_strategy make_ics(double space_amplification_goal) {
            std::map<sstring, sstring> options;
            options.emplace(sstring("space_amplification_goal"), sstring(std::to_string(space_amplification_goal)));
            return compaction::incremental_compaction_strategy(options);
        }
        static replica::column_family::config make_table_config(test_env& env) {
            auto config = env.make_table_config();
            config.compaction_enforce_min_threshold = true;
            return config;
        }

        sag_test(test_env& env, schema_ptr s, double space_amplification_goal)
            : _env(env)
            , _cf(env.make_table_for_tests(s))
            , _ics(make_ics(space_amplification_goal))
        {
        }

        double space_amplification() const {
            auto sstables = _cf->get_sstables();
            auto total = std::ranges::fold_left(*sstables | std::views::transform(std::mem_fn(&sstable::data_size)), uint64_t(0), std::plus{});
            return double(total) / data_set_size;
        }

        shared_sstable make_sstable_with_size(size_t sstable_data_size) {
            auto sst = _env.make_sstable(_cf->schema(), "/nowhere/in/particular", _env.new_generation(), sstable_version_types::md, big);
            auto keys = tests::generate_partition_keys(2, _cf->schema(), local_shard_only::yes);
            sstables::test(sst).set_values(keys[0].key(), keys[1].key(), stats_metadata{}, sstable_data_size);
            return sst;
        }

        void populate(double target_space_amplification) {
            auto add_sstable = [this] (unsigned sst_data_size) {
                auto sst = make_sstable_with_size(sst_data_size);
                column_family_test(_cf).add_sstable(sst).get();
            };

            add_sstable(data_set_size);
            while (space_amplification() < target_space_amplification) {
                add_sstable(data_set_size / min_threshold);
            }
        }

        void run() {
            auto& table_s = _cf.as_compaction_group_view();
            auto control = make_strategy_control_for_test(false);
            for (;;) {
                auto desc = _ics.get_sstables_for_compaction(table_s, *control).get();
                // no more jobs, bailing out...
                if (desc.sstables.empty()) {
                    break;
                }
                auto total = std::ranges::fold_left(desc.sstables | std::views::transform(std::mem_fn(&sstable::data_size)), uint64_t(0), std::plus{});
                std::vector<shared_sstable> new_ssts = { make_sstable_with_size(std::min(total, data_set_size)) };
                column_family_test(_cf).rebuild_sstable_list(table_s, new_ssts, desc.sstables).get();
            }
        }

        future<> stop() {
            return _cf.stop();
        }
    };

    using SAG = double;
    using TABLE_INITIAL_SA = double;

    auto with_sag_test = [&] (SAG sag, TABLE_INITIAL_SA initial_sa) {
      test_env::do_with_async([&] (test_env& env) {
        sag_test test(env, s, sag);
        test.populate(initial_sa);
        BOOST_REQUIRE(test.space_amplification() >= initial_sa);
        test.run();
        BOOST_REQUIRE(test.space_amplification() <= sag);
        test.stop().get();
      }).get();
    };

    with_sag_test(SAG(1.25), TABLE_INITIAL_SA(1.5));
    with_sag_test(SAG(2), TABLE_INITIAL_SA(1.5));
    with_sag_test(SAG(1.5), TABLE_INITIAL_SA(1.75));
    with_sag_test(SAG(1.01), TABLE_INITIAL_SA(1.5));
    with_sag_test(SAG(1.5), TABLE_INITIAL_SA(1));
}

SEASTAR_TEST_CASE(basic_garbage_collection_test) {
    return test_env::do_with_async([] (test_env& env) {
        // See incremental_compaction_test.
        auto& tmp = env.tempdir();
        auto s = schema_builder(this_smp_shard_count(), "ks", "cf")
                .with_column("p1", utf8_type, column_kind::partition_key)
                .with_column("c1", utf8_type, column_kind::clustering_key)
                .with_column("r1", utf8_type)
                .build();

        static constexpr float expired = 0.33;
        // we want number of expired keys to be ~ 1.5*sstables::TOMBSTONE_HISTOGRAM_BIN_SIZE so as to
        // test ability of histogram to return a good estimation after merging keys.
        static int total_keys = std::ceil(sstables::TOMBSTONE_HISTOGRAM_BIN_SIZE/expired)*1.5;

        auto make_insert = [&] (bytes k, uint32_t ttl, uint32_t expiration_time) {
            auto key = partition_key::from_exploded(*s, {k});
            mutation m(s, key);
            auto c_key = clustering_key::from_exploded(*s, {to_bytes("c1")});
            auto live_cell = atomic_cell::make_live(*utf8_type, 0, bytes("a"), gc_clock::time_point(gc_clock::duration(expiration_time)), gc_clock::duration(ttl));
            m.set_clustered_cell(c_key, *s->get_column_definition("r1"), std::move(live_cell));
            return m;
        };
        utils::chunked_vector<mutation> mutations;
        mutations.reserve(total_keys);

        auto expired_keys = total_keys*expired;
        auto now = gc_clock::now();
        for (auto i = 0; i < expired_keys; i++) {
            // generate expiration time at different time points or only a few entries would be created in histogram
            auto expiration_time = (now - gc_clock::duration(DEFAULT_GC_GRACE_SECONDS*2+i)).time_since_epoch().count();
            mutations.push_back(make_insert(to_bytes("expired_key" + to_sstring(i)), 1, expiration_time));
        }
        auto remaining = total_keys-expired_keys;
        auto expiration_time = (now + gc_clock::duration(3600)).time_since_epoch().count();
        for (auto i = 0; i < remaining; i++) {
            mutations.push_back(make_insert(to_bytes("key" + to_sstring(i)), 3600, expiration_time));
        }

        table_for_tests cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);

        auto creator = [&] {
            auto sst = env.make_sstable(s, tmp.path().string(), env.new_generation(), sstables::get_highest_sstable_version(), big);
            return sst;
        };
        auto sst = make_sstable_containing(creator, std::move(mutations)).get();
        column_family_test(cf).add_sstable(sst).get();

        const auto& stats = sst->get_stats_metadata();
        BOOST_REQUIRE(stats.estimated_tombstone_drop_time.bin.size() == sstables::TOMBSTONE_HISTOGRAM_BIN_SIZE);
        // Asserts that two keys are equal to within a positive delta
        sstable_run run;
        // FIXME: can we ignore return value of insert()?
        (void)run.insert(sst);
        BOOST_REQUIRE(std::fabs(run.estimate_droppable_tombstone_ratio(now, cf.as_compaction_group_view().get_tombstone_gc_state(), cf.schema()) - expired) <= 0.1);

        auto cd = compaction::compaction_descriptor({ sst });
        cd.enable_garbage_collection(cf->get_sstable_set());
        auto info = compact_sstables(env, std::move(cd), cf, creator).get();
        auto uncompacted_size = sst->data_size();
        BOOST_REQUIRE(info.new_sstables.size() == 1);
        BOOST_REQUIRE(info.new_sstables.front()->estimate_droppable_tombstone_ratio(now, cf.as_compaction_group_view().get_tombstone_gc_state(), cf.schema()) == 0.0f);
        BOOST_REQUIRE_CLOSE(info.new_sstables.front()->data_size(), uncompacted_size*(1-expired), 5);
        auto control = make_strategy_control_for_test(false);

        // sstable satisfying conditions will be included
        {
            std::map<sstring, sstring> options;
            options.emplace("tombstone_threshold", "0.3f");
            // that's needed because sstable with droppable data should be old enough.
            options.emplace("tombstone_compaction_interval", "1");
            sleep(2s).get();
            auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, options);
            auto descriptor = cs.get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get();
            BOOST_REQUIRE(descriptor.sstables.size() == 1);
            BOOST_REQUIRE(descriptor.sstables.front() == sst);
        }

        // sstable with droppable ratio of 0.3 won't be included due to threshold
        {
            std::map<sstring, sstring> options;
            options.emplace("tombstone_threshold", "0.5f");
            auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, options);
            auto descriptor = cs.get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get();
            BOOST_REQUIRE(descriptor.sstables.size() == 0);
        }
        // sstable which was recently created won't be included due to min interval
        {
            std::map<sstring, sstring> options;
            options.emplace("tombstone_compaction_interval", "3600");
            auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, options);
            sstables::test(sst).set_data_file_write_time(db_clock::now());
            auto descriptor = cs.get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get();
            BOOST_REQUIRE(descriptor.sstables.size() == 0);
        }
        // sstable which should not be included because of droppable ratio of 0.3, will actually be included
        // because the droppable ratio check has been disabled with unchecked_tombstone_compaction set to true
        {
            std::map<sstring, sstring> options;
            options.emplace("tombstone_compaction_interval", "3600");
            options.emplace("tombstone_threshold", "0.5f");
            options.emplace("unchecked_tombstone_compaction", "true");
            auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, options);
            sstables::test(sst).set_data_file_write_time(db_clock::now() - std::chrono::seconds(7200));
            auto descriptor = cs.get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get();
            BOOST_REQUIRE(descriptor.sstables.size() == 1);
        }
    });
}

SEASTAR_TEST_CASE(ics_reshape_test) {
    static constexpr unsigned disjoint_sstable_count = 256;

    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "ics_reshape_test")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", ::timestamp_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        builder.set_compaction_strategy(compaction::compaction_strategy_type::incremental);
        constexpr unsigned target_sstable_size_in_mb = 1000;
        std::map <sstring, sstring> opts = {
                {"sstable_size_in_mb", to_sstring(target_sstable_size_in_mb)},
        };
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, opts);
        builder.set_compaction_strategy_options(std::move(opts));
        auto s = builder.build();

        auto tokens = tests::generate_partition_keys(disjoint_sstable_count, s, local_shard_only::yes);

        auto make_row = [&](unsigned token_idx) {
            auto key = tokens[token_idx].key();

            mutation m(s, key);
            auto value = 1;
            auto next_ts = 1;
            auto c_key = clustering_key::from_exploded(*s, {::timestamp_type->decompose(next_ts)});
            m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), next_ts);
            return m;
        };

        // See incremental_compaction_test.
        auto& tmp = env.tempdir();

        auto sst_gen = [&env, s, &tmp]() {
            return env.make_sstable(s, tmp.path().string(), env.new_generation(), sstables::sstable::version_types::md, big);
        };

        {
            unsigned sstable_count = s->max_compaction_threshold() * 2;

            std::vector<sstables::shared_sstable> sstables;
            sstables.reserve(sstable_count);
            for (unsigned i = 0; i < sstable_count; i++) {
                auto sst = make_sstable_containing(sst_gen, {make_row(0)}).get();
                sstables.push_back(std::move(sst));
            }

            auto ret = cs.get_reshaping_job(sstables, s, compaction::reshape_config{.mode = compaction::reshape_mode::strict});
            BOOST_REQUIRE(ret.sstables.size() == unsigned(s->max_compaction_threshold()));
            BOOST_REQUIRE(ret.max_sstable_bytes == target_sstable_size_in_mb*1024*1024);
        }

        {
            // create set of 256 disjoint ssts and expect that stcs reshape allows them all to be compacted at once

            std::vector<sstables::shared_sstable> sstables;
            sstables.reserve(disjoint_sstable_count);
            for (unsigned i = 0; i < disjoint_sstable_count; i++) {
                auto sst = make_sstable_containing(sst_gen, {make_row(i)}).get();
                sstables.push_back(std::move(sst));
            }

            BOOST_REQUIRE(cs.get_reshaping_job(sstables, s, compaction::reshape_config{.mode = compaction::reshape_mode::strict}).sstables.size() == disjoint_sstable_count);
        }

        {
            // create a single run of 256 sstables and expect that reshape will say there's nothing to do.

            run_id sstable_run_id = run_id::create_random_id();
            std::vector<sstables::shared_sstable> sstables;
            sstables.reserve(disjoint_sstable_count);
            for (unsigned i = 0; i < disjoint_sstable_count; i++) {
                auto sst = make_sstable_containing(sst_gen, {make_row(i)}).get();
                sstables::test(sst).set_run_identifier(sstable_run_id);
                sstables.push_back(std::move(sst));
            }

            BOOST_REQUIRE(cs.get_reshaping_job(sstables, s, compaction::reshape_config{.mode = compaction::reshape_mode::strict}).sstables.size() == 0);
        }

        {
            // create set of 256 overlapping ssts and expect that stcs reshape allows only 32 to be compacted at once

            std::vector<sstables::shared_sstable> sstables;
            sstables.reserve(disjoint_sstable_count);
            for (unsigned i = 0; i < disjoint_sstable_count; i++) {
                auto sst = make_sstable_containing(sst_gen, {make_row(0)}).get();
                sstables.push_back(std::move(sst));
            }

            BOOST_REQUIRE(cs.get_reshaping_job(sstables, s, compaction::reshape_config{.mode = compaction::reshape_mode::strict}).sstables.size() == uint64_t(s->max_compaction_threshold()));
        }
    });
}

// Sstables sharing a run identifier may still overlap, e.g. those written for different
// time windows by a single TWCS compaction. Verify that ICS treats each of them as a run,
// rather than silently dropping all but one of them.
SEASTAR_TEST_CASE(ics_overlapping_sstables_of_same_run_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "ics_overlapping_sstables_of_same_run_test")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", int32_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        builder.set_compaction_strategy(compaction::compaction_strategy_type::incremental);
        auto s = builder.build();
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, s->compaction_strategy_options());

        auto key = tests::generate_partition_key(s);
        auto make_row = [&] () {
            mutation m(s, key);
            auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(1)});
            m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(1)), 1);
            return m;
        };

        auto sst_gen = env.make_sst_factory(s);
        const unsigned sstable_count = s->max_compaction_threshold() * 2;
        auto sstable_run_id = run_id::create_random_id();
        std::vector<sstables::shared_sstable> sstables;
        sstables.reserve(sstable_count);
        for (unsigned i = 0; i < sstable_count; i++) {
            auto sst = make_sstable_containing(sst_gen, {make_row()}).get();
            sstables::test(sst).set_run_identifier(sstable_run_id);
            sstables.push_back(std::move(sst));
        }

        auto runs = compaction::incremental_compaction_strategy::sstables_to_runs(sstables);
        BOOST_REQUIRE_EQUAL(runs.size(), sstable_count);
        auto in_runs = compaction::incremental_compaction_strategy::runs_to_sstables(std::move(runs)) | std::ranges::to<std::unordered_set>();
        BOOST_REQUIRE(in_runs == (sstables | std::ranges::to<std::unordered_set>()));

        auto ret = cs.get_reshaping_job(sstables, s, compaction::reshape_config{.mode = compaction::reshape_mode::strict});
        BOOST_REQUIRE_EQUAL(ret.sstables.size(), uint64_t(s->max_compaction_threshold()));
    });
}

SEASTAR_TEST_CASE(gc_tombstone_with_grace_seconds_test) {
    return test_env::do_with_async([](test_env &env) {
        auto gc_grace_seconds = 5;
        auto schema = schema_builder(this_smp_shard_count(), "tests", "gc_tombstone_with_grace_seconds_test")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("value", byte_type)
                .set_gc_grace_seconds(gc_grace_seconds).build();
        auto sst_factory = env.make_sst_factory(schema);

        auto now = gc_clock::now();
        // set the expiration time to (now - gc_grace_seconds), so that the tombstone is GC'able when compaction is run
        auto expiration_time = (now - gc_clock::duration(gc_grace_seconds)).time_since_epoch().count();
        mutation mut(schema, tests::generate_partition_key(schema, local_shard_only::yes));
        auto live_cell = atomic_cell::make_live(*byte_type, 0, to_bytes("a"), gc_clock::time_point(gc_clock::duration(expiration_time)), gc_clock::duration(1));
        mut.set_clustered_cell(clustering_key::make_empty(), *schema->get_column_definition("value"), std::move(live_cell));
        auto sst = make_sstable_containing(env.make_sst_factory(schema), {mut}).get();

        table_for_tests cf = env.make_table_for_tests(schema);
        auto close_cf = deferred_stop(cf);
        column_family_test(cf).add_sstable(sst).get();

        std::map<sstring, sstring> options;
        // reduce tombstone_compaction_interval to make droppable data old enough for GC.
        options.emplace("tombstone_compaction_interval", "1");
        forward_jump_clocks(std::chrono::seconds{1});
        auto control = make_strategy_control_for_test(false);
        auto cs = compaction::make_compaction_strategy(compaction::compaction_strategy_type::incremental, options);
        auto descriptor = cs.get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get();
        BOOST_REQUIRE_EQUAL(descriptor.sstables.size(), 1);
        BOOST_REQUIRE_EQUAL(descriptor.sstables.front(), sst);
    });
}

// Parameters for add_input_sstable(). The defaults produce the mix the garbage
// collection tests need: a run in which most keys carry a tombstone that has
// already expired, so that compacting the run has something to collect.
struct input_sstable_params {
    // One key in every live_every holds live data, the rest hold expired
    // tombstones. Pass 1 for an all-live sstable.
    int live_every = 4;
    sstring live_value = "live_data";
    api::timestamp_type live_ts = 100;
    // Has to exceed live_ts where the tombstones are meant to shadow live data
    // held by another sstable.
    api::timestamp_type tombstone_ts = 100;
};

// Builds an sstable covering dks[first_key, first_key + nkeys) as described by
// params, adds it to the table's sstable set and tags it with run_id, so that
// a compaction over several such sstables takes the incremental, and hence the
// garbage collecting, path.
static shared_sstable add_input_sstable(test_env& env, table_for_tests& cf, const schema_ptr& schema,
        const std::vector<dht::decorated_key>& dks, int first_key, int nkeys,
        sstables::run_id run_id, input_sstable_params params = {}) {
    auto& cdef = *schema->get_column_definition("data");
    utils::chunked_vector<mutation> mutations;
    for (int j = 0; j < nkeys; j++) {
        int key_idx = first_key + j;
        mutation mut(schema, dks.at(key_idx));
        auto ck = clustering_key::make_empty();
        if (key_idx % params.live_every == 0) {
            // Live data. Also what keeps the sstable from being fully expired,
            // which would take it out of the incremental path entirely.
            auto live_cell = atomic_cell::make_live(*cdef.type, params.live_ts, serialized(params.live_value));
            mut.set_clustered_cell(ck, cdef, std::move(live_cell));
        } else {
            auto expiration_time = (gc_clock::now() - 2s).time_since_epoch().count();
            auto tombstone = atomic_cell::make_dead(params.tombstone_ts, gc_clock::time_point(gc_clock::duration(expiration_time)));
            mut.set_clustered_cell(ck, cdef, std::move(tombstone));
        }
        mutations.push_back(std::move(mut));
    }
    auto sst = make_sstable_containing(env.make_sst_factory(schema), std::move(mutations)).get();
    sstables::test(sst).set_run_identifier(run_id);
    column_family_test(cf).add_sstable(sst).get();
    return sst;
}

SEASTAR_TEST_CASE(gc_sstable_incremental_release_test) {
    return test_env::do_with_async([](test_env& env) {

        scoped_logger_level compaction_log_level("compaction", seastar::log_level::debug);

        auto schema = schema_builder(this_smp_shard_count(), "ks", "gc_incremental_release_test")
                              .with_column("pk", utf8_type, column_kind::partition_key)
                              .with_column("data", utf8_type)
                              .with_tombstone_gc_options(tombstone_gc_options{tombstone_gc_mode::immediate})
                              .build();

        constexpr int num_sstables = 16;
        constexpr int keys_per_sstable = 100;
        constexpr api::timestamp_type ts = 100;

        auto dks = tests::generate_partition_keys(num_sstables * keys_per_sstable, schema, local_shard_only::yes);

        table_for_tests cf = env.make_table_for_tests(schema);
        auto close_cf = deferred_stop(cf);

        // 3/4th of the keys are expired tombstones.
        const auto run_id = sstables::run_id::create_random_id();
        std::vector<shared_sstable> input_sstables;
        for (int i = 0; i < num_sstables; i++) {
            input_sstables.push_back(add_input_sstable(env, cf, schema, dks, i * keys_per_sstable, keys_per_sstable,
                    run_id, {.live_ts = ts, .tombstone_ts = ts}));
        }

        // Track GC sstables and their release order
        size_t gc_release_count = 0;
        auto replacer = [&](compaction::compaction_completion_desc desc) {
            if (desc.new_sstables.empty()) {
                for (const auto& old_sst : desc.old_sstables) {
                    if (old_sst->get_origin() == "garbage_collection") {
                        gc_release_count++;
                    }
                }
            }

            auto new_sstables = desc.all_new_sstables();
            column_family_test(cf).rebuild_sstable_list(cf.as_compaction_group_view(), new_sstables, desc.old_sstables).get();
            env.test_compaction_manager().propagate_replacement(cf.as_compaction_group_view(), desc.old_sstables, std::move(new_sstables));
        };

        auto desc = compaction::compaction_descriptor(std::move(input_sstables), 1, 512);
        desc.enable_garbage_collection(cf->get_sstable_set());
        auto result = compact_sstables(env, std::move(desc), cf, env.make_sst_factory(schema), replacer).get();

        // Verify that GC sstables were released during compaction
        BOOST_CHECK_GT(gc_release_count, 0);
    });
}

// Test that GC sstables are NOT prematurely released when input sstables have
// overlapping key ranges. A GC sstable's tombstones may shadow data in
// not-yet-exhausted overlapping input sstables, so releasing the GC sstable
// early would cause data resurrection.
//
// Scenario (from review comment):
//   Input sstables: S1:[1,10], S2:[1,20]
//   1) produces output [1, 11], S1 exhausted, produces GC-S1: [1, 11]
//   2) GC-S1 must NOT be released because it overlaps with still-alive S2
//   3) GC-S1 can only be released after S2 is also exhausted
SEASTAR_TEST_CASE(gc_sstable_no_premature_release_with_overlapping_inputs_test) {
    return test_env::do_with_async([](test_env& env) {
        scoped_logger_level compaction_log_level("compaction", seastar::log_level::debug);

        auto schema = schema_builder(this_smp_shard_count(), "ks", "gc_no_premature_release_test")
                .with_column("pk", utf8_type, column_kind::partition_key)
                .with_column("data", utf8_type)
                .with_tombstone_gc_options(tombstone_gc_options{tombstone_gc_mode::immediate})
                .build();

        constexpr int total_keys = 1600;
        constexpr int narrow_keys = 100;
        constexpr int num_narrow = 4;
        constexpr api::timestamp_type live_ts = 100;
        // Tombstone timestamp must be higher than live data to shadow it
        constexpr api::timestamp_type tombstone_ts = 200;

        auto dks = tests::generate_partition_keys(total_keys, schema, local_shard_only::yes);

        table_for_tests cf = env.make_table_for_tests(schema);
        auto close_cf = deferred_stop(cf);

        const auto run_id = sstables::run_id::create_random_id();
        std::vector<shared_sstable> input_sstables;

        // Create overlapping sstables:
        // - "narrow" sstables each covering [i*100, (i+1)*100) with a mix of
        //   live data and expired tombstones (so they're not fully expired)
        // - "wide" sstable covering ALL keys [0, 1600) with live data
        //
        // When narrow sstables are exhausted before the wide one, they produce
        // GC sstables whose tombstones shadow data in the still-alive wide sstable.

        // Create narrow sstables, each with 3/4 tombstones and 1/4 live data.
        // The tombstones shadow data held by the wide sstable below.
        for (int i = 0; i < num_narrow; i++) {
            input_sstables.push_back(add_input_sstable(env, cf, schema, dks, i * narrow_keys, narrow_keys, run_id,
                    {.live_value = "narrow_live", .live_ts = live_ts, .tombstone_ts = tombstone_ts}));
        }

        // Create 1 wide sstable covering ALL keys [0, 1600) with live data.
        input_sstables.push_back(add_input_sstable(env, cf, schema, dks, 0, total_keys, run_id,
                {.live_every = 1, .live_value = "wide_live", .live_ts = live_ts}));

        // Track whether any GC sstable was released while input sstables remain.
        // A GC sstable must not be released if it overlaps with any remaining input sstable.
        bool premature_gc_release = false;
        size_t gc_release_count = 0;
        // Track currently alive input sstables
        auto alive_inputs = input_sstables;

        auto replacer = [&](compaction::compaction_completion_desc desc) {
            // Check for premature GC release: if a GC sstable is being removed
            // (old_sstables with no new_sstables), verify it doesn't overlap any alive input.
            if (desc.new_sstables.empty()) {
                for (const auto& old_sst : desc.old_sstables) {
                    if (old_sst->get_origin() == "garbage_collection") {
                        gc_release_count++;
                        auto gc_first = old_sst->get_first_decorated_key().token();
                        auto gc_last = old_sst->get_last_decorated_key().token();
                        for (const auto& alive : alive_inputs) {
                            auto alive_first = alive->get_first_decorated_key().token();
                            auto alive_last = alive->get_last_decorated_key().token();
                            auto gc_range = ::wrapping_interval<dht::token>::make(gc_first, gc_last);
                            auto alive_range = ::wrapping_interval<dht::token>::make(alive_first, alive_last);
                            if (gc_range.overlaps(alive_range, dht::token_comparator())) {
                                premature_gc_release = true;
                            }
                        }
                    }
                }
            }

            // Update alive inputs: remove any input sstables being replaced
            for (const auto& old_sst : desc.old_sstables) {
                std::erase(alive_inputs, old_sst);
            }

            auto new_sstables = desc.all_new_sstables();
            column_family_test(cf).rebuild_sstable_list(cf.as_compaction_group_view(), new_sstables, desc.old_sstables).get();
            env.test_compaction_manager().propagate_replacement(cf.as_compaction_group_view(), desc.old_sstables, std::move(new_sstables));
        };

        auto desc = compaction::compaction_descriptor(std::move(input_sstables), 1, 512);
        desc.enable_garbage_collection(cf->get_sstable_set());
        auto result = compact_sstables(env, std::move(desc), cf, env.make_sst_factory(schema), replacer).get();

        // The wide sstable overlaps all GC sstables, so no GC sstable should be
        // released while the wide sstable is alive. GC sstables should only be
        // released at the very end (or not incrementally at all).
        BOOST_CHECK_MESSAGE(!premature_gc_release, "GC sstable was released while overlapping input sstables were still alive");
    });
}

// Reproducer for SCYLLADB-4014.
//
// An incremental compaction hands the garbage-collected (GC) sstables it
// produces to the replacer in compaction_completion_desc::new_gc_sstables, and
// sstable_list_updater::prepare() attaches them to the compaction's own group.
// They stay in the table's sstable set until every overlapping input has been
// exhausted, and are then released by the same compaction as old_sstables.
//
// While they are attached they must be announced through
// compaction_task_executor::on_replacement::on_addition(), whose contract is
// "the new sstables to be added to the table's sstable set", because that is
// what registers them as compacting.  The compaction manager's replacer spells
// out why right above the call: a regular compaction skips the sstables that
// are being compacted, so an sstable sitting in the main set unregistered can
// be picked up by another compaction and compacted away.  The owning
// compaction then fails to remove it and aborts with
// "Unable to remove input SSTable ... that belongs to group id N".
//
// The regular outputs are shielded twice over, because they also inherit the
// descriptor's run identifier, which the running task advertises through
// output_run_id() and get_candidates() filters on.  GC sstables get a run
// identifier of their own, so on_addition() is the only thing protecting them.
//
// This test runs a real compaction through
// compaction_task_executor::compact_sstables(), i.e. through the compaction
// manager's own replacer, records everything the replacer announces, and
// checks after every replacement that each GC sstable in the group's sstable
// set has been announced.
class gc_sstable_registration_task : public compaction::compaction_task_executor {
public:
    // Called after each replacement, with the sstables announced so far.
    using check_fn = std::function<void(const std::unordered_set<shared_sstable>&)>;

private:
    compaction::compaction_descriptor _descriptor;
    check_fn _check_after_replacement;
    gate::holder _hold;

    // Stands in for compacting_sstable_registration::update_me, which is
    // private to compaction_manager.cc.  It is handed exactly what production
    // hands the real one.
    class announcement_recorder : public on_replacement {
        std::unordered_set<shared_sstable> _announced;
        check_fn& _check;
    public:
        explicit announcement_recorder(check_fn& check) noexcept : _check(check) {}

        void on_addition(const std::vector<shared_sstable>& sstables) override {
            _announced.insert(sstables.begin(), sstables.end());
        }

        void on_removal(const std::vector<shared_sstable>& sstables) override {
            // The sstable set has been updated by now, so this is the state a
            // concurrent compaction would observe.
            _check(_announced);
            for (auto& sst : sstables) {
                _announced.erase(sst);
            }
        }
    };

public:
    gc_sstable_registration_task(compaction::compaction_manager& cm, compaction::compaction_group_view& table_s,
                                 compaction::compaction_descriptor descriptor, check_fn check)
        : compaction::compaction_task_executor(cm, compaction::throw_if_stopping::no, &table_s,
                compaction::compaction_type::Compaction, "GC sstable registration test")
        , _descriptor(std::move(descriptor))
        , _check_after_replacement(std::move(check))
        , _hold(hold_compaction_state_gate())
    {}

protected:
    virtual future<compaction::compaction_manager::compaction_stats_opt> do_run() override {
        // Advertises the output run identifier, so that the compaction behaves
        // the way a regular compaction does.
        setup_new_compaction(_descriptor.run_identifier);
        announcement_recorder on_replace(_check_after_replacement);
        co_await compact_sstables(std::move(_descriptor), _compaction_data, on_replace);
        finish_compaction();
        co_return std::nullopt;
    }
};

SEASTAR_TEST_CASE(gc_sstables_are_announced_to_the_compacting_registration_test) {
    return test_env::do_with_async([](test_env& env) {
        auto schema = schema_builder(this_smp_shard_count(), "ks", "gc_sstable_registration_test")
                .with_column("pk", utf8_type, column_kind::partition_key)
                .with_column("data", utf8_type)
                .with_tombstone_gc_options(tombstone_gc_options{tombstone_gc_mode::immediate})
                .build();

        constexpr int num_sstables = 16;
        constexpr int keys_per_sstable = 100;
        constexpr api::timestamp_type ts = 100;

        auto dks = tests::generate_partition_keys(num_sstables * keys_per_sstable, schema, local_shard_only::yes);

        table_for_tests cf = env.make_table_for_tests(schema);
        auto close_cf = deferred_stop(cf);

        // Same shape as gc_sstable_incremental_release_test: 3/4 of the keys
        // are expired tombstones, so the compaction produces GC sstables, and
        // the inputs share a run identifier so that the incremental, and hence
        // the garbage collecting, writer is enabled.
        const auto run_id = sstables::run_id::create_random_id();
        std::vector<shared_sstable> input_sstables;
        for (int i = 0; i < num_sstables; i++) {
            input_sstables.push_back(add_input_sstable(env, cf, schema, dks, i * keys_per_sstable, keys_per_sstable,
                    run_id, {.live_ts = ts, .tombstone_ts = ts}));
        }

        auto& table_s = cf.as_compaction_group_view();

        auto is_gc_sstable = [] (const shared_sstable& sst) {
            return sst->get_origin() == "garbage_collection";
        };

        size_t max_attached_gc_sstables = 0;
        std::unordered_set<shared_sstable> unannounced_gc_sstables;

        auto check = [&] (const std::unordered_set<shared_sstable>& announced) {
            auto main_set = table_s.main_sstable_set().get();
            size_t attached = 0;
            for (auto& sst : *main_set->all()) {
                if (!is_gc_sstable(sst)) {
                    continue;
                }
                ++attached;
                if (!announced.contains(sst)) {
                    unannounced_gc_sstables.insert(sst);
                }
            }
            max_attached_gc_sstables = std::max(max_attached_gc_sstables, attached);
        };

        auto descriptor = compaction::compaction_descriptor(std::move(input_sstables), 1, 512);
        auto& tcm = env.test_compaction_manager();
        auto task = make_shared<gc_sstable_registration_task>(tcm.get_compaction_manager(), table_s,
                std::move(descriptor), check);
        tcm.perform_compaction(task).get();

        // Guard against the test passing because no GC sstable was ever
        // attached, which would make the check above vacuous.
        BOOST_REQUIRE_GT(max_attached_gc_sstables, 0u);

        BOOST_REQUIRE_MESSAGE(unannounced_gc_sstables.empty(),
                seastar::format("{} GC sstable(s) were attached to the sstable set without being announced to "
                        "the compacting registration, so a concurrent compaction could remove them: [{}]",
                        unannounced_gc_sstables.size(), fmt::join(unannounced_gc_sstables, ", ")));
    });
}

// Reproducer for the garbage collected sstable that an incremental compaction
// leaves behind on disk when its final replacement fails (SCYLLADB-4617).
//
// A garbage collected (GC) sstable can still be unused when the compaction
// reaches end of stream: mutation_compactor seals the GC writer before the
// regular one, so if the regular writer had already rotated shut -- which is
// what happens when the tail of the merged stream is entirely purgeable -- its
// consume_end_of_stream() is a no-op, and
// maybe_replace_exhausted_sstables_by_sst(), the only caller of
// consume_unused_garbage_collected_sstables(), never runs again.
//
// replace_remaining_exhausted_sstables() deletes such an sstable, but only
// after it has handed the final replacement to the replacer.  If that
// replacement throws, the deletion is skipped and nothing else picks the
// sstable up:
//
//  - it was never handed to the replacer, so it is in no
//    compaction_completion_desc and the caller cannot delete it on the
//    compaction's behalf;
//  - compaction::run() calls finish() outside the try/catch that invokes
//    on_interrupt(), so delete_sstables_for_interrupted_compaction() -- the
//    only other place that deletes _unused_garbage_collected_sstables -- never
//    runs either;
//  - it is sealed, so seal_sstable() already cleared
//    mark_for_deletion::implicit and ~sstable() will not unlink it.
//
// Its files stay on disk, neither attached nor deleted, and invisible until the
// next restart rescans the data directory.  Same shape as SCYLLADB-3531, but
// for the GC-only container, which the fix for that one cannot reach.
SEASTAR_TEST_CASE(unused_gc_sstable_is_deleted_when_final_replacement_fails_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto schema = schema_builder(this_smp_shard_count(), "ks", "gc_sstable_leak_test")
                .with_column("pk", utf8_type, column_kind::partition_key)
                .with_column("data", utf8_type)
                .with_tombstone_gc_options(tombstone_gc_options{tombstone_gc_mode::immediate})
                .build();

        constexpr int num_sstables = 16;
        constexpr int keys_per_sstable = 100;
        constexpr api::timestamp_type ts = 100;
        constexpr uint64_t max_sstable_size = 1024;

        auto dks = tests::generate_partition_keys(num_sstables * keys_per_sstable, schema, local_shard_only::yes);

        table_for_tests cf = env.make_table_for_tests(schema);
        auto close_cf = deferred_stop(cf);

        // Same shape as gc_sstable_incremental_release_test: 3/4 of the keys are
        // expired tombstones, so the compaction produces GC sstables, and the
        // inputs share a run identifier so that the incremental, and hence the
        // garbage collecting, writer is enabled.
        const auto run_id = sstables::run_id::create_random_id();
        std::vector<shared_sstable> input_sstables;
        for (int i = 0; i < num_sstables - 1; i++) {
            input_sstables.push_back(add_input_sstable(env, cf, schema, dks, i * keys_per_sstable, keys_per_sstable,
                    run_id, {.live_ts = ts, .tombstone_ts = ts}));
        }

        // The last input shapes the tail of the merged stream, which is what
        // decides whether a GC sstable is left unused.  It holds one live
        // partition far larger than the output sstable size, so that the regular
        // writer rotates shut right after writing it, followed by nothing but
        // expired tombstones, so that it is never reopened and its
        // consume_end_of_stream() is a no-op.  The GC sstable covering that tail
        // is then sealed at end of stream with nothing left to consume it.
        {
            auto& cdef = *schema->get_column_definition("data");
            const int first_key = (num_sstables - 1) * keys_per_sstable;
            utils::chunked_vector<mutation> mutations;

            mutation big(schema, dks.at(first_key));
            big.set_clustered_cell(clustering_key::make_empty(), cdef,
                    atomic_cell::make_live(*cdef.type, ts, serialized(sstring(1u << 20, 'x'))));
            mutations.push_back(std::move(big));

            const auto expiration_time = (gc_clock::now() - 2s).time_since_epoch().count();
            for (int j = 1; j < keys_per_sstable; j++) {
                mutation mut(schema, dks.at(first_key + j));
                mut.set_clustered_cell(clustering_key::make_empty(), cdef,
                        atomic_cell::make_dead(ts, gc_clock::time_point(gc_clock::duration(expiration_time))));
                mutations.push_back(std::move(mut));
            }

            auto sst = make_sstable_containing(env.make_sst_factory(schema), std::move(mutations)).get();
            sstables::test(sst).set_run_identifier(run_id);
            column_family_test(cf).add_sstable(sst).get();
            input_sstables.push_back(std::move(sst));
        }
        // Covers the highest keys, so it is the last one to be exhausted, and
        // only replace_remaining_exhausted_sstables() can be the one to do it.
        const auto last_input = input_sstables.back();

        // Every sstable the compaction creates, GC ones included: they all come
        // from the same creator.
        std::vector<shared_sstable> created;
        auto sst_factory = env.make_sst_factory(schema);
        auto creator = [&] {
            auto sst = sst_factory();
            created.push_back(sst);
            return sst;
        };

        // Everything the replacer was told about, added or removed.
        std::unordered_set<shared_sstable> handed_to_replacer;

        auto replacer = [&] (compaction::compaction_completion_desc desc) {
            auto new_sstables = desc.all_new_sstables();
            handed_to_replacer.insert(new_sstables.begin(), new_sstables.end());
            handed_to_replacer.insert(desc.old_sstables.begin(), desc.old_sstables.end());

            const bool is_final = std::ranges::find(desc.old_sstables, last_input) != desc.old_sstables.end();

            // Apply the replacement before failing it, so that the only thing
            // left unaccounted for is the GC sstable that was never handed to us.
            column_family_test(cf).rebuild_sstable_list(cf.as_compaction_group_view(), new_sstables, desc.old_sstables).get();
            env.test_compaction_manager().propagate_replacement(cf.as_compaction_group_view(), desc.old_sstables, std::move(new_sstables));

            if (is_final) {
                // Stands in for the failures
                // update_sstable_sets_on_compaction_completion() hits for real,
                // e.g. the "Unable to remove input SSTable" guard tripped by a
                // concurrent tablet split or migration.
                throw std::runtime_error("injected final replacement failure");
            }
        };

        auto desc = compaction::compaction_descriptor(input_sstables, 1, max_sstable_size);
        BOOST_REQUIRE_THROW(compact_sstables(env, std::move(desc), cf, creator, replacer).get(), std::runtime_error);

        // Snapshot the identities before dropping every reference the test holds:
        // an sstable that was only marked for deletion is unlinked once the last
        // reference to it goes away, so one that was handled correctly would
        // still look leaked if the test kept a reference of its own.
        std::vector<sstring> unaccounted;
        for (const auto& sst : created) {
            if (!handed_to_replacer.contains(sst)) {
                unaccounted.push_back(sstring(fmt::to_string(sst->toc_filename())));
            }
        }
        created.clear();
        handed_to_replacer.clear();

        // Guard against the test passing vacuously, i.e. because the compaction
        // never left a GC sstable unused in the first place.
        BOOST_REQUIRE(!unaccounted.empty());

        auto leaked = [&] {
            return std::ranges::to<std::vector<sstring>>(unaccounted
                    | std::views::filter([] (const sstring& toc) {
                return fs::exists(fs::path(std::string(toc)));
            }));
        };
        (void) eventually_true([&] { return leaked().empty(); });

        BOOST_REQUIRE_MESSAGE(leaked().empty(),
                seastar::format("{} garbage collected sstable(s) left on disk after the final replacement failed: [{}]",
                        leaked().size(), fmt::join(leaked(), ", ")));
    });
}

static schema_ptr make_ics_schema(const char* name, int min_threshold) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", name)
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", bytes_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::incremental);
    builder.set_min_compaction_threshold(min_threshold);
    return builder.build();
}

// Makes a run of fake sstables of the given size each, two keys per fragment, covering
// keys[first] to keys[last - 1].
static frozen_sstable_run make_fake_run(test_env& env, schema_ptr s, const std::vector<dht::decorated_key>& keys,
        unsigned first, unsigned last, uint64_t fragment_size, api::timestamp_type min_timestamp = 0, api::timestamp_type max_timestamp = 0) {
    sstable_run run;
    auto id = run_id::create_random_id();
    for (unsigned i = first; i < last; i += 2) {
        auto sst = env.make_sstable(s);
        stats_metadata stats = {};
        stats.min_timestamp = min_timestamp;
        stats.max_timestamp = max_timestamp;
        sstables::test(sst).set_values(keys[i].key(), keys[i + 1].key(), std::move(stats), fragment_size);
        sstables::test(sst).set_run_identifier(id);
        BOOST_REQUIRE(run.insert(std::move(sst)));
    }
    return make_lw_shared<const sstable_run>(std::move(run));
}

static std::unordered_set<shared_sstable> sstables_of(const std::vector<frozen_sstable_run>& runs) {
    std::unordered_set<shared_sstable> ret;
    for (auto& run : runs) {
        ret.insert(run->all().begin(), run->all().end());
    }
    return ret;
}

// Checks which job ICS makes for the runs of one tier. Runs which don't overlap one another,
// such as the halves of a merged tablet, are spliced into a new run, and the runs which
// overlap them are left for the next job. Runs which all overlap one another are compacted,
// as before. Disjoint runs of different tiers are left alone.
SEASTAR_TEST_CASE(ics_splice_job_test) {
    return test_env::do_with_async([] (test_env& env) {
        // min_threshold=2 makes ICS compact any two runs of similar size.
        auto s = make_ics_schema("ics_splice_job_test", 2);
        auto control = make_strategy_control_for_test(false);
        auto keys = tests::generate_partition_keys(16, s);
        constexpr uint64_t gb = 1024 * 1024 * 1024;

        auto make_run = [&] (unsigned first, unsigned last, uint64_t fragment_size) {
            return make_fake_run(env, s, keys, first, last, fragment_size);
        };
        // Adds the runs to a fresh table and returns the job ICS makes for it.
        auto job_for = [&] (const std::vector<frozen_sstable_run>& runs) {
            auto cf = env.make_table_for_tests(s);
            auto close_cf = deferred_stop(cf);
            for (auto& sst : sstables_of(runs)) {
                column_family_test(cf).add_sstable(sst).get();
            }
            return cf->get_compaction_strategy().get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get();
        };
        auto to_set = [] (const std::vector<shared_sstable>& sstables) {
            return sstables | std::ranges::to<std::unordered_set>();
        };

        // The halves of a merged tablet are spliced into a new run.
        {
            auto left = make_run(0, 8, gb);
            auto right = make_run(8, 16, gb + 1);
            auto job = job_for({left, right});
            BOOST_REQUIRE(job.splice);
            BOOST_REQUIRE(job.run_identifier != left->run_identifier());
            BOOST_REQUIRE(job.run_identifier != right->run_identifier());
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({left, right}));
        }

        // Runs which overlap one another are compacted.
        {
            auto a = make_run(0, 8, gb);
            auto b = make_run(4, 12, gb);
            auto job = job_for({a, b});
            BOOST_REQUIRE(!job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({a, b}));
        }

        // Disjoint runs of different tiers are left alone.
        {
            auto left = make_run(0, 8, gb);
            auto right = make_run(8, 16, 10 * gb);
            BOOST_REQUIRE(job_for({left, right}).sstables.empty());
        }

        // The quarters of a tablet merged twice are spliced into one run.
        {
            std::vector<frozen_sstable_run> quarters;
            for (unsigned i = 0; i < 4; ++i) {
                quarters.push_back(make_run(i * 4, (i + 1) * 4, gb));
            }
            auto job = job_for(quarters);
            BOOST_REQUIRE(job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of(quarters));
        }

        // A run spanning both halves overlaps them, so it's left out of their splice.
        {
            auto left = make_run(0, 8, gb);
            auto right = make_run(8, 16, gb);
            auto whole = make_run(0, 16, gb / 2);
            auto job = job_for({left, right, whole});
            BOOST_REQUIRE(job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({left, right}));
        }

        // Each half of a merged tablet holds two runs, which overlap each other. One run of
        // each half is spliced, and the other two are left for the next job.
        {
            auto left1 = make_run(0, 8, gb);
            auto left2 = make_run(0, 8, gb);
            auto right1 = make_run(8, 16, gb);
            auto right2 = make_run(8, 16, gb);
            auto job = job_for({left1, left2, right1, right2});
            BOOST_REQUIRE(job.splice);
            BOOST_REQUIRE_EQUAL(job.sstables.size(), 8);
            auto spliced = to_set(job.sstables);
            auto count_spliced = [&] (const frozen_sstable_run& run) {
                return std::ranges::count_if(run->all(), [&] (const shared_sstable& sst) { return spliced.contains(sst); });
            };
            // Runs are spliced whole, one from each half.
            BOOST_REQUIRE(count_spliced(left1) + count_spliced(left2) == 4);
            BOOST_REQUIRE(count_spliced(left1) % 4 == 0);
            BOOST_REQUIRE(count_spliced(right1) + count_spliced(right2) == 4);
            BOOST_REQUIRE(count_spliced(right1) % 4 == 0);
        }

        // Of three runs in a row and one which overlaps all of them, the three are spliced.
        // The fragment sizes make the runs equal in size, so that they're in one tier.
        {
            auto a = make_run(0, 4, 6 * gb);
            auto b = make_run(4, 12, 3 * gb);
            auto c = make_run(12, 16, 6 * gb);
            auto d = make_run(2, 14, 2 * gb);
            auto job = job_for({a, b, c, d});
            BOOST_REQUIRE(job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({a, b, c}));
        }

        // Runs whose fragments interleave overlap one another, even though no two fragments do.
        {
            auto make_run_of_fragments = [&] (std::initializer_list<unsigned> firsts) {
                sstable_run run;
                auto id = run_id::create_random_id();
                for (auto i : firsts) {
                    auto sst = env.make_sstable(s);
                    sstables::test(sst).set_values_for_leveled_strategy(gb, 0, 0, keys[i].key(), keys[i + 1].key());
                    sstables::test(sst).set_run_identifier(id);
                    BOOST_REQUIRE(run.insert(std::move(sst)));
                }
                return make_lw_shared<const sstable_run>(std::move(run));
            };
            auto a = make_run_of_fragments({0, 4});
            auto b = make_run_of_fragments({2, 6});
            BOOST_REQUIRE(!job_for({a, b}).splice);
        }
    });
}

// The tests below run the splice on real sstables, to check what's on disk afterwards.
// Their sizes are set by the size of their values, way below the default min_sstable_size, so
// that's set to 0 for ICS to tell the runs apart by size. With min_threshold=2, any two runs
// of similar size make a job.
static schema_ptr make_ics_schema_for_splicing(const char* name) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", name)
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", bytes_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::incremental);
    builder.set_compaction_strategy_options({{compaction::incremental_compaction_strategy_options::MIN_SSTABLE_SIZE_KEY, "0"}});
    builder.set_min_compaction_threshold(2);
    return builder.build();
}

// Writes a run of sstables starting at keys[first], each spanning `step` keys, up to keys[last].
// Each sstable holds two partitions, at the first and the last of its keys, with values of the
// given size.
static frozen_sstable_run make_real_run(test_env& env, schema_ptr s, const std::vector<dht::decorated_key>& keys,
        unsigned first, unsigned last, unsigned step, size_t value_size) {
    sstable_run run;
    auto cfg = env.manager().configure_writer();
    cfg.run_identifier = run_id::create_random_id();
    for (unsigned i = first; i < last; i += step) {
        utils::chunked_vector<mutation> muts;
        for (auto& key : {keys[i], keys[i + step - 1]}) {
            mutation m(s, key);
            m.set_clustered_cell(clustering_key::make_empty(), bytes("value"), data_value(tests::random::get_bytes(value_size)), api::new_timestamp());
            muts.push_back(std::move(m));
        }
        auto mt = make_memtable(s, muts).get();
        BOOST_REQUIRE(run.insert(make_sstable_easy(env, mt, cfg, sstables::get_highest_sstable_version(), muts.size())));
    }
    return make_lw_shared<const sstable_run>(std::move(run));
}

// Adds the halves of a merged tablet to the table: two runs of four sstables, with two
// partitions each.
static std::pair<frozen_sstable_run, frozen_sstable_run> add_merged_halves(test_env& env, table_for_tests& cf, const std::vector<dht::decorated_key>& keys) {
    auto add_run = [&] (unsigned first, unsigned last, size_t value_size) {
        auto run = make_real_run(env, cf->schema(), keys, first, last, 2, value_size);
        for (auto& sst : run->all()) {
            column_family_test(cf).add_sstable(sst).get();
        }
        return run;
    };
    auto left = add_run(0, 8, 1024);
    auto right = add_run(8, 16, 1100);
    return {std::move(left), std::move(right)};
}

static std::vector<frozen_sstable_run> main_runs(table_for_tests& cf) {
    return cf.as_compaction_group_view().main_sstable_set().get()->all_sstable_runs();
}

// Counts the partitions in the sstables of the table.
static size_t count_partitions(test_env& env, table_for_tests& cf) {
    size_t partitions = 0;
    for (auto& sst : *cf->get_sstables()) {
        auto reader = sstable_reader(env.make_reader_permit(), sst, cf->schema());
        auto close_reader = deferred_close(reader);
        while (read_mutation_from_mutation_reader(reader).get()) {
            ++partitions;
        }
    }
    return partitions;
}

// Triggers regular compaction, and waits for it to finish.
static void run_regular_compaction(table_for_tests& cf) {
    auto& cm = cf->get_compaction_manager();
    cf->trigger_compaction();
    // trigger_compaction() registers the tasks before it returns, and they stay registered until
    // they're done. await_ongoing_compactions() wouldn't do: it doesn't wait for a task which
    // is registered, but hasn't started to run yet. The tasks run on the views of the table's
    // compaction group, not on cf.as_compaction_group_view(), so wait for all of them.
    do_until([&cm] { return cm.get_compactions().empty(); }, [] {
        return sleep(std::chrono::milliseconds(1));
    }).get();
    BOOST_REQUIRE_EQUAL(cm.get_stats().active_tasks, 0);
    BOOST_REQUIRE_EQUAL(cm.get_stats().errors, 0);
}

// Splices the halves of a merged tablet the way it happens in production: regular compaction
// picks the job and runs it. Afterwards the table holds one run, of the same sstables, which
// has a new identifier. That's in memory only: on disk, the sstables are as they were.
SEASTAR_TEST_CASE(ics_splice_compaction_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_ics_schema_for_splicing("ics_splice_compaction_test");
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto keys = tests::generate_partition_keys(16, s);
        auto [left, right] = add_merged_halves(env, cf, keys);
        BOOST_REQUIRE_EQUAL(main_runs(cf).size(), 2);
        // A run goes by the run identifier of its sstables, so those are noted before they change.
        auto left_id = left->run_identifier();
        auto right_id = right->run_identifier();
        auto sstables_before = *cf->get_sstables();
        auto dir = fs::path(fmt::to_string((*left->all().begin())->get_filename())).parent_path();
        auto count_files = [&] {
            return std::ranges::distance(fs::directory_iterator(dir), fs::directory_iterator());
        };
        auto files_before = count_files();

        run_regular_compaction(cf);

        auto runs = main_runs(cf);
        BOOST_REQUIRE_EQUAL(runs.size(), 1);
        auto& spliced = runs.front();
        BOOST_REQUIRE(spliced->run_identifier() != left_id);
        BOOST_REQUIRE(spliced->run_identifier() != right_id);
        // The run holds the same sstables as before, which the table has no others of.
        BOOST_REQUIRE((spliced->all() | std::ranges::to<std::unordered_set>()) == sstables_of({left, right}));
        BOOST_REQUIRE(*cf->get_sstables() == sstables_before);
        for (auto& sst : spliced->all()) {
            BOOST_REQUIRE(sst->run_identifier() == spliced->run_identifier());
        }
        // Nothing was written, so the sstables are known by their old run identifiers when loaded again.
        BOOST_REQUIRE_EQUAL(count_files(), files_before);
        for (auto& [run, id] : {std::pair(left, left_id), std::pair(right, right_id)}) {
            for (auto& sst : run->all()) {
                BOOST_REQUIRE(env.reusable_sst(sst).get()->run_identifier() == id);
            }
        }
        BOOST_REQUIRE_EQUAL(count_partitions(env, cf), keys.size());

        // Nothing is left to compact.
        auto control = make_strategy_control_for_test(false);
        BOOST_REQUIRE(cf->get_compaction_strategy().get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get().sstables.empty());
        BOOST_REQUIRE_EQUAL(cf->estimate_pending_compactions().get(), 0);
    });
}

// A splice leaves the sstables as they are, so the ones which require cleanup still do afterwards.
SEASTAR_TEST_CASE(ics_splice_requiring_cleanup_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_ics_schema_for_splicing("ics_splice_requiring_cleanup_test");
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto& cm = cf->get_compaction_manager();
        auto keys = tests::generate_partition_keys(16, s);
        auto [left, right] = add_merged_halves(env, cf, keys);

        // The node owns the keys of the right half only, so the left half requires cleanup.
        auto owned_ranges = make_lw_shared<const dht::token_range_vector>(dht::token_range_vector{
                dht::token_range::make_starting_with({keys[8].token(), true})});
        auto& view = cf->compaction_group_view_for_sstable(*left->all().begin());
        env.test_compaction_manager().mark_sstables_requiring_cleanup(view, left->all() | std::ranges::to<std::vector>(), owned_ranges);
        BOOST_REQUIRE_EQUAL(cm.sstables_requiring_cleanup(view).size(), left->all().size());

        run_regular_compaction(cf);

        BOOST_REQUIRE_EQUAL(main_runs(cf).size(), 1);
        BOOST_REQUIRE_EQUAL(cm.sstables_requiring_cleanup(view).size(), left->all().size());
        BOOST_REQUIRE_EQUAL(count_partitions(env, cf), keys.size());
    });
}

static schema_ptr make_twcs_schema_for_splicing(const char* name) {
    auto builder = schema_builder(this_smp_shard_count(), "tests", name)
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("value", bytes_type);
    builder.set_compaction_strategy(compaction::compaction_strategy_type::time_window);
    // The window is long so that data written with the current time doesn't end up in two windows.
    builder.set_compaction_strategy_options({
            {compaction::incremental_compaction_strategy_options::MIN_SSTABLE_SIZE_KEY, "0"},
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "DAYS"},
            {compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "3650"},
    });
    builder.set_min_compaction_threshold(2);
    return builder.build();
}

// Disjoint runs of a window, such as the halves of a merged tablet, are spliced rather than
// rewritten, in the active window and in a past one. The final compaction of a window still compacts.
SEASTAR_TEST_CASE(twcs_splice_job_test) {
    return test_env::do_with_async([] (test_env& env) {
        using namespace std::chrono;
        auto s = make_twcs_schema_for_splicing("twcs_splice_job_test");
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto control = make_strategy_control_for_test(false);
        auto keys = tests::generate_partition_keys(16, s);
        constexpr uint64_t gb = 1024 * 1024 * 1024;
        std::map<sstring, sstring> options = {
                { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_UNIT_KEY, "HOURS" },
                { compaction::time_window_compaction_strategy_options::COMPACTION_WINDOW_SIZE_KEY, "1" },
        };
        compaction::time_window_compaction_strategy twcs(options);
        const auto window_size = duration_cast<seconds>(hours(1));
        // Fixed windows, so that the test doesn't depend on the clock.
        const api::timestamp_type now = duration_cast<microseconds>(hours(1000)).count();
        const api::timestamp_type past = now - duration_cast<microseconds>(hours(2)).count();
        const auto past_window = compaction::time_window_compaction_strategy::get_window_lower_bound(window_size, past);

        auto make_run = [&] (unsigned first, unsigned last, uint64_t fragment_size, api::timestamp_type ts) {
            return make_fake_run(env, s, keys, first, last, fragment_size, ts, ts);
        };
        auto to_set = [] (const std::vector<shared_sstable>& sstables) {
            return sstables | std::ranges::to<std::unordered_set>();
        };
        // Returns the job for the runs of a single window, which may need its final compaction.
        auto job_for = [&] (api::timestamp_type ts, std::vector<frozen_sstable_run> runs, bool final_compaction = false) {
            auto state = cf.as_compaction_group_view().get_compaction_strategy_state().get<compaction::time_window_compaction_strategy_state_ptr>();
            if (final_compaction) {
                state->recent_active_windows.insert(past_window);
            } else {
                state->recent_active_windows.erase(past_window);
            }
            compaction::time_window_compaction_strategy::buckets_t buckets;
            buckets[compaction::time_window_compaction_strategy::get_window_lower_bound(window_size, ts)] = std::move(runs);
            return twcs.newest_bucket(cf.as_compaction_group_view(), *control, std::move(buckets), 2, 32,
                    compaction::time_window_compaction_strategy::get_window_lower_bound(window_size, now), *state);
        };

        for (auto ts : {past, now}) {
            // The halves of a merged tablet are spliced into a new run.
            auto left = make_run(0, 8, gb, ts);
            auto right = make_run(8, 16, gb + 1, ts);
            auto job = job_for(ts, {left, right});
            BOOST_REQUIRE(job.splice);
            BOOST_REQUIRE(job.run_identifier != left->run_identifier());
            BOOST_REQUIRE(job.run_identifier != right->run_identifier());
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({left, right}));

            // Runs which overlap one another are compacted.
            auto a = make_run(0, 8, gb, ts);
            auto b = make_run(4, 12, gb, ts);
            job = job_for(ts, {a, b});
            BOOST_REQUIRE(!job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({a, b}));

            // Disjoint runs below min_sstable_size are compacted, so that the window doesn't keep
            // their small sstables for good.
            auto small_left = make_run(0, 8, 1024 * 1024, ts);
            auto small_right = make_run(8, 16, 1024 * 1024, ts);
            job = job_for(ts, {small_left, small_right});
            BOOST_REQUIRE(!job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({small_left, small_right}));

            // Disjoint runs with data of an earlier window too are compacted, which segregates
            // that data into its own window.
            auto old_left = make_fake_run(env, s, keys, 0, 8, gb, ts - duration_cast<microseconds>(hours(1)).count(), ts);
            auto old_right = make_run(8, 16, gb + 1, ts);
            job = job_for(ts, {old_left, old_right});
            BOOST_REQUIRE(!job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({old_left, old_right}));

            // Runs which aren't all disjoint are compacted, as a partial splice could leave the
            // rest below the threshold.
            auto left2 = make_run(0, 8, gb + 2, ts);
            job = job_for(ts, {left, right, left2});
            BOOST_REQUIRE(!job.splice);
            BOOST_REQUIRE(to_set(job.sstables) == sstables_of({left, right, left2}));
        }

        // The final compaction of a past window compacts its disjoint runs, so it leaves one run on disk.
        auto left = make_run(0, 8, gb, past);
        auto right = make_run(8, 16, gb + 1, past);
        auto job = job_for(past, {left, right}, true);
        BOOST_REQUIRE(!job.splice);
        BOOST_REQUIRE(to_set(job.sstables) == sstables_of({left, right}));
    });
}

// Regular compaction splices the halves of a merged tablet in the active window: nothing is
// written, and the window is left with a single run of the same sstables.
SEASTAR_TEST_CASE(twcs_splice_compaction_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_twcs_schema_for_splicing("twcs_splice_compaction_test");
        auto cf = env.make_table_for_tests(s);
        auto close_cf = deferred_stop(cf);
        auto keys = tests::generate_partition_keys(16, s);
        auto [left, right] = add_merged_halves(env, cf, keys);
        BOOST_REQUIRE_EQUAL(main_runs(cf).size(), 2);
        auto sstables_before = *cf->get_sstables();
        auto dir = fs::path(fmt::to_string((*left->all().begin())->get_filename())).parent_path();
        auto count_files = [&] {
            return std::ranges::distance(fs::directory_iterator(dir), fs::directory_iterator());
        };
        auto files_before = count_files();

        run_regular_compaction(cf);

        auto runs = main_runs(cf);
        BOOST_REQUIRE_EQUAL(runs.size(), 1);
        BOOST_REQUIRE((runs.front()->all() | std::ranges::to<std::unordered_set>()) == sstables_of({left, right}));
        BOOST_REQUIRE(*cf->get_sstables() == sstables_before);
        BOOST_REQUIRE_EQUAL(count_files(), files_before);
        BOOST_REQUIRE_EQUAL(count_partitions(env, cf), keys.size());

        // Nothing is left to compact.
        auto control = make_strategy_control_for_test(false);
        BOOST_REQUIRE(cf->get_compaction_strategy().get_sstables_for_compaction(cf.as_compaction_group_view(), *control).get().sstables.empty());
        BOOST_REQUIRE_EQUAL(cf->estimate_pending_compactions().get(), 0);
    });
}
