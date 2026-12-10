/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/core/sstring.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/aligned_buffer.hh>
#include <seastar/util/closeable.hh>

#include "test/lib/scylla_test_case.hh"
#include "test/lib/test_services.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/key_utils.hh"
#include "test/lib/eventually.hh"
#include "utils/error_injection.hh"

#include "schema/schema.hh"
#include "schema/schema_builder.hh"

#include "sstables/sstables.hh"
#include "sstables/compress.hh"
#include "compaction/compaction.hh"
#include "compaction/compaction_manager.hh"
#include "replica/compaction_group.hh"

using namespace sstables;

static sstables::shared_sstable generate_sstable(schema_ptr s, std::function<shared_sstable()> sst_gen, noncopyable_function<bool(dht::token)> token_filter) {
    auto make_insert = [&] (const dht::decorated_key& key) {
        static thread_local int32_t value = 1;

        mutation m(s, key);
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(value++)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(value)), api::timestamp_clock::now().time_since_epoch().count());
        return m;
    };

    auto keys = tests::generate_partition_keys(100, s);
    utils::chunked_vector<mutation> muts;

    muts.reserve(keys.size());
    for (auto& k : keys) {
        if (token_filter(k.token())) {
            muts.push_back(make_insert(k));
        }
    }
    return make_sstable_containing(sst_gen, std::move(muts)).get();
}

static sstables::shared_sstable sstable_that_needs_split(schema_ptr s, std::function<shared_sstable()> sst_gen) {
    return generate_sstable(std::move(s), std::move(sst_gen), [] (dht::token) { return true; });
}

class single_compaction_group : public compaction::compaction_group_view {
private:
    schema_ptr _schema;
    sstables::sstables_manager& _sst_man;
    sstables::sstable_set _main_set;
    sstables::sstable_set _maintenance_set;
    std::vector<sstables::shared_sstable> _compacted_undeleted_sstables;
    mutable compaction::compaction_strategy _compaction_strategy;
    compaction::compaction_strategy_state _compaction_strategy_state;
    tombstone_gc_state _tombstone_gc_state;
    compaction::compaction_backlog_tracker _backlog_tracker;
    condition_variable _staging_done_condition;
    std::function<shared_sstable()> _sstable_factory;
    mutable tests::reader_concurrency_semaphore_wrapper _semaphore;
public:
    single_compaction_group(table_for_tests& t, sstables::sstables_manager& sst_man, std::function<shared_sstable()> sstable_factory)
            : _schema(t.schema())
            , _sst_man(sst_man)
            , _main_set(sstables::make_partitioned_sstable_set(_schema))
            , _maintenance_set(sstables::make_partitioned_sstable_set(_schema))
            , _compaction_strategy(compaction::make_compaction_strategy(_schema->compaction_strategy(), _schema->compaction_strategy_options()))
            , _compaction_strategy_state(compaction::compaction_strategy_state::make(_compaction_strategy))
            , _tombstone_gc_state(tombstone_gc_state::for_tests())
            , _backlog_tracker(_compaction_strategy.make_backlog_tracker())
            , _sstable_factory(std::move(sstable_factory))
    {
        t->get_compaction_manager().add(*this);
    }

    future<> stop(table_for_tests& t) {
        return t->get_compaction_manager().remove(*this);
    }

    void rebuild_main_set(std::vector<shared_sstable> to_add, std::vector<shared_sstable> to_remove) {
        for (auto& sst : to_remove) {
            _main_set.erase(sst);
        }
        for (auto& sst : to_add) {
            _main_set.insert(sst);
        }
    }

    virtual dht::token_range token_range() const noexcept override { return dht::token_range::make(dht::first_token(), dht::last_token()); }
    virtual const schema_ptr& schema() const noexcept override { return _schema; }
    virtual unsigned min_compaction_threshold() const noexcept override { return _schema->min_compaction_threshold(); }
    virtual std::optional<std::chrono::seconds> scrub_period() const noexcept override { return std::nullopt; }
    virtual unsigned effective_compaction_min_threshold() const noexcept override { return compaction::effective_min_threshold(min_compaction_threshold(), false); }
    virtual future<lw_shared_ptr<const sstables::sstable_set>> main_sstable_set() const override { co_return make_lw_shared<const sstables::sstable_set>(_main_set); }
    virtual future<lw_shared_ptr<const sstables::sstable_set>> maintenance_sstable_set() const override { co_return make_lw_shared<const sstables::sstable_set>(_maintenance_set); }
    virtual lw_shared_ptr<const sstables::sstable_set> sstable_set_for_tombstone_gc(const ::schema&) const override { return make_lw_shared<const sstables::sstable_set>(_main_set); }
    virtual bool skip_memtable_for_tombstone_gc(const ::schema&) const noexcept override { return false; }
    virtual std::unordered_set<sstables::shared_sstable> fully_expired_sstables(const std::vector<sstables::shared_sstable>& sstables, gc_clock::time_point compaction_time) const override { return {}; }
    virtual const std::vector<sstables::shared_sstable>& compacted_undeleted_sstables() const noexcept override { return _compacted_undeleted_sstables; }
    virtual compaction::compaction_strategy& get_compaction_strategy() const noexcept override { return _compaction_strategy; }
    virtual compaction::compaction_strategy_state& get_compaction_strategy_state() noexcept override { return _compaction_strategy_state; }
    virtual reader_permit make_compaction_reader_permit() const override { return _semaphore.make_permit(); }
    virtual sstables::sstables_manager& get_sstables_manager() noexcept override { return _sst_man; }
    virtual sstables::shared_sstable make_sstable(sstables::sstable_state) const override { return _sstable_factory(); }
    virtual sstables::shared_sstable make_sstable(sstables::sstable_state, sstables::sstable_version_types) const override { return _sstable_factory(); }
    virtual sstables::sstable_writer_config configure_writer(sstring origin) const override { return _sst_man.configure_writer(std::move(origin)); }
    virtual api::timestamp_type min_memtable_timestamp() const override { return api::min_timestamp; }
    virtual api::timestamp_type min_memtable_live_timestamp() const override { return api::min_timestamp; }
    virtual api::timestamp_type min_memtable_live_row_marker_timestamp() const override { return api::min_timestamp; }
    virtual bool memtable_has_key(const dht::decorated_key& key) const override { return false; }
    virtual future<> on_compaction_completion(compaction::compaction_completion_desc desc, sstables::offstrategy offstrategy) override {
        testlog.info("Adding {} sstable(s), removing {} sstables", desc.new_sstables.size(), desc.old_sstables.size());
        rebuild_main_set(desc.new_sstables, desc.old_sstables);
        return make_ready_future<>();
    }
    virtual future<> set_run_identifier(std::vector<sstables::shared_sstable> sstables, sstables::run_id run_identifier) override {
        for (auto& sst : sstables) {
            _main_set.erase(sst);
        }
        for (auto& sst : sstables) {
            sst->set_run_identifier(run_identifier);
            _main_set.insert(sst);
        }
        return make_ready_future<>();
    }
    virtual bool is_auto_compaction_disabled_by_user() const noexcept override { return false; }
    virtual bool tombstone_gc_enabled() const noexcept override { return false; }
    virtual tombstone_gc_state get_tombstone_gc_state() const noexcept override { return _tombstone_gc_state; }
    virtual compaction::compaction_backlog_tracker& get_backlog_tracker() override { return _backlog_tracker; }
    virtual const std::string get_group_id() const noexcept override { return "0"; }
    void add_compacted_bytes(uint64_t) noexcept override {}
    virtual seastar::condition_variable& get_staging_done_condition() noexcept override { return _staging_done_condition; }
    dht::token_range get_token_range_after_split(const dht::token& t) const noexcept override { return dht::token_range(); }
    int64_t get_sstables_repaired_at() const noexcept override { return 0; }
};

SEASTAR_TEST_CASE(basic_compaction_group_splitting_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "compaction_group_splitting")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", int32_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        auto s = builder.build();

        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();

        auto sst_factory = env.make_sst_factory(s);
        auto classifier = [] (dht::token t) -> mutation_writer::token_group_id {
            return dht::compaction_group_of(1, t);
        };
        auto sstable_needs_split = [&] (const sstables::shared_sstable& sst) {
            return classifier(sst->get_first_decorated_key().token()) != classifier(sst->get_last_decorated_key().token());
        };

        auto run_test = [&] (std::vector<sstables::shared_sstable> ssts, size_t expected_output, noncopyable_function<void(const sstables::shared_sstable&)> validate) {
            auto compaction_group = std::make_unique<single_compaction_group>(t, env.manager(), sst_factory);

            compaction_group->rebuild_main_set(ssts, {});

            auto& cm = t->get_compaction_manager();
            auto expected_compaction_size = std::ranges::fold_left(ssts | std::views::transform([&] (auto& sst) {
                // sstables that doesn't need split will have compaction bypassed.
                return sstable_needs_split(sst) ? sst->bytes_on_disk() : size_t(0);
            }), int64_t(0), std::plus{});

            auto ret = cm.perform_split_compaction(*compaction_group, compaction::compaction_type_options::split{classifier}, tasks::make_empty_task_info()).get();
            BOOST_REQUIRE_EQUAL(ret->start_size, expected_compaction_size);

            BOOST_REQUIRE(compaction_group->main_sstable_set().get()->size() == expected_output);
            compaction_group->main_sstable_set().get()->for_each_sstable([&] (const sstables::shared_sstable& sst) {
                BOOST_REQUIRE(!sstable_needs_split(sst));
                validate(sst);
            });
            compaction_group->stop(t).get();
        };

        // sstable that needs split case will generate 2 sstables, one for left, another for right.
        {
            auto input = sstable_that_needs_split(s, sst_factory);
            std::unordered_set<mutation_writer::token_group_id> expected_ids { 0, 1 };
            run_test({ input }, 2, [&] (const sstables::shared_sstable& sst) {
                BOOST_REQUIRE(expected_ids.erase(classifier(sst->get_first_decorated_key().token())) == 1);
            });
            BOOST_REQUIRE(expected_ids.empty());
        }
        // sstable that doesn't need split won't actually be compacted
        {
            auto input = generate_sstable(s, sst_factory, [&] (dht::token t) { return classifier(t) == 0; });
            run_test({ input }, 1, [&] (const sstables::shared_sstable& sst) {
                BOOST_REQUIRE(sst->generation() == input->generation());
                BOOST_REQUIRE_EQUAL(0, classifier(sst->get_first_decorated_key().token()));
            });
        }

        // combination of both cases
        {
            auto input1 = sstable_that_needs_split(s, sst_factory);
            auto input2 = generate_sstable(s, sst_factory, [&] (dht::token t) { return classifier(t) == 0; });
            bool found_input2 = false;
            run_test({ input1, input2 }, 3, [&] (const sstables::shared_sstable& sst) {
                found_input2 |= sst->generation() == input2->generation();
            });
            BOOST_REQUIRE(found_input2);
        }
    });
}

// A split compaction stops a running split compaction of the same group. It must
// split the sstable that the stopped compaction held, and not skip it.
// Reproduces SCYLLADB-6895.
SEASTAR_TEST_CASE(split_compaction_after_stopped_compaction_test) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "split_compaction_after_stopped_compaction")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", int32_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        auto s = builder.build();

        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();

        auto sst_factory = env.make_sst_factory(s);
        auto classifier = [] (dht::token t) -> mutation_writer::token_group_id {
            return dht::compaction_group_of(1, t);
        };
        auto sstable_needs_split = [&] (const sstables::shared_sstable& sst) {
            return classifier(sst->get_first_decorated_key().token()) != classifier(sst->get_last_decorated_key().token());
        };

        auto compaction_group = std::make_unique<single_compaction_group>(t, env.manager(), sst_factory);
        auto stop_compaction_group = defer([&] () noexcept { compaction_group->stop(t).get(); });
        auto input = sstable_that_needs_split(s, sst_factory);
        auto input_size = input->bytes_on_disk();
        compaction_group->rebuild_main_set({ input }, {});
        auto& cm = t->get_compaction_manager();

        // The first split compaction holds the input sstable and waits in the injection until it is stopped.
        utils::get_local_injector().enable("split_sstable_rewrite", true /* one_shot */);
        auto stopped = cm.perform_split_compaction(*compaction_group, compaction::compaction_type_options::split{classifier}, tasks::make_empty_task_info());
        BOOST_REQUIRE(eventually_true([] {
            return utils::get_local_injector().enter_count("split_sstable_rewrite") == 1;
        }));

        auto ret = cm.perform_split_compaction(*compaction_group, compaction::compaction_type_options::split{classifier}, tasks::make_empty_task_info()).get();
        // The injection makes the first split compaction throw when it is stopped.
        BOOST_REQUIRE_THROW(stopped.get(), compaction::compaction_stopped_exception);

        BOOST_REQUIRE(ret);
        BOOST_REQUIRE_EQUAL(ret->start_size, input_size);
        BOOST_REQUIRE_EQUAL(compaction_group->main_sstable_set().get()->size(), 2);
        compaction_group->main_sstable_set().get()->for_each_sstable([&] (const sstables::shared_sstable& sst) {
            BOOST_REQUIRE(!sstable_needs_split(sst));
        });
    });
}

// A scrub stops a split compaction that holds an sstable. The scrub lists all
// sstables, so it holds that sstable too. While it does, regular compaction must
// not be able to pick the sstable and unlink it under the scrub.
// Reproduces SCYLLADB-6895.
SEASTAR_TEST_CASE(scrub_after_stopped_compaction_test) {
#ifndef SCYLLA_ENABLE_ERROR_INJECTION
    fmt::print("Skipping test as it depends on error injection. Please run in mode where it's enabled (debug,dev).\n");
    return make_ready_future();
#endif
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "scrub_after_stopped_compaction")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", int32_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        auto s = builder.build();

        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();

        auto sst_factory = env.make_sst_factory(s);
        auto classifier = [] (dht::token t) -> mutation_writer::token_group_id {
            return dht::compaction_group_of(1, t);
        };

        auto compaction_group = std::make_unique<single_compaction_group>(t, env.manager(), sst_factory);
        auto stop_compaction_group = defer([&] () noexcept { compaction_group->stop(t).get(); });
        auto input = sstable_that_needs_split(s, sst_factory);
        compaction_group->rebuild_main_set({ input }, {});
        auto& cm = t->get_compaction_manager();
        auto& sem = env.test_compaction_manager().maintenance_ops_semaphore();

        // The split compaction holds the input sstable and the maintenance semaphore,
        // and waits in the injection until it is stopped.
        utils::get_local_injector().enable("split_sstable_rewrite", true /* one_shot */);
        auto stopped = cm.perform_split_compaction(*compaction_group, compaction::compaction_type_options::split{classifier}, tasks::make_empty_task_info());
        BOOST_REQUIRE(eventually_true([] {
            return utils::get_local_injector().enter_count("split_sstable_rewrite") == 1;
        }));

        // Wait for the semaphore before the scrub does, so the scrub waits for it while it holds the sstable.
        auto units_fut = get_units(sem, 1);
        compaction::compaction_type_options::scrub opts;
        opts.operation_mode = compaction::compaction_type_options::scrub::mode::skip;
        auto scrub = cm.perform_sstable_scrub(*compaction_group, opts, tasks::make_empty_task_info());
        BOOST_REQUIRE_THROW(stopped.get(), compaction::compaction_stopped_exception);
        auto units = units_fut.get();
        BOOST_REQUIRE(eventually_true([&] { return sem.waiters() == 1; }));

        // Check that regular compaction can't pick the sstable that the scrub holds.
        auto candidates = env.test_compaction_manager().get_candidates(*compaction_group).get();
        BOOST_REQUIRE(!std::ranges::contains(candidates, input));

        units.return_all();
        scrub.get();
    });
}

static mutation_reader sstable_reader(shared_sstable sst, schema_ptr s, reader_permit permit) {
    return sst->as_mutation_source().make_mutation_reader(s, std::move(permit), query::full_partition_range, s->full_slice());
}

SEASTAR_TEST_CASE(compactions_dont_cross_group_boundary_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto builder = schema_builder(this_smp_shard_count(), "tests", "compactions_dont_cross_group_boundary")
                .with_column("id", utf8_type, column_kind::partition_key)
                .with_column("cl", int32_type, column_kind::clustering_key)
                .with_column("value", int32_type);
        auto s = builder.build();

        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();

        // Disable auto compaction to allow us to trigger compaction manually later.
        t->disable_auto_compaction().get();

        auto is_unrepaired = [] (dht::token t) { return t.raw() % 3 == 0; };
        auto is_repairing = [] (dht::token t) { return t.raw() % 3 == 1; };
        auto is_repaired = [] (dht::token t) { return t.raw() % 3 == 2; };

        auto sst_factory = env.make_sst_factory(s);
        auto generate_sstables = [&] (std::function<bool(dht::token)> filter) {
            for (int i = 0; i < 4; i++) {
                t->add_sstable_and_update_cache(generate_sstable(s, sst_factory, filter)).get();
            }
        };
        generate_sstables(is_unrepaired);
        generate_sstables(is_repairing);
        generate_sstables(is_repaired);

        auto repair_token_classifier = [&] (dht::token t) -> replica::repair_sstable_classification {
            if (is_unrepaired(t)) {
                return replica::repair_sstable_classification::unrepaired;
            } else if (is_repairing(t)) {
                return replica::repair_sstable_classification::repairing;
            }
            return replica::repair_sstable_classification::repaired;
        };
        auto repair_sstable_classifier = [&] (const sstables::shared_sstable& sst, int64_t sstables_repaired_at) -> replica::repair_sstable_classification {
            return repair_token_classifier(sst->get_first_decorated_key().token());
        };
        t.set_repair_sstable_classifier(repair_sstable_classifier);

        for (int i = 0; i < 4; i++) {
            t->compact_all_sstables(tasks::make_empty_task_info()).get();
        }

        auto validate_sstable = [&] (const sstables::shared_sstable& sst) {
            auto reader = sstable_reader(sst, s, env.make_reader_permit()); // reader holds sst and s alive.
            auto close_reader = deferred_close(reader);

            auto expected_classification = repair_sstable_classifier(sst, 0);

            while (auto m = read_mutation_from_mutation_reader(reader).get()) {
                BOOST_REQUIRE(repair_token_classifier(m->decorated_key().token()) == expected_classification);
            }
        };
        auto all_sstables = t->get_sstables();
        for (auto& sst : *all_sstables) {
            validate_sstable(sst);
        }
    });
}

static schema_ptr make_rates_test_schema(const char* name) {
    return schema_builder(this_smp_shard_count(), "tests", name)
            .with_column("id", utf8_type, column_kind::partition_key)
            .with_column("cl", int32_type, column_kind::clustering_key)
            .with_column("value", int32_type)
            .build();
}

static mutation make_partition(schema_ptr s, const dht::decorated_key& key, int rows) {
    mutation m(s, key);
    for (int i = 0; i < rows; ++i) {
        auto c_key = clustering_key::from_exploded(*s, {int32_type->decompose(i)});
        m.set_clustered_cell(c_key, bytes("value"), data_value(int32_t(i)), api::new_timestamp());
    }
    return m;
}

// The progress monitor counts a compaction's input once: credit_up_to() returns only what
// wasn't counted yet, whether given the progress while the compaction runs or the input size
// when it ends.
SEASTAR_THREAD_TEST_CASE(compaction_progress_monitor_credits_input_once_test) {
    compaction::compaction_progress_monitor monitor;
    BOOST_REQUIRE_EQUAL(monitor.credit_up_to(100), 100);
    BOOST_REQUIRE_EQUAL(monitor.credit_up_to(100), 0);
    BOOST_REQUIRE_EQUAL(monitor.credit_up_to(250), 150);
    BOOST_REQUIRE_EQUAL(monitor.credit_up_to(200), 0);
    // The rest of the input when the compaction ends.
    BOOST_REQUIRE_EQUAL(monitor.credit_up_to(1000), 750);
    BOOST_REQUIRE_EQUAL(monitor.credit_up_to(1000), 0);
}

// The input of a regular compaction is counted in full by the time it ends, and nothing is
// left to count after that.
SEASTAR_THREAD_TEST_CASE(compaction_group_credits_regular_compaction_input_once_test) {
    test_env::do_with_async([] (test_env& env) {
        auto s = make_rates_test_schema("compaction_group_credits");
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        t->disable_auto_compaction().get();
        auto rates = [&] { return t.as_compaction_backlog_source().rates(); };

        // The same partition every time, so compaction rewrites the sstables rather than
        // splicing them, as their key ranges would be disjoint otherwise.
        auto key = tests::generate_partition_key(s);
        for (int i = 0; i < 4; ++i) {
            t->apply(make_partition(s, key, 1000));
            t->flush().get();
        }
        BOOST_REQUIRE_EQUAL(t->sstables_count(), 4);
        uint64_t input_data_size = 0;
        for (const auto& sst : *t->get_sstables()) {
            input_data_size += sst->data_size();
        }

        auto& cm = t->get_compaction_manager();
        t->enable_auto_compaction();
        t->trigger_compaction();
        // The compaction may not have started yet when the first wait begins. Bounded, so a
        // compaction that fails ends the test rather than hanging it.
        eventually_true([&] {
            cm.await_ongoing_compactions(nullptr).get();
            return t->sstables_count() == 1;
        });
        BOOST_REQUIRE_EQUAL(t->sstables_count(), 1);
        BOOST_REQUIRE_EQUAL(rates().compacted_bytes.amount(), input_data_size);
        // Nothing is left to count after it ended.
        BOOST_REQUIRE_EQUAL(cm.credit_compaction_progress(), 0);
        BOOST_REQUIRE_EQUAL(rates().compacted_bytes.amount(), input_data_size);
    }).get();
}

// Whether the sstable was written by regular compaction, rather than by another kind, like
// major, or by a memtable flush.
static bool has_regular_compaction_origin(const sstables::shared_sstable& sst) {
    return sst->get_origin() == "compaction";
}

// A compaction group measures the rates of its memtable flushes and regular compactions.
SEASTAR_TEST_CASE(compaction_group_rates_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_rates_test_schema("compaction_group_rates");
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        // Nothing gets compacted until the test says so.
        t->disable_auto_compaction().get();
        auto rates = [&] { return t.as_compaction_backlog_source().rates(); };

        auto initial = rates();
        BOOST_REQUIRE_EQUAL(initial.flushed_bytes.amount(), 0);
        BOOST_REQUIRE_EQUAL(initial.compacted_bytes.amount(), 0);
        BOOST_REQUIRE_EQUAL(initial.compacted_bytes_long.amount(), 0);

        // Flushes close enough in size to be compacted together later. They hold the same
        // partition, so compaction rewrites them rather than splicing them, as their key
        // ranges would be disjoint otherwise.
        auto key = tests::generate_partition_key(s);
        const int rows[] = {100, 120, 140};
        for (int i = 0; i < 3; ++i) {
            t->apply(make_partition(s, key, rows[i]));
            t->flush().get();
        }
        BOOST_REQUIRE_EQUAL(t->sstables_count(), 3);

        double bytes = 0;
        for (const auto& sst : *t->get_sstables()) {
            bytes += sst->data_size();
        }
        auto after_flushes = rates();
        BOOST_REQUIRE_EQUAL(after_flushes.flushed_bytes.amount(), bytes);
        BOOST_REQUIRE_EQUAL(after_flushes.compacted_bytes.amount(), 0);
        // While their windows haven't filled, all rates cover the time since the group
        // was created.
        BOOST_REQUIRE(after_flushes.compacted_bytes.interval() == after_flushes.flushed_bytes.interval());
        BOOST_REQUIRE(after_flushes.compacted_bytes_long.interval() == after_flushes.flushed_bytes.interval());

        // Regular compaction counts.
        t->enable_auto_compaction();
        t->trigger_compaction();
        // The compaction may not have started yet when the first wait begins. Bounded, so a
        // compaction that fails ends the test rather than hanging it.
        eventually_true([&] {
            t->get_compaction_manager().await_ongoing_compactions(nullptr).get();
            return rates().compacted_bytes.amount() > 0;
        });
        auto compacted = rates();
        BOOST_REQUIRE_GT(compacted.compacted_bytes.amount(), 0);
        // Both windows still cover everything since the table started.
        BOOST_REQUIRE_EQUAL(compacted.compacted_bytes_long.amount(), compacted.compacted_bytes.amount());
        BOOST_REQUIRE(std::ranges::any_of(*t->get_sstables(), has_regular_compaction_origin));
    });
}

// Only regular compaction, the one the compaction controller drives, counts toward the
// compaction rate. Other kinds, like major, have types of their own.
SEASTAR_THREAD_TEST_CASE(compaction_group_rates_ignore_non_regular_compaction_test) {
    test_env::do_with_async([] (test_env& env) {
        auto s = make_rates_test_schema("compaction_group_rates_ignore_major");
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        // Keeps regular compaction from compacting the flushed sstables before major does.
        t->disable_auto_compaction().get();
        auto rates = [&] { return t.as_compaction_backlog_source().rates(); };

        auto keys = tests::generate_partition_keys(2, s);
        for (const auto& key : keys) {
            t->apply(make_partition(s, key, 10));
            t->flush().get();
        }
        t->compact_all_sstables(tasks::make_empty_task_info(), replica::table::do_flush::no).get();
        BOOST_REQUIRE_EQUAL(t->sstables_count(), 1);
        BOOST_REQUIRE(!has_regular_compaction_origin(*t->get_sstables()->begin()));

        BOOST_REQUIRE_GT(rates().flushed_bytes.amount(), 0);
        BOOST_REQUIRE_EQUAL(rates().compacted_bytes.amount(), 0);
    }).get();
}
