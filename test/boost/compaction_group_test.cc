/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <cmath>

#include <seastar/core/sstring.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/aligned_buffer.hh>
#include <seastar/util/closeable.hh>
#include <seastar/core/manual_clock.hh>

#include "test/lib/scylla_test_case.hh"
#include "test/lib/test_services.hh"
#include "test/lib/reader_concurrency_semaphore.hh"
#include "test/lib/sstable_utils.hh"
#include "test/lib/random_utils.hh"
#include "test/lib/key_utils.hh"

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
    void add_completed_compaction(uint64_t, uint64_t) noexcept override {}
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
        auto rates = [&] { return t.as_compaction_backlog_source().stats().rates; };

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
        // The compaction may not have started yet when the first wait begins.
        while (t->sstables_count() != 1) {
            seastar::thread::yield();
            cm.await_ongoing_compactions(nullptr).get();
        }
        BOOST_REQUIRE_EQUAL(rates().completed_input_bytes.amount(), input_data_size);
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

// A compaction group measures the rates of its memtable flushes and regular compactions,
// and the average flush size, weighted by size.
SEASTAR_TEST_CASE(compaction_group_rates_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_rates_test_schema("compaction_group_rates");
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        // Nothing gets compacted until the test says so.
        t->disable_auto_compaction().get();
        auto rates = [&] { return t.as_compaction_backlog_source().stats().rates; };

        auto initial = rates();
        BOOST_REQUIRE_EQUAL(initial.flushed_bytes.amount(), 0);
        BOOST_REQUIRE_EQUAL(initial.mean_flush_size, 0);
        BOOST_REQUIRE_EQUAL(initial.compacted_bytes.amount(), 0);
        BOOST_REQUIRE_EQUAL(initial.compacted_bytes_long.amount(), 0);

        // Flushes of different sizes, close enough to be compacted together later. They hold
        // the same partition, so compaction rewrites them rather than splicing them, as their
        // key ranges would be disjoint otherwise.
        auto key = tests::generate_partition_key(s);
        const int rows[] = {100, 120, 140};
        for (int i = 0; i < 3; ++i) {
            t->apply(make_partition(s, key, rows[i]));
            t->flush().get();
        }
        BOOST_REQUIRE_EQUAL(t->sstables_count(), 3);

        double bytes = 0;
        double squared_bytes = 0;
        for (const auto& sst : *t->get_sstables()) {
            bytes += sst->data_size();
            squared_bytes += double(sst->data_size()) * sst->data_size();
        }
        auto after_flushes = rates();
        BOOST_REQUIRE_EQUAL(after_flushes.flushed_bytes.amount(), bytes);
        BOOST_REQUIRE_CLOSE(after_flushes.mean_flush_size, squared_bytes / bytes, 1e-6);
        BOOST_REQUIRE_EQUAL(after_flushes.compacted_bytes.amount(), 0);
        // While their windows haven't filled, all rates cover the time since the group
        // was created.
        BOOST_REQUIRE(after_flushes.compacted_bytes.interval() == after_flushes.flushed_bytes.interval());
        BOOST_REQUIRE(after_flushes.compacted_bytes_long.interval() == after_flushes.flushed_bytes.interval());

        // Regular compaction counts.
        t->enable_auto_compaction();
        t->trigger_compaction();
        // The compaction may not have started yet when the first wait begins.
        while (rates().completed_input_bytes.amount() == 0) {
            seastar::thread::yield();
            t->get_compaction_manager().await_ongoing_compactions(nullptr).get();
        }
        auto compacted = rates();
        BOOST_REQUIRE_GT(compacted.compacted_bytes.amount(), 0);
        // Both windows still cover everything since the table started.
        BOOST_REQUIRE_EQUAL(compacted.compacted_bytes_long.amount(), compacted.compacted_bytes.amount());
        // A compaction that ended reports what it read and wrote.
        BOOST_REQUIRE_GT(compacted.completed_input_bytes.amount(), 0);
        BOOST_REQUIRE_GT(compacted.completed_output_bytes.amount(), 0);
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
        auto rates = [&] { return t.as_compaction_backlog_source().stats().rates; };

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

// A memtable flush stores the group's rates, as they were before the flush, in the
// sstables it writes, with the time they were taken.
SEASTAR_TEST_CASE(memtable_flush_writes_rates_metadata_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_rates_test_schema("memtable_flush_rates_metadata");
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        t->disable_auto_compaction().get();

        auto keys = tests::generate_partition_keys(2, s);
        auto flush = [&] (const dht::decorated_key& key) {
            auto before = t->get_sstables();
            t->apply(make_partition(s, key, 100));
            t->flush().get();
            for (const auto& sst : *t->get_sstables()) {
                if (!before->contains(sst)) {
                    return sst;
                }
            }
            BOOST_FAIL("the flush wrote no sstable");
            return sstables::shared_sstable();
        };
        using enum sstables::rates_metadata_type;
        auto flushed_bytes = [] (const sstables::shared_sstable& sst) {
            auto rates = sst->get_rates_metadata();
            BOOST_REQUIRE(rates);
            for (auto type : {FlushedSquaredBytes, CompletedInputBytes, CompletedOutputBytes}) {
                BOOST_REQUIRE(rates->get<utils::units::bytes>(type));
            }
            auto flushed = rates->get<utils::units::bytes>(FlushedBytes);
            BOOST_REQUIRE(flushed);
            return *flushed;
        };

        using namespace std::chrono_literals;
        auto before = db_clock::now().time_since_epoch() / 1ms;
        auto first = flush(keys[0]);
        auto after = db_clock::now().time_since_epoch() / 1ms;
        BOOST_REQUIRE_LE(before, first->get_rates_metadata()->timestamp);
        BOOST_REQUIRE_LE(first->get_rates_metadata()->timestamp, after);
        // Nothing was flushed before the first flush.
        BOOST_REQUIRE_EQUAL(flushed_bytes(first).amount(), 0);

        // The second flush stores the first. The rates are empty while no clock tick passed
        // since the group was created.
        auto second = flushed_bytes(flush(keys[1]));
        BOOST_REQUIRE_EQUAL(second.amount(), second.interval().count() > 0 ? first->data_size() : 0);
    });
}

// Compaction writes to every output the newest rates metadata among its inputs, and none
// if no input has any.
SEASTAR_TEST_CASE(compaction_keeps_newest_rates_metadata_test) {
    return test_env::do_with_async([] (test_env& env) {
        auto s = make_rates_test_schema("compaction_rates_metadata");
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        auto sst_gen = env.make_sst_factory(s);

        auto keys = tests::generate_partition_keys(30, s);
        auto make_input = [&] (size_t first_key, std::optional<sstables::rates_metadata> rates) {
            utils::chunked_vector<mutation> muts;
            for (size_t i = first_key; i < first_key + 10; ++i) {
                muts.push_back(make_partition(s, keys[i], 10));
            }
            auto cfg = env.manager().configure_writer();
            cfg.rates = std::move(rates);
            return make_sstable_easy(env, make_memtable(s, muts).get(), cfg);
        };
        auto rates_at = [] (int64_t timestamp, double flushed) {
            sstables::rates_metadata rates{.timestamp = timestamp};
            rates.set(sstables::rates_metadata_type::FlushedBytes, utils::rate<utils::units::bytes>(flushed, std::chrono::seconds(600)));
            return rates;
        };
        auto newest = rates_at(2000, 200);

        // A small maximum sstable size makes the compaction write several outputs.
        auto compact = [&] (std::vector<sstables::shared_sstable> input) {
            constexpr uint64_t max_sstable_bytes = 1;
            auto desc = compaction::compaction_descriptor(std::move(input), compaction::compaction_descriptor::default_level, max_sstable_bytes);
            return compact_sstables(env, std::move(desc), t, sst_gen).get().new_sstables;
        };

        auto output = compact({make_input(0, rates_at(1000, 100)), make_input(10, newest), make_input(20, std::nullopt)});
        BOOST_REQUIRE_GT(output.size(), 1);
        for (const auto& sst : output) {
            BOOST_REQUIRE(sst->get_rates_metadata());
            BOOST_REQUIRE(*sst->get_rates_metadata() == newest);
        }

        for (const auto& sst : compact({make_input(20, std::nullopt)})) {
            BOOST_REQUIRE(!sst->get_rates_metadata());
        }
    });
}

// Until a compaction group's own rates cover their whole window, the newest rates stored in
// the sstables loaded or streamed into it stand in for them.
SEASTAR_TEST_CASE(compaction_group_uses_stored_rates_test) {
    return test_env::do_with_async([] (test_env& env) {
        using namespace std::chrono_literals;
        using rate = utils::rate<utils::units::bytes>;
        using enum sstables::rates_metadata_type;
        auto s = make_rates_test_schema("compaction_group_uses_stored_rates");
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        t->disable_auto_compaction().get();
        auto rates = [&] { return t.as_compaction_backlog_source().stats().rates; };

        // The group's own rates don't cover their window in this test.
        auto keys = tests::generate_partition_keys(5, s);
        auto add_sstable = [&] (const dht::decorated_key& key, int64_t timestamp, double flushed) {
            sstables::rates_metadata m{.timestamp = timestamp};
            m.set(FlushedBytes, rate(flushed, 600s));
            m.set(FlushedSquaredBytes, rate(flushed * 1000, 600s));
            m.set(CompletedInputBytes, rate(flushed * 2, 600s));
            m.set(CompletedOutputBytes, rate(flushed, 600s));
            auto cfg = env.manager().configure_writer();
            cfg.rates = m;
            utils::chunked_vector<mutation> muts;
            muts.push_back(make_partition(s, key, 10));
            t->add_sstable_and_update_cache(make_sstable_easy(env, make_memtable(s, muts).get(), cfg)).get();
        };

        // The newest wins, whatever order the sstables come in.
        add_sstable(keys[0], 2000, 2000);
        add_sstable(keys[1], 1000, 1000);
        auto stored = rates();
        BOOST_REQUIRE_EQUAL(stored.flushed_bytes.amount(), 2000);
        BOOST_REQUIRE(stored.flushed_bytes.interval() == 600s);
        BOOST_REQUIRE_CLOSE(stored.mean_flush_size, 1000, 1e-6);
        BOOST_REQUIRE_EQUAL(stored.completed_input_bytes.amount(), 4000);
        BOOST_REQUIRE_EQUAL(stored.completed_output_bytes.amount(), 2000);
        add_sstable(keys[2], 3000, 3000);
        BOOST_REQUIRE_EQUAL(rates().flushed_bytes.amount(), 3000);

        // Rates taken before anything was flushed or compacted are skipped.
        add_sstable(keys[3], 4000, 0);
        BOOST_REQUIRE_EQUAL(rates().flushed_bytes.amount(), 3000);

        // The group's own flush doesn't replace the stored rates, nor do its own rates, which
        // don't cover their window.
        t->apply(make_partition(s, keys[4], 10));
        t->flush().get();
        BOOST_REQUIRE_EQUAL(rates().flushed_bytes.amount(), 3000);
    });
}

// A measured pair of rates takes over from the stored one once it covers its whole window,
// whatever period the stored one covers, e.g. after the window was made shorter than the one
// the stored rates were measured over.
SEASTAR_TEST_CASE(measured_or_stored_rates_test) {
    using namespace std::chrono_literals;
    using rate = utils::rate<utils::units::bytes>;
    using pair = replica::compaction_group::rate_pair<utils::units::bytes, utils::units::bytes>;
    auto is = [] (const pair& p, double amount, std::chrono::seconds interval) {
        return p.first.amount() == amount && p.second.amount() == amount / 2
                && p.first.interval() == interval && p.second.interval() == interval;
    };
    const auto stored = pair(rate(3000, 1800s), rate(1500, 1800s));
    // Not covering the window yet, whether shorter or longer than the stored rates.
    BOOST_REQUIRE(is(replica::compaction_group::measured_or_stored(pair(rate(100, 60s), rate(50, 60s)), 1800s, stored), 3000, 1800s));
    BOOST_REQUIRE(is(replica::compaction_group::measured_or_stored(pair(rate(100, 60s), rate(50, 60s)), 3600s, stored), 3000, 1800s));
    // Covering it, even with a window shorter than the stored rates cover.
    BOOST_REQUIRE(is(replica::compaction_group::measured_or_stored(pair(rate(100, 600s), rate(50, 600s)), 600s, stored), 100, 600s));
    BOOST_REQUIRE(is(replica::compaction_group::measured_or_stored(pair(rate(100, 1800s), rate(50, 1800s)), 1800s, stored), 100, 1800s));
    return make_ready_future<>();
}

// Moving averages recording what is added take over from the stored rates once they cover
// their whole window, whether the window is as long as the period of the stored rates, or
// shorter.
SEASTAR_TEST_CASE(moving_average_takes_over_from_stored_rates_test) {
    using namespace std::chrono_literals;
    using clock = seastar::manual_clock;
    using average = utils::moving_average_rate<utils::units::bytes, uint64_t, clock>;
    using rate = utils::rate<utils::units::bytes>;
    const auto stored = std::pair(rate(3000, 1800s), rate(1500, 1800s));
    for (auto window : {std::chrono::duration_cast<clock::duration>(30min), std::chrono::duration_cast<clock::duration>(10min)}) {
        const auto start = clock::time_point();
        average flushed(window, start);
        average flushed_squared(window, start);
        // A flush of 100 bytes every minute.
        for (auto now = start + 1min; now <= start + 40min; now += 1min) {
            flushed.add(100, now);
            flushed_squared.add(100 * 100, now);
            auto used = replica::compaction_group::measured_or_stored(
                    std::pair(flushed.rate(now), flushed_squared.rate(now)), flushed.window(), stored);
            if (now - start < window) {
                BOOST_REQUIRE_EQUAL(used.first.amount(), 3000);
                BOOST_REQUIRE_EQUAL(used.second.amount(), 1500);
            } else {
                BOOST_REQUIRE_EQUAL(used.first.amount(), flushed.rate(now).amount());
                BOOST_REQUIRE_EQUAL(used.second.amount(), flushed_squared.rate(now).amount());
                BOOST_REQUIRE(used.first.interval() == window);
            }
        }
    }
    return make_ready_future<>();
}

// Single-partition reads served from sstables are accounted to the compaction group
// owning their key, with the sstables they actually read after bloom filters.
SEASTAR_TEST_CASE(compaction_group_point_read_amplification_test) {
    return test_env::do_with_async([] (test_env& env) {
        // Without the row cache, every read goes to the sstables.
        auto s = schema_builder(make_rates_test_schema("compaction_group_point_read_amplification"))
                .set_caching_options(caching_options::get_disabled_caching_options())
                .build();
        auto t = env.make_table_for_tests(s);
        auto close_table = deferred_stop(t);
        t->start();
        t->disable_auto_compaction().get();

        // Key a is in three sstables, key b only in the first. The other two contain only a,
        // so their key range doesn't cover b, and bloom filters have no say in it. Key c is
        // in no sstable: it comes after a and b, beyond the key range of every sstable.
        auto keys = tests::generate_partition_keys(3, s);
        const auto& a = keys[0];
        const auto& b = keys[1];
        const auto& c = keys[2];
        t->apply(make_partition(s, a, 10));
        t->apply(make_partition(s, b, 10));
        t->flush().get();
        for (int i = 0; i < 2; ++i) {
            t->apply(make_partition(s, a, 10));
            t->flush().get();
        }
        BOOST_REQUIRE_EQUAL(t->sstables_count(), 3);

        auto read = [&] (const dht::decorated_key& key) {
            auto pr = dht::partition_range::make_singular(key);
            auto reader = t->make_mutation_reader(s, env.make_reader_permit(), pr);
            auto close_reader = deferred_close(reader);
            read_mutation_from_mutation_reader(reader).get();
        };
        for (int i = 0; i < 10; ++i) {
            read(a);
            read(b);
            read(c);
        }

        auto stats = t.as_compaction_backlog_source().stats();
        auto read_amplification = stats.read_amplification;
        // The reads of c aren't counted: like reads whose key bloom filters reject, they
        // read no sstable.
        BOOST_REQUIRE_EQUAL(read_amplification.point_reads.amount(), 20);
        // Each read of a reads its three sstables, each read of b one.
        BOOST_REQUIRE_EQUAL(read_amplification.sstables_read.amount(), 40);
        BOOST_REQUIRE_EQUAL(read_amplification.mean_sstables_read(), 2.0);
        // Over the same interval as the other rates of the group.
        BOOST_REQUIRE(read_amplification.point_reads.interval() == stats.rates.flushed_bytes.interval());
    });
}
