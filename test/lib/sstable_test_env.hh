/*
 * Copyright (C) 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/do_with.hh>
#include <seastar/util/noncopyable_function.hh>
#include <seastar/core/sharded.hh>
#include <seastar/util/defer.hh>

#include "data_dictionary/storage_options.hh"
#include "db/large_data_handler.hh"
#include "db/object_storage_endpoint_param.hh"
#include "db/corrupt_data_handler.hh"
#include "sstables/version.hh"
#include "sstables/sstable_directory.hh"
#include "compaction/compaction_manager.hh"

#include "test/lib/tmpdir.hh"
#include "test/lib/test_services.hh"
#include "test/lib/log.hh"

namespace compaction {
class compaction_group_view;
class compaction_task_executor;
}

namespace sstables {

class storage;

class test_env_sstables_manager : public sstables_manager {
    using sstables_manager::sstables_manager;
    std::optional<size_t> _promoted_index_block_size;
    bool _correct_pi_block_width = true;
public:
    virtual sstable_writer_config configure_writer(sstring origin = "test") const override {
        auto ret = sstables_manager::configure_writer(std::move(origin));
        if (_promoted_index_block_size) {
            ret.promoted_index_block_size = *_promoted_index_block_size;
        }
        ret.correct_pi_block_width = _correct_pi_block_width;
        return ret;
    }

    void set_promoted_index_block_size(size_t promoted_index_block_size) {
        _promoted_index_block_size = promoted_index_block_size;
    }

    void set_correct_pi_block_width(bool value) {
        _correct_pi_block_width = value;
    }

    void increment_total_reclaimable_memory_and_maybe_reclaim(sstable *sst) {
        sstables_manager::increment_total_reclaimable_memory(sst);
    }

    size_t get_total_memory_reclaimed() {
        return _total_memory_reclaimed;
    }

    size_t get_total_reclaimable_memory() {
        return _total_reclaimable_memory;
    }

    void remove_sst_from_reclaimed(sstable* sst) {
        sstables_manager::erase_from_reclaimed(sst);
    }

    auto& get_active_list() {
        return _active;
    }

    auto& get_reclaimed_set() {
        return _reclaimed;
    }
};

class test_env_compaction_manager {
    tasks::task_manager _tm;
    compaction::compaction_manager _cm;

public:
    test_env_compaction_manager()
        : _cm(_tm, compaction::compaction_manager::for_testing_tag{})
    {}

    compaction::compaction_manager& get_compaction_manager() { return _cm; }

    void propagate_replacement(compaction::compaction_group_view& table_s, const std::vector<shared_sstable>& removed, const std::vector<shared_sstable>& added);

    future<> perform_compaction(shared_ptr<compaction::compaction_task_executor> task);
    // Like perform_compaction(), but runs the task the way the compaction manager does, as a task
    // of the task manager.
    future<> perform_compaction_as_task(shared_ptr<compaction::compaction_task_executor> task);

    bool is_compaction_state_gate_closed(compaction::compaction_group_view& table_s);
    future<> close_compaction_state_gate(compaction::compaction_group_view& table_s);

    void trigger_auto_scrub_timer();
    future<> submit_automatic_scrub(compaction::compaction_group_view& t);
    future<> reevaluate_automatic_scrub();
    // Automatic scrub is not paced in tests by default, see compaction_manager::_automatic_scrub_pace.
    void set_automatic_scrub_pace(uint64_t bytes_per_sec) {
        _cm._automatic_scrub_pace = bytes_per_sec;
    }
    void set_automatic_scrub_credit(int64_t bytes) {
        _cm._automatic_scrub_credit = bytes;
    }
    int64_t get_automatic_scrub_credit() const {
        return _cm._automatic_scrub_credit;
    }
    static constexpr int64_t automatic_scrub_interval_seconds() {
        return compaction::compaction_manager::automatic_scrub_submission_interval().count();
    }

    // Marks those of the sstables which hold data outside of the owned ranges as requiring
    // cleanup, the way cleanup does before it compacts them.
    void mark_sstables_requiring_cleanup(compaction::compaction_group_view& t, const std::vector<shared_sstable>& sstables, compaction::owned_ranges_ptr owned_ranges);

    std::unordered_map<compaction::compaction_group_view*, compaction::compaction_state>& get_compaction_state() {
        return _cm._compaction_state;
    }

    std::unordered_set<compaction::compaction_group_view*>& get_awaiting_automatic_scrub() {
        return _cm._awaiting_automatic_scrub;
    }
};

struct test_env_config {
    db::large_data_handler* large_data_handler = nullptr;
    db::corrupt_data_handler* corrupt_data_handler = nullptr;
    data_dictionary::storage_options storage; // will be local by default
    size_t available_memory = memory::stats().total_memory();
};

data_dictionary::storage_options make_test_object_storage_options(std::string_view type);
std::vector<db::object_storage_endpoint_param> make_storage_options_config(const data_dictionary::storage_options& so);

class test_env {
    struct impl;
    std::unique_ptr<impl> _impl;
public:

    void maybe_start_compaction_manager(bool enable = true);

    // Plug a mock sstables_registry into the underlying sstables_manager.
    // Required when running against object storage: sstable creation asserts
    // that a registry is plugged. do_with_async() does this automatically for
    // the non-local storage path; callers that construct test_env manually
    // (e.g. to share a storage_manager with cql_test_env) must call this
    // themselves after construction.
    void plug_mock_sstables_registry();

    explicit test_env(test_env_config cfg, sstable_compressor_factory&, sstables::storage_manager* sstm = nullptr, tmpdir* tmp = nullptr);
    ~test_env();
    test_env(test_env&&) noexcept;

    future<> stop();

    sstables::generation_type new_generation() noexcept;

    shared_sstable make_sstable(schema_ptr schema, sstring dir, sstables::generation_type generation,
            sstable::version_types v = sstables::get_highest_sstable_version(), sstable::format_types f = sstable::format_types::big,
            size_t buffer_size = default_sstable_buffer_size, db_clock::time_point now = db_clock::now());

    shared_sstable make_sstable(schema_ptr schema, sstring dir, sstable::version_types v = sstables::get_highest_sstable_version());

    shared_sstable make_sstable(schema_ptr schema, sstables::generation_type generation,
            sstable::version_types v = sstables::get_highest_sstable_version(), sstable::format_types f = sstable::format_types::big,
            size_t buffer_size = default_sstable_buffer_size, db_clock::time_point now = db_clock::now());

    shared_sstable make_sstable(schema_ptr schema, sstable::version_types v = sstables::get_highest_sstable_version());

    std::function<shared_sstable()> make_sst_factory(schema_ptr s);

    std::function<shared_sstable()> make_sst_factory(schema_ptr s, sstable::version_types version);

    struct sst_not_found : public std::runtime_error {
        sst_not_found(const sstring& dir, sstables::generation_type generation)
            : std::runtime_error(format("no versions of sstable generation {} found in {}", generation, dir))
        {}
    };

    // reusable_sst() opens the requested sstable for reading only (sstables are
    // immutable, so an existing sstable cannot be opened for writing).
    // It returns a future because opening requires reading from disk, and
    // therefore may block. The future value is a shared sstable - a reference-
    // counting pointer to an sstable - allowing for the returned handle to
    // be passed around until no longer needed.
    future<shared_sstable> reusable_sst(schema_ptr schema, sstring dir, sstables::generation_type generation,
            sstable::version_types version, sstable::format_types f = sstable::format_types::big,
            sstable_open_config cfg = { .load_first_and_last_position_metadata = true });

    future<shared_sstable> reusable_sst(schema_ptr schema, sstring dir, sstables::generation_type::int_t gen_value,
            sstable::version_types version, sstable::format_types f = sstable::format_types::big);

    future<shared_sstable> reusable_sst(schema_ptr schema, sstables::generation_type generation,
            sstable::version_types version, sstable::format_types f = sstable::format_types::big);

    future<shared_sstable> reusable_sst(schema_ptr schema, shared_sstable sst);

    future<shared_sstable> reusable_sst(shared_sstable sst);

    // looks up the sstable in the given dir
    future<shared_sstable> reusable_sst(schema_ptr schema, sstring dir, sstables::generation_type generation = sstables::generation_type{1});

    future<shared_sstable> reusable_sst(schema_ptr schema, sstables::generation_type generation);

    test_env_sstables_manager& manager();
    test_env_compaction_manager& test_compaction_manager();
    reader_concurrency_semaphore& semaphore();
    db::config& db_config();
    tmpdir& tempdir() noexcept;
    data_dictionary::storage_options get_storage_options() const noexcept;

    // Build a standalone storage instance from the env's storage options,
    // patching in the fields that would normally be filled by
    // init_table_storage (schema id -> object_storage.location) and by
    // per-sstable factories (dir -> local.dir). Useful for tests that need
    // to query sstable files/objects after all sstables (and their owned
    // per-sstable storage) have been destroyed. If `dir` is empty, the env's
    // tempdir is used for the local variant.
    std::unique_ptr<sstables::storage> make_storage(schema_ptr s, sstring dir = "",
            sstables::sstable_state state = sstables::sstable_state::normal);

    reader_permit make_reader_permit(const schema_ptr &s, const char* n, db::timeout_clock::time_point timeout);
    reader_permit make_reader_permit(db::timeout_clock::time_point timeout = db::no_timeout);

    replica::table::config make_table_config();

    static future<> do_with_async(noncopyable_function<void (test_env&)> func, test_env_config cfg = {});

    static future<> do_with_sharded_async(noncopyable_function<void (sharded<test_env>&)> func);

    template <typename T>
    static future<T> do_with_async_returning(noncopyable_function<T (test_env&)> func) {
        return seastar::async([func = std::move(func)] {
            auto scf = make_sstable_compressor_factory_for_tests_in_thread();
            test_env env({}, *scf);
            auto stop = defer([&] noexcept { env.stop().get(); });
            return func(env);
        });
    }

    table_for_tests make_table_for_tests(schema_ptr s, sstring dir);

    table_for_tests make_table_for_tests(schema_ptr s = nullptr);

    // Must run in a thread.
    sstables::sstable_set make_sstable_set(compaction::compaction_strategy& cs, schema_ptr s);

    void request_abort();
};

}   // namespace sstables
