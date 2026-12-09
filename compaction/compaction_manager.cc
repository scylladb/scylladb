/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "compaction_manager.hh"
#include "compaction_descriptor.hh"
#include "compaction_strategy.hh"
#include "compaction_backlog_manager.hh"
#include "compaction_weight_registration.hh"
#include "sstables/exceptions.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include <algorithm>
#include <array>
#include <memory>
#include <ranges>
#include <fmt/ranges.h>
#include <seastar/core/future.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/all.hh>
#include <seastar/coroutine/switch_to.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include "sstables/sstable_directory.hh"
#include "utils/assert.hh"
#include "utils/error_injection.hh"
#include "utils/UUID_gen.hh"
#include "db/compaction_history_entry.hh"
#include "db/system_keyspace.hh"
#include "db/config.hh"
#include "tombstone_gc-internals.hh"
#include <cmath>
#include "utils/labels.hh"

static logging::logger cmlog("compaction_manager");
logging::logger compaction::compaction_rates_logger("compaction_rates");
using namespace std::chrono_literals;

namespace compaction {

class compacting_sstable_registration {
    compaction_manager& _cm;
    compaction::compaction_state& _cs;
    std::unordered_set<sstables::shared_sstable> _compacting;
public:
    explicit compacting_sstable_registration(compaction_manager& cm, compaction::compaction_state& cs) noexcept
        : _cm(cm)
        , _cs(cs)
    { }

    compacting_sstable_registration(compaction_manager& cm, compaction::compaction_state& cs, const std::vector<sstables::shared_sstable>& compacting)
        : compacting_sstable_registration(cm, cs)
    {
        register_compacting(compacting);
    }

    compacting_sstable_registration& operator=(const compacting_sstable_registration&) = delete;
    compacting_sstable_registration(const compacting_sstable_registration&) = delete;

    compacting_sstable_registration& operator=(compacting_sstable_registration&& other) noexcept {
        if (this != &other) {
            this->~compacting_sstable_registration();
            new (this) compacting_sstable_registration(std::move(other));
        }
        return *this;
    }

    compacting_sstable_registration(compacting_sstable_registration&& other) noexcept
        : _cm(other._cm)
        , _cs(other._cs)
        , _compacting(std::move(other._compacting))
    { }

    ~compacting_sstable_registration() {
        // _compacting might be empty, but this should be just fine
        // for deregister_compacting_sstables.
        _cm.deregister_compacting_sstables(_compacting);
    }

    void register_compacting(const std::vector<sstables::shared_sstable>& sstables) {
        _compacting.reserve(_compacting.size() + sstables.size());
        _compacting.insert(sstables.begin(), sstables.end());
        _cm.register_compacting_sstables(sstables);
    }

    // Explicitly release compacting sstables
    void release_compacting(const std::vector<sstables::shared_sstable>& sstables) {
        _cm.deregister_compacting_sstables(sstables);
        for (const auto& sst : sstables) {
            _compacting.erase(sst);
            _cs.erase_sstable_requiring_cleanup(sst);
        }
    }

    void release_all() noexcept {
        _cm.deregister_compacting_sstables(_compacting);
        _compacting = {};
    }

    class update_me : public compaction_task_executor::on_replacement {
        compacting_sstable_registration& _registration;
        public:
            update_me(compacting_sstable_registration& registration)
                : _registration{registration} {}
            void on_removal(const std::vector<sstables::shared_sstable>& sstables) override {
                _registration.release_compacting(sstables);
            }
            void on_addition(const std::vector<sstables::shared_sstable>& sstables) override {
                _registration.register_compacting(sstables);
            }
    };

    auto update_on_sstable_replacement() {
        return update_me(*this);
    }
};

compaction_data compaction_manager::create_compaction_data() {
    compaction_data cdata = {};
    cdata.compaction_uuid = utils::UUID_gen::get_time_UUID();
    return cdata;
}

compaction_weight_registration::compaction_weight_registration(compaction_manager* cm, int weight)
    : _cm(cm)
    , _weight(weight)
{
    _cm->register_weight(_weight);
}

compaction_weight_registration& compaction_weight_registration::operator=(compaction_weight_registration&& other) noexcept {
    if (this != &other) {
        this->~compaction_weight_registration();
        new (this) compaction_weight_registration(std::move(other));
    }
    return *this;
}

compaction_weight_registration::compaction_weight_registration(compaction_weight_registration&& other) noexcept
    : _cm(other._cm)
    , _weight(other._weight)
{
    other._cm = nullptr;
    other._weight = 0;
}

compaction_weight_registration::~compaction_weight_registration() {
    if (_cm) {
        _cm->deregister_weight(_weight);
    }
}

void compaction_weight_registration::deregister() {
    _cm->deregister_weight(_weight);
    _cm = nullptr;
}

int compaction_weight_registration::weight() const {
    return _weight;
}

// Calculate weight of compaction job.
static inline int calculate_weight(uint64_t total_size) {
    // At the moment, '4' is being used as log base for determining the weight
    // of a compaction job. With base of 4, what happens is that when you have
    // a 40-second compaction in progress, and a tiny 10-second compaction
    // comes along, you do them in parallel.
    // TODO: Find a possibly better log base through experimentation.
    static constexpr int WEIGHT_LOG_BASE = 4;
    // Fixed tax is added to size before taking the log, to make sure all jobs
    // smaller than the tax (i.e. 1MB) will be serialized.
    static constexpr int fixed_size_tax = 1024*1024;

    // computes the logarithm (base WEIGHT_LOG_BASE) of total_size.
    return int(std::log(total_size + fixed_size_tax) / std::log(WEIGHT_LOG_BASE));
}

static inline int calculate_weight(const compaction_descriptor& descriptor) {
    // Use weight 0 for compactions that are comprised solely of completely expired sstables.
    // We want these compactions to be in a separate weight class because they are very lightweight, fast and efficient.
    if (descriptor.sstables.empty() || descriptor.has_only_fully_expired) {
        return 0;
    }
    return calculate_weight(descriptor.sstables_size());
}

static bool automatic_scrub_enabled(const compaction_group_view& t) noexcept {
    return t.scrub_period().has_value();
}

unsigned compaction_manager::current_compaction_fan_in_threshold() const {
    if (_tasks.empty()) {
        return 0;
    }
    auto largest_fan_in = std::ranges::max(_tasks | std::views::transform([] (auto& task) {
        return task.compaction_running() ? task.compaction_data().compaction_fan_in : 0;
    }));
    // conservatively limit fan-in threshold to 32, such that tons of small sstables won't accumulate if
    // running major on a leveled table, which can even have more than one thousand files.
    return std::min(unsigned(32), largest_fan_in);
}

bool compaction_manager::can_register_compaction(compaction_group_view& t, int weight, unsigned fan_in) const {
    // Only one weight is allowed if parallel compaction is disabled.
    if (!t.get_compaction_strategy().parallel_compaction() && has_table_ongoing_compaction(t)) {
        return false;
    }
    // Weightless compaction doesn't have to be serialized, and won't dillute overall efficiency.
    if (!weight) {
        return true;
    }
    // TODO: Maybe allow only *smaller* compactions to start? That can be done
    // by returning true only if weight is not in the set and is lower than any
    // entry in the set.
    if (_weight_tracker.contains(weight)) {
        // If reached this point, it means that there is an ongoing compaction
        // with the weight of the compaction job.
        return false;
    }
    // A compaction cannot proceed until its fan-in is greater than or equal to the current largest fan-in.
    // That's done to prevent a less efficient compaction from "diluting" a more efficient one.
    // Compactions with the same efficiency can run in parallel as long as they aren't similar sized,
    // i.e. an efficient small-sized job can proceed in parallel to an efficient big-sized one.
    if (fan_in < current_compaction_fan_in_threshold()) {
        return false;
    }
    return true;
}

void compaction_manager::register_weight(int weight) {
    _weight_tracker.insert(weight);
}

void compaction_manager::deregister_weight(int weight) {
    _weight_tracker.erase(weight);
    reevaluate_postponed_compactions();
}

future<std::vector<sstables::shared_sstable>> in_strategy_sstables(compaction_group_view& table_s) {
    auto set = co_await table_s.main_sstable_set();
    auto sstables = set->all();
    co_return *sstables | std::views::filter([] (const sstables::shared_sstable& sst) {
        return is_eligible_for_compaction(sst);
    }) | std::ranges::to<std::vector>();
}

future<std::vector<sstables::shared_sstable>> compaction_manager::get_candidates(compaction_group_view& t) const {
    auto main_set = co_await t.main_sstable_set();
    co_return get_candidates(t, *main_set->all());
}

future<uint64_t> compaction_manager::get_candidates_size(compaction_group_view& t) const {
    auto candidates = co_await get_candidates(t);
    co_return std::ranges::fold_left(candidates | std::views::transform([] (auto& sst) { return sst->data_size(); }), uint64_t(0), std::plus{});
}

bool compaction_manager::eligible_for_compaction(const sstables::shared_sstable& sstable) const {
    return is_eligible_for_compaction(sstable) && !_compacting_sstables.contains(sstable);
}

bool compaction_manager::eligible_for_compaction(const sstables::frozen_sstable_run& sstable_run) const {
    return std::ranges::all_of(sstable_run->all(), [this] (const sstables::shared_sstable& sstable) {
        return eligible_for_compaction(sstable);
    });
}

template <std::ranges::range Range>
requires std::convertible_to<std::ranges::range_value_t<Range>, sstables::shared_sstable> || std::convertible_to<std::ranges::range_value_t<Range>, sstables::frozen_sstable_run>
std::vector<std::ranges::range_value_t<Range>> compaction_manager::get_candidates(compaction_group_view& t, const Range& sstables) const {
    using range_candidates_t = std::ranges::range_value_t<Range>;
    std::vector<range_candidates_t> candidates;
    candidates.reserve(sstables.size());
    // prevents sstables that belongs to a partial run being generated by ongoing compaction from being
    // selected for compaction, which could potentially result in wrong behavior.
    auto partial_run_identifiers = _tasks
            | std::views::filter(std::mem_fn(&compaction_task_executor::generating_output_run))
            | std::views::transform(std::mem_fn(&compaction_task_executor::output_run_id))
            | std::ranges::to<std::unordered_set>();

    // Filter out sstables that are being compacted.
    for (const auto& sst : sstables) {
        if (!eligible_for_compaction(sst)) {
            continue;
        }
        if (partial_run_identifiers.contains(sst->run_identifier())) {
            continue;
        }
        candidates.push_back(sst);
    }
    return candidates;
}

template <std::ranges::range Range>
requires std::same_as<std::ranges::range_value_t<Range>, sstables::shared_sstable>
void compaction_manager::register_compacting_sstables(const Range& sstables) {
    // make all required allocations in advance to merge
    // so it should not throw
    _compacting_sstables.reserve(_compacting_sstables.size() + std::ranges::size(sstables));
    try {
        _compacting_sstables.insert(std::ranges::begin(sstables), std::ranges::end(sstables));
    } catch (...) {
        cmlog.error("Unexpected error when registering compacting SSTables: {:t}. Ignored...", std::current_exception());
    }
}

template <std::ranges::range Range>
requires std::same_as<std::ranges::range_value_t<Range>, sstables::shared_sstable>
void compaction_manager::deregister_compacting_sstables(const Range& sstables) {
    // Remove compacted sstables from the set of compacting sstables.
    for (auto& sstable : sstables) {
        _compacting_sstables.erase(sstable);
    }
}

class user_initiated_backlog_tracker final : public compaction_backlog_tracker::impl {
public:
    explicit user_initiated_backlog_tracker(float added_backlog, size_t available_memory) : _added_backlog(added_backlog), _available_memory(available_memory) {}
private:
    float _added_backlog;
    size_t _available_memory;
    virtual double backlog(const compaction_backlog_source& src, const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const override {
        return _added_backlog * _available_memory;
    }
    virtual compaction_rates rates(const compaction_backlog_source& src) const override {
        return achieved_compaction_rates(src);
    }
    virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) override {}
};

compaction::compaction_state& compaction_manager::get_compaction_state(compaction_group_view* t) {
    try {
        return _compaction_state.at(t);
    } catch (std::out_of_range&) {
        // Note: don't dereference t as it might not exist
        throw std::out_of_range(format("Compaction state for table [{}] not found", fmt::ptr(t)));
    }
}

compaction_task_executor::compaction_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view* t, ::compaction::compaction_type type, sstring desc)
    : _cm(mgr)
    , _compacting_table(t)
    , _compaction_state(_cm.get_compaction_state(t))
    , _do_throw_if_stopping(do_throw_if_stopping)
    , _type(type)
    , _description(std::move(desc))
{}

future<compaction_manager::compaction_stats_opt> compaction_manager::perform_task(shared_ptr<compaction_task_executor> task, throw_if_stopping do_throw_if_stopping) {
    cmlog.debug("{}: started", *task);

    // A rewrite of split sstables may wait for this task to release the maintenance
    // semaphore.
    auto reevaluate_split_sstable_rewrite = defer([this, &task] () noexcept {
        if (task->wakes_split_sstable_rewrite()) {
            this->reevaluate_split_sstable_rewrite();
        }
    });

    try {
        auto&& res = co_await task->run_compaction();
        cmlog.debug("{}: done", *task);
        co_return res;
    } catch (compaction_stopped_exception& e) {
        cmlog.info("{}: stopped, reason: {}", *task, e.what());
        if (do_throw_if_stopping) {
            throw;
        }
    } catch (compaction_aborted_exception& e) {
        cmlog.error("{}: aborted, reason: {}", *task, e.what());
        _stats.errors++;
        throw;
    } catch (storage_io_error& e) {
        _stats.errors++;
        cmlog.error("{}: failed due to storage io error: {}: stopping", *task, e.what());
        do_stop();
        throw;
    } catch (...) {
        cmlog.error("{}: failed, reason {:t}: stopping", *task, std::current_exception());
        _stats.errors++;
        throw;
    }

    co_return std::nullopt;
}

// The progress of a compaction, which is complete once done is set.
static tasks::task_manager::task::progress get_compaction_progress(const compaction_data& cdata, const compaction_progress_monitor& progress_monitor, bool done) {
    if (cdata.compaction_size == 0) {
        return tasks::task_manager::task::progress{};
    }

    return tasks::task_manager::task::progress{
        .completed = done ? cdata.compaction_size : progress_monitor.get_progress(),   // Consider tasks which skip all files.
        .total = cdata.compaction_size
    };
}

future<tasks::task_manager::task_ptr> compaction_manager::start_compaction_task(shared_ptr<compaction_task_executor> executor, task_params params, tasks::task_info parent_info) {
    auto schema = executor->compacting_table()->schema();
    tasks::task_manager::task_builder task_builder{_task_manager_module, std::move(params.type)};
    task_builder.set_scope("compaction group")
                .set_keyspace(schema->ks_name())
                .set_table(schema->cf_name())
                .set_entity(std::move(params.entity))
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_is_abortable(tasks::is_abortable{!parent_info})
                .set_abort_fn([executor] (abort_source&) noexcept {
                    executor->stop_compaction("user requested abort");
                });
    if (!parent_info) {
        task_builder.set_sequence_number(_task_manager_module->new_sequence_number());
    }
    if (params.internal) {
        task_builder.set_is_internal(*params.internal);
    }
    if (params.reports_progress) {
        task_builder.set_progress_fn([executor] (const tasks::task_manager::task::impl& self) {
            return make_ready_future<tasks::task_manager::task::progress>(get_compaction_progress(executor->_compaction_data, executor->_progress_monitor, self.is_done()));
        });
    }
    co_return co_await std::move(task_builder).build([executor] (tasks::task_manager::task::impl&) {
        return executor->perform();
    });
}

future<> compaction_manager::on_compaction_completion(compaction_group_view& t, compaction_completion_desc desc, sstables::offstrategy offstrategy) {
    auto& cs = get_compaction_state(&t);
    auto new_sstables = desc.new_sstables | std::ranges::to<std::unordered_set>();
    for (const auto& sst : desc.old_sstables) {
        if (!new_sstables.contains(sst)) {
            cs.erase_sstable_requiring_cleanup(sst);
        }
    }
    return t.on_compaction_completion(std::move(desc), offstrategy);
}

future<compaction_result> compaction_task_executor::compact_sstables_and_update_history(compaction_descriptor descriptor, ::compaction::compaction_data& cdata, on_replacement& on_replace, compaction_manager::can_purge_tombstones can_purge) {
    if (!descriptor.sstables.size()) {
        // if there is nothing to compact, just return.
        co_return compaction_result{};
    }

    compaction_result res = co_await compact_sstables(std::move(descriptor), cdata, on_replace, std::move(can_purge));
    co_await update_history(*_compacting_table, compaction_result(res), cdata);

    co_return res;
}

future<sstables::sstable_set> compaction_task_executor::sstable_set_for_tombstone_gc(compaction_group_view& t, const schema_ptr& s) {
    auto compound_set = t.sstable_set_for_tombstone_gc(*s);
    // Compound set will be linearized into a single set, since compaction might add or remove sstables
    // to it for incremental compaction to work.
    auto new_set = sstables::make_partitioned_sstable_set(s);
    co_await compound_set->for_each_sstable_gently([&] (const sstables::shared_sstable& sst) {
        auto inserted = new_set.insert(sst);
        if (!inserted) {
            on_internal_error(cmlog, format("Unable to insert SSTable {} into set used for tombstone GC", sst->get_filename()));
        }
    });
    co_return std::move(new_set);
}

tombstone_gc_state compaction_task_executor::make_gc_state(const compaction_descriptor& descriptor) const {
    compaction_group_view& t = *_compacting_table;
    // A narrowed gc scope ignores data that is not in the compaction's sstable snapshot, on the
    // grounds that no GC-eligible tombstone can shadow it. That holds only for tombstones which
    // are eligible when the snapshot is taken, so freeze the gc state before it: a repair
    // completing mid-compaction must not make more tombstones eligible. See tombstone_gc_scope.
    if (descriptor.gc_scope != tombstone_gc_scope::all) {
        return t.get_tombstone_gc_state().snapshot();
    }
    return t.get_tombstone_gc_state();
}

// Whether the task runs regular compaction, the one the compaction controller drives.
static bool compaction_driven_by_controller(const compaction_task_executor& task) noexcept {
    return task.compaction_type() == compaction_type::Compaction;
}

future<compaction_result> compaction_task_executor::compact_sstables(compaction_descriptor descriptor, ::compaction::compaction_data& cdata, on_replacement& on_replace, compaction_manager::can_purge_tombstones can_purge,
                                                                               sstables::offstrategy offstrategy) {
    compaction_group_view& t = *_compacting_table;
    // The compaction runs with one schema, see compaction_descriptor::schema: the one the
    // caller set, or the table's current one. The table's own narrowing of the gc scope and
    // the sstable set for tombstone gc, selected below, are decided from that same schema, so
    // neither can disagree with it, or with each other, if the table's tombstone_gc mode
    // changes while the compaction runs.
    if (!descriptor.schema) {
        descriptor.schema = t.schema();
    }
    descriptor.gc_scope = effective_gc_scope(t, *descriptor.schema, descriptor.gc_scope);
    // Before the sstable set snapshot below, see make_gc_state().
    descriptor.gc_state = make_gc_state(descriptor);
    if (can_purge) {
        descriptor.enable_garbage_collection(co_await sstable_set_for_tombstone_gc(t, descriptor.schema));
        if (descriptor.gc_scope >= tombstone_gc_scope::skip_memtable) {
            co_await utils::get_local_injector().inject("compaction_repaired_view_wait_after_gc_snapshots", utils::wait_for_message(5min));
        }
        // Pauses a compaction that may purge tombstones after it started, before
        // it reads its sstables, so a test can flush or write while it runs.
        co_await utils::get_local_injector().inject("compaction_wait_before_reading", [&t] (auto& handler) -> future<> {
            auto table_name = fmt::format("{}.{}", t.schema()->ks_name(), t.schema()->cf_name());
            if (handler.get("table_name") == table_name) {
                cmlog.info("compaction_wait_before_reading: waiting, table {}", table_name);
                handler.set("suspended", true);
                co_await handler.wait_for_message(std::chrono::steady_clock::now() + 5min);
            }
        });
    }
    descriptor.creator = [&t] (shard_id) {
        // All compaction types going through this path will work on normal input sstables only.
        // Off-strategy, for example, waits until the sstables move out of staging state.
        return t.make_sstable(sstables::sstable_state::normal);
    };
    descriptor.replacer = [this, &t, &on_replace, offstrategy] (compaction_completion_desc desc) {
        utils::get_local_injector().inject("split_pause_before_replacer",
                [this, &t] (auto& handler) -> future<> {
            if (is_system_keyspace(t.schema()->ks_name()) || _type != compaction_type::Split) {
                co_return;
            }
            cmlog.info("split_pause_before_replacer: waiting");
            co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5});
            cmlog.info("split_pause_before_replacer: released");
        }).get();
        // Everything that tracks a replacement has to see the garbage
        // collected sstables as well as the regular outputs, since both are
        // attached to the sstable set and both come back as old_sstables when
        // released. See compaction_completion_desc::all_new_sstables().
        auto added = desc.all_new_sstables();
        t.get_compaction_strategy().notify_completion(t, desc.old_sstables, added);
        _cm.propagate_replacement(t, desc.old_sstables, added);
        // Hold sstable_set_lock while mutating the sstable set and deregistering
        // old sstables.  This serializes with regular compaction's snapshot +
        // filter + registration, preventing the stale-snapshot race.
        auto& cs = _cm.get_compaction_state(_compacting_table);
        auto units = get_units(cs.sstable_set_lock, 1).get();
        // on_replace updates the compacting registration with the old and new
        // sstables. while on_compaction_completion() removes the old sstables
        // from the table's sstable set, and adds the new ones to the sstable
        // set.
        // since the regular compactions exclude the sstables in the sstable
        // set which are currently being compacted, if we want to ensure the
        // exclusive access of compactions to an sstable we should guard it
        // with the registration when adding/removing it to/from the sstable
        // set. otherwise, the regular compaction would pick it up in the time
        // window, where the sstables:
        // - are still in the main set
        // - are not being compacted.
        //
        // This has to cover the garbage collected sstables too. The regular
        // outputs are shielded twice over, since they carry the output run
        // identifier this task advertises and get_candidates() filters on it,
        // but a garbage collected sstable gets a run identifier of its own.
        on_replace.on_addition(added);
        auto old_sstables = desc.old_sstables;
        _cm.on_compaction_completion(t, std::move(desc), offstrategy).get();
        on_replace.on_removal(old_sstables);
    };

    // retrieve owned_ranges if_required
    if (!descriptor.owned_ranges) {
        std::vector<sstables::shared_sstable> sstables_requiring_cleanup;
        const auto& cs = _cm.get_compaction_state(_compacting_table);
        for (const auto& sst : descriptor.sstables) {
            if (cs.requires_cleanup(sst)) {
                sstables_requiring_cleanup.emplace_back(sst);
            }
        }
        if (!sstables_requiring_cleanup.empty()) {
            cmlog.info("The following SSTables require cleanup in this compaction: {}", sstables_requiring_cleanup);
            auto owned_ranges = cs.cleanup_owned_ranges();
            if (!owned_ranges) {
                on_internal_error_noexcept(cmlog, "SSTables require cleanup but compaction state has null owned ranges");
            }
            descriptor.owned_ranges = std::move(owned_ranges);
        }
    }

    auto input_data_size = std::ranges::fold_left(descriptor.sstables | std::views::transform(&sstables::sstable::data_size), uint64_t(0), std::plus());
    auto res = co_await ::compaction::compact_sstables(std::move(descriptor), cdata, t, _progress_monitor);
    if (compaction_driven_by_controller(*this)) {
        // Count the part of the input the progress didn't count yet, so the whole input counts.
        t.add_compacted_bytes(_progress_monitor.credit_up_to(input_data_size));
    }
    co_return res;
}

uint64_t compaction_task_executor::credit_compaction_progress() noexcept {
    if (!_compacting_table) {
        return 0;
    }
    auto credited = _progress_monitor.credit_up_to(_progress_monitor.get_progress());
    _compacting_table->add_compacted_bytes(credited);
    return credited;
}

uint64_t compaction_manager::credit_compaction_progress() noexcept {
    uint64_t credited = 0;
    for (auto& task : _tasks) {
        if (compaction_driven_by_controller(task)) {
            credited += task.credit_compaction_progress();
        }
    }
    return credited;
}
future<> compaction_manager::update_history(compaction_group_view& t, compaction_result&& res, const ::compaction::compaction_data& cdata) {
    auto started_at = std::chrono::duration_cast<std::chrono::milliseconds>(res.stats.started_at.time_since_epoch());
    auto ended_at = std::chrono::duration_cast<std::chrono::milliseconds>(res.stats.ended_at.time_since_epoch());

    if (auto sys_ks = _sys_ks.get_permit()) {
        co_await utils::get_local_injector().inject("update_history_wait", utils::wait_for_message(120s));
        std::unordered_map<int32_t, int64_t> rows_merged;
        for (size_t id=0; id<res.stats.reader_statistics.rows_merged_histogram.size(); ++id) {
            if (res.stats.reader_statistics.rows_merged_histogram[id] <= 0) {
                continue;
            }
            rows_merged[id] = res.stats.reader_statistics.rows_merged_histogram[id];
        }

        db::compaction_history_entry entry {
            .id = cdata.compaction_uuid,
            .shard_id = res.shard_id,
            .ks = t.schema()->ks_name(),
            .cf = t.schema()->cf_name(),
            .compaction_type = fmt::to_string(res.type),
            .started_at = started_at.count(),
            .compacted_at = ended_at.count(),
            .bytes_in = res.stats.start_size,
            .bytes_out = res.stats.end_size,
            .rows_merged = std::move(rows_merged),
            .sstables_in = std::move(res.sstables_in),
            .sstables_out = std::move(res.sstables_out),
            .total_tombstone_purge_attempt = res.stats.tombstone_purge_stats.attempts,
            .total_tombstone_purge_failure_due_to_overlapping_with_memtable = res.stats.tombstone_purge_stats.failures_due_to_overlapping_with_memtable,
            .total_tombstone_purge_failure_due_to_overlapping_with_uncompacting_sstable = res.stats.tombstone_purge_stats.failures_due_to_overlapping_with_uncompacting_sstable,
        };
        co_await sys_ks->update_compaction_history(std::move(entry));
    }
}

future<> compaction_manager::get_compaction_history(compaction_history_consumer&& f) {
    if (auto sys_ks = _sys_ks.get_permit()) {
        co_await sys_ks->get_compaction_history(std::move(f));
    }
}

}

template<std::derived_from<compaction::compaction_task_executor> Executor>
struct fmt::formatter<Executor> : fmt::formatter<compaction::compaction_task_executor> {};

namespace compaction {

class sstables_task_executor : public compaction_task_executor {
protected:
    std::vector<sstables::shared_sstable> _sstables;

    void set_sstables(std::vector<sstables::shared_sstable> new_sstables);
    sstables::shared_sstable consume_sstable();

public:
    explicit sstables_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view* t, ::compaction::compaction_type compaction_type, sstring desc, std::vector<sstables::shared_sstable> sstables)
        : compaction_task_executor(mgr, do_throw_if_stopping, t, compaction_type, std::move(desc))
    {
        set_sstables(std::move(sstables));
    }

    virtual ~sstables_task_executor() = default;
protected:
    virtual void release() noexcept override;
};

class major_compaction_task_executor : public compaction_task_executor {
    bool _consider_only_existing_data;
public:
    major_compaction_task_executor(compaction_manager& mgr,
            throw_if_stopping do_throw_if_stopping,
            compaction_group_view* t,
            bool consider_only_existing_data,
            std::optional<tombstone_gc_state> pre_flush_gc_state)
        : compaction_task_executor(mgr, do_throw_if_stopping, t, compaction_type::Major, "Major compaction")
        , _consider_only_existing_data(consider_only_existing_data)
        , _pre_flush_gc_state(std::move(pre_flush_gc_state))
    {}
private:
    // Engaged if the caller flushed the table's memtables before submitting this compaction: a
    // snapshot of the gc state taken before that flush.
    const std::optional<tombstone_gc_state> _pre_flush_gc_state;
protected:
    virtual tombstone_gc_state make_gc_state(const compaction_descriptor& descriptor) const override {
        // The pre-flush snapshot is what allows skipping the memtables, see do_run(). It is
        // older than the one the base class would take, so it is the more conservative one
        // for any other reason to narrow the scope too, such as consider_only_existing_data.
        if (_pre_flush_gc_state && descriptor.gc_scope != tombstone_gc_scope::all) {
            return *_pre_flush_gc_state;
        }
        return compaction_task_executor::make_gc_state(descriptor);
    }
protected:
    // first take major compaction semaphore, then exclusely take compaction lock for table.
    // it cannot be the other way around, or minor compaction for this table would be
    // prevented while an ongoing major compaction doesn't release the semaphore.
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        switch_state(state::pending);
        auto units = co_await acquire_semaphore(_cm._maintenance_ops_sem);
        // Write lock is used to synchronize selection of sstables for compaction and their registration.
        // Also used to synchronize with regular compaction, so major waits for regular to cease before selecting candidates.
        auto lock_holder = co_await _compaction_state.lock.hold_write_lock();
        if (!can_proceed()) {
            co_return std::nullopt;
        }

        // sstable_set_lock serializes with replacers that mutate sstable sets.
        auto sstable_set_units = co_await get_units(_compaction_state.sstable_set_lock, 1);

        // candidates are sstables that aren't being operated on by other compaction types.
        // those are eligible for major compaction.
        compaction_group_view* t = _compacting_table;
        compaction_strategy cs = t->get_compaction_strategy();
        compaction_descriptor descriptor = cs.get_major_compaction_job(*t, co_await _cm.get_candidates(*t));
        // The schema the compaction runs with, and everything below is decided by, see
        // compaction_descriptor::schema.
        descriptor.schema = t->schema();
        if (_consider_only_existing_data) {
            descriptor.gc_scope = tombstone_gc_scope::compacting_sstables_only;
        } else if (_pre_flush_gc_state && _pre_flush_gc_state->is_gc_before_repair_based(*descriptor.schema)) {
            // The caller flushed the memtables, this compaction takes every sstable of the group
            // as input, and the gc state is the one from before the flush: see tombstone_gc_scope
            // for why the memtables can then be skipped, and why all three are needed.
            //
            // The sstable set consulted by the purge check is snapshotted later, in
            // compact_sstables(), once the locks are released, so an sstable flushed in between
            // is in that set without being an input: it is still consulted, which can only keep
            // more tombstones, never purge more.
            descriptor.gc_scope = tombstone_gc_scope::skip_memtable;
        }
        auto compacting = compacting_sstable_registration(_cm, _cm.get_compaction_state(t), descriptor.sstables);
        auto on_replace = compacting.update_on_sstable_replacement();
        setup_new_compaction(descriptor.run_identifier);

        cmlog.info0("User initiated compaction started on behalf of {}", *t);

        // Now that the sstables for major compaction are registered,
        // release both locks to let regular compaction run in parallel to major.
        sstable_set_units.return_all();
        lock_holder.return_all();

        co_await utils::get_local_injector().inject("major_compaction_wait", [this] (auto& handler) -> future<> {
            cmlog.info("major_compaction_wait: waiting");
            while (!handler.poll_for_message() && !_compaction_data.is_stop_requested()) {
                co_await sleep(std::chrono::milliseconds(5));
            }
            cmlog.info("major_compaction_wait: released");
        });

        co_await compact_sstables_and_update_history(std::move(descriptor), _compaction_data, on_replace);

        finish_compaction();

        co_return std::nullopt;
    }
};

template<typename TaskExecutor, typename... Args>
requires std::is_base_of_v<compaction_task_executor, TaskExecutor> &&
requires (compaction_manager& cm, throw_if_stopping do_throw_if_stopping, Args&&... args) {
    {TaskExecutor(cm, do_throw_if_stopping, std::forward<Args>(args)...)} -> std::same_as<TaskExecutor>;
}
future<compaction_manager::compaction_stats_opt> compaction_manager::perform_compaction(task_params params, throw_if_stopping do_throw_if_stopping, tasks::task_info parent_info, Args&&... args) {
    auto task_executor = seastar::make_shared<TaskExecutor>(*this, do_throw_if_stopping, std::forward<Args>(args)...);
    _tasks.push_back(*task_executor);
    auto unregister_task = defer([task_executor] noexcept {
        // Through the base, as the executors' own overrides of release() are not accessible here.
        compaction_task_executor& executor = *task_executor;
        executor.release();
        executor.unlink();
        executor.switch_state(compaction_task_executor::state::none);
    });

    auto task = co_await start_compaction_task(task_executor, std::move(params), parent_info);
    co_await task->done();
    co_return task_executor->get_stats();
}

std::optional<gate::holder> compaction_manager::start_compaction(compaction_group_view& t) {
    if (is_disabled()) {
        return std::nullopt;
    }

    auto it = _compaction_state.find(&t);
    if (it == _compaction_state.end() || it->second.gate.is_closed()) {
        return std::nullopt;
    }

    return hold_compaction_state_gate(it->second);
}

gate::holder compaction_manager::hold_compaction_state_gate(compaction_state& cs) {
    // The manager is stopped as soon as the node is asked to stop, while other services
    // still run, and really_do_stop() closes the gates soon after. Report this as the
    // abort it is, rather than as a closed gate, which callers treat as an error.
    if (_state == state::stopped) {
        throw abort_requested_exception();
    }
    return cs.gate.hold();
}

future<> compaction_manager::close_compaction_state_gate(compaction_state& cs) {
    // The gate can be closed only once, but both really_do_stop() and remove() need to wait
    // for its holders to leave, whichever of them closes it.
    if (!cs.gate_closed) {
        cs.gate_closed.emplace(cs.gate.close());
    }
    return cs.gate_closed->get_future();
}

future<> compaction_manager::perform_major_compaction(compaction_group_view& t, tasks::task_info info, bool consider_only_existing_data, std::optional<tombstone_gc_state> pre_flush_gc_state) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return;
    }

    co_await perform_compaction<major_compaction_task_executor>({.type = major_compaction_task_type}, throw_if_stopping::no, info, &t, consider_only_existing_data, std::move(pre_flush_gc_state)).discard_result();
}

class custom_compaction_task_executor : public compaction_task_executor {
    noncopyable_function<future<>(::compaction::compaction_data&, compaction_progress_monitor&)> _job;

public:
    custom_compaction_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view* t, ::compaction::compaction_type type, sstring desc, noncopyable_function<future<>(::compaction::compaction_data&, compaction_progress_monitor&)> job)
        : compaction_task_executor(mgr, do_throw_if_stopping, t, type, std::move(desc))
        , _job(std::move(job))
    {}

protected:
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        if (!can_proceed(throw_if_stopping::yes)) {
            co_return std::nullopt;
        }
        switch_state(state::pending);
        auto units = co_await acquire_semaphore(_cm._maintenance_ops_sem);

        if (!can_proceed(throw_if_stopping::yes)) {
            co_return std::nullopt;
        }
        setup_new_compaction();

        // NOTE:
        // no need to register shared sstables because they're excluded from non-resharding
        // compaction and some of them may not even belong to current shard.
        co_await _job(compaction_data(), _progress_monitor);
        finish_compaction();

        co_return std::nullopt;
    }
};

future<> compaction_manager::run_custom_job(compaction_group_view& t, compaction_type type, const char* desc, noncopyable_function<future<>(compaction_data&, compaction_progress_monitor&)> job, tasks::task_info info, throw_if_stopping do_throw_if_stopping) {
    auto gh = start_compaction(t);
    if (!gh) {
        if (is_disabled()) {
            co_return co_await coroutine::return_exception_ptr(make_disabled_exception(t));
        }
        co_return;
    }

    co_return co_await perform_compaction<custom_compaction_task_executor>({.type = fmt::format("{} compaction", type)}, do_throw_if_stopping, info, &t, type, desc, std::move(job)).discard_result();
}

future<> compaction_manager::update_static_shares(float static_shares) {
    cmlog.info("Updating static shares to {}", static_shares);
    if (_shadow_compaction_controller) {
        co_await _shadow_compaction_controller->update_static_shares(static_shares);
    }
    co_await _compaction_controller->update_static_shares(static_shares);
}

compaction_reenabler::compaction_reenabler(compaction_manager& cm, compaction_group_view& t)
    : _cm(cm)
    , _table(&t)
{
    // really_do_stop() closes the gates as soon as the node is asked to stop, while other
    // services still run: e.g. the group0 state machine can be applying a schema change which
    // truncates a table, and so disables its compaction. A stopped manager runs no compaction,
    // so there is nothing to disable: let the caller proceed instead of failing it. Without
    // holding the gate, nothing keeps the compaction state alive, so don't refer to it.
    if (cm._state == compaction_manager::state::stopped) {
        cmlog.debug("Compaction manager is stopped, not disabling compaction for {}", t);
        return;
    }
    auto& cs = cm.get_compaction_state(_table);
    _holder = cs.gate.hold();
    _compaction_state = &cs;
    _compaction_state->compaction_disabled_counter++;
    cmlog.debug("Temporarily disabled compaction for {}. compaction_disabled_counter={}",
            t, _compaction_state->compaction_disabled_counter);
}

compaction_reenabler::compaction_reenabler(compaction_reenabler&& o) noexcept
    : _cm(o._cm)
    , _table(std::exchange(o._table, nullptr))
    , _compaction_state(std::exchange(o._compaction_state, nullptr))
    , _holder(std::move(o._holder))
{}

compaction_reenabler::~compaction_reenabler() {
    // submit compaction request if we're the last holder of the gate which is still opened.
    if (_compaction_state && --_compaction_state->compaction_disabled_counter == 0 && !_compaction_state->gate.is_closed()) {
        cmlog.debug("Reenabling compaction for {}", *_table);
        try {
            _cm.submit(*_table);
        } catch (...) {
            cmlog.warn("compaction_reenabler could not reenable compaction for {}: {}",
                    *_table, std::current_exception());
        }
        try {
            if (std::exchange(_compaction_state->automatic_scrub_blocked, false) && automatic_scrub_enabled(*_table)) {
                _cm.schedule_table_for_automatic_scrub(_table);
                _cm.reevaluate_automatic_scrub();
            }
        } catch (...) {
            cmlog.warn("compaction_reenabler could not reenable automatic scrub for {}: {}", *_table, std::current_exception());
        }
        try {
            if (std::exchange(_compaction_state->split_sstable_rewrite_blocked, false)) {
                _cm.schedule_split_sstable_rewrite(*_table);
            }
        } catch (...) {
            cmlog.warn("compaction_reenabler could not reenable the rewrite of split sstables for {}: {}", *_table, std::current_exception());
        }
    }
}

future<> compaction_manager::await_ongoing_compactions(compaction_group_view* t) {
    auto name = t ? t->schema()->ks_name() + "." + t->schema()->cf_name() : "ALL";
    try {
        auto tasks = _tasks
                | std::views::filter([t] (const auto& task) {
                    return (!t || task.compacting_table() == t);
                })
                | std::views::transform([] (auto& task) { return task.shared_from_this(); })
                | std::ranges::to<std::vector<shared_ptr<compaction_task_executor>>>();
        auto sz = tasks.size();
        cmlog.debug("Awaiting ongoing unrepaired compactions table={} tasks={}", name, sz);
        bool task_stopped = false;
        co_await await_tasks(std::move(tasks), task_stopped);
        cmlog.debug("Awaiting ongoing unrepaired compactions table={} tasks={} done", name, sz);
    } catch (...) {
        cmlog.error("Awaiting ongoing unrepaired compactions table={} failed: {:t}", name, std::current_exception());
        throw;
    }
}

future<seastar::rwlock::holder>
compaction_manager::get_incremental_repair_read_lock(compaction::compaction_group_view& t, const sstring& reason) {
    if (!reason.empty()) {
        cmlog.debug("Get get_incremental_repair_read_lock for {} started", reason);
    }
    compaction::compaction_state& cs = get_compaction_state(&t);
    auto gh = hold_compaction_state_gate(cs);
    auto ret = co_await cs.incremental_repair_lock.hold_read_lock();
    if (!reason.empty()) {
        cmlog.debug("Get get_incremental_repair_read_lock for {} done", reason);
    }
    co_return ret;
}

future<seastar::rwlock::holder>
compaction_manager::get_incremental_repair_write_lock(compaction::compaction_group_view& t, const sstring& reason) {
    if (!reason.empty()) {
        cmlog.debug("Get get_incremental_repair_write_lock for {} started", reason);
    }
    compaction::compaction_state& cs = get_compaction_state(&t);
    auto gh = hold_compaction_state_gate(cs);
    auto ret = co_await cs.incremental_repair_lock.hold_write_lock();
    if (!reason.empty()) {
        cmlog.debug("Get get_incremental_repair_write_lock for {} done", reason);
    }
    co_return ret;
}

future<compaction_reenabler>
compaction_manager::await_and_disable_compaction(compaction_group_view& t) {
    compaction_reenabler cre(*this, t);
    co_await await_ongoing_compactions(&t);
    co_return cre;
}


compaction_reenabler
compaction_manager::stop_and_disable_compaction_no_wait(compaction_group_view& t, sstring reason) {
    compaction_reenabler cre(*this, t);
    try {
        do_stop_ongoing_compactions(std::move(reason), [&t] (const compaction_group_view* x) { return x == &t; } , {});
    } catch (...) {
        cmlog.error("Stopping ongoing compactions failed: {:t}.  Ignored", std::current_exception());
    }
    return cre;
}

future<compaction_reenabler>
compaction_manager::stop_and_disable_compaction(sstring reason, compaction_group_view& t) {
    compaction_reenabler cre(*this, t);
    co_await stop_ongoing_compactions(std::move(reason), &t);
    co_return cre;
}

future<>
compaction_manager::run_with_compaction_disabled(compaction_group_view& t, std::function<future<> ()> func, sstring reason) {
    compaction_reenabler cre = co_await stop_and_disable_compaction(std::move(reason), t);

    // Hold sstable_set_lock while running the function (which typically captures
    // sstables and registers them as compacting).  This serializes with
    // concurrent replacers that mutate the sstable set, preventing them from
    // making the captured snapshot stale.
    auto& cs = get_compaction_state(&t);
    auto units = co_await get_units(cs.sstable_set_lock, 1);
    co_await func();
}

}

auto fmt::formatter<compaction::compaction_task_executor::state>::format(compaction::compaction_task_executor::state s,
                                                                         fmt::format_context& ctx) const -> decltype(ctx.out()) {
    std::string_view name;
    switch (s) {
    using enum compaction::compaction_task_executor::state;
    case none:
        name = "none";
        break;
    case pending:
        name = "pending";
        break;
    case active:
        name = "active";
        break;
    case done:
        name = "done";
        break;
    case postponed:
        name = "postponed";
        break;
    case failed:
        name = "failed";
        break;
    }
    return fmt::format_to(ctx.out(), "{}", name);
}

auto fmt::formatter<compaction::compaction_task_executor>::format(const compaction::compaction_task_executor& ex,
                                                                  fmt::format_context& ctx) const -> decltype(ctx.out()) {
    auto* t = ex._compacting_table;
    return fmt::format_to(ctx.out(), "{} task {} for table {} [{}]",
                          ex._description, fmt::ptr(&ex), *t, fmt::ptr(t));
}

namespace compaction {

inline std::unique_ptr<compaction_controller> make_compaction_controller(const compaction_manager::scheduling_group& csg, float static_shares, std::optional<float> max_shares, std::function<double()> fn) {
    return std::make_unique<backlog_proportional_compaction_controller>(csg, static_shares, max_shares, 250ms, std::move(fn));
}

std::unique_ptr<rate_matching_compaction_controller> compaction_manager::make_rate_matching_compaction_controller(rate_matching_compaction_controller::dry_run dry_run) {
    // Updated every minute: often enough to follow compactions completing, rarely enough
    // for the rates, averaged over minutes, to respond to the shares.
    return std::make_unique<rate_matching_compaction_controller>(_cfg.rate_matching_controller, compaction_sg(), static_shares(), max_shares(), 1min,
            [this, dry_run] {
                auto credited = credit_compaction_progress();
                auto rates = _backlog_manager.rates();
                // For the backlog metrics, which report the backlog last read, like the backlog
                // controller does at its every update. In shadow mode the backlog controller is
                // active and reads it every 250ms, so it isn't read again here: a failing read
                // disables the tracker the active controller uses.
                if (!dry_run) {
                    _last_backlog = backlog();
                }
                if (compaction_rates_logger.is_enabled(log_level::debug)) {
                    std::vector<sstring> running;
                    for (auto& task : _tasks) {
                        if (compaction_driven_by_controller(task) && task.compacting_table()) {
                            running.push_back(format("{}.{} {} bytes in", task.compacting_table()->schema()->ks_name(),
                                    task.compacting_table()->schema()->cf_name(), task.compaction_progress()));
                        }
                    }
                    compaction_rates_logger.debug("shard: target {:.0f} B/s, achieved {:.0f} B/s over {}s, backlog {:.0f} bytes (normalized {:.2f}), "
                            "regular compaction busy {}ms in total, credited {} bytes in flight, running [{}]",
                            rates.target.per_second(), rates.achieved.per_second(), rates.achieved.interval().count(),
                            _last_backlog, _last_backlog / available_memory(), std::chrono::duration_cast<std::chrono::milliseconds>(regular_compaction_busy_time()).count(),
                            credited, fmt::join(running, ", "));
                }
                return rates;
            },
            dry_run);
}

lowres_clock::duration compaction_manager::regular_compaction_busy_time() const noexcept {
    auto busy_time = _stats.regular_compaction_busy_time;
    if (_stats.running_regular_compactions) {
        busy_time += lowres_clock::now() - _stats.regular_compaction_busy_since;
    }
    return busy_time;
}

const rate_matching_compaction_controller* compaction_manager::get_rate_matching_compaction_controller() const noexcept {
    if (auto controller = dynamic_cast<const rate_matching_compaction_controller*>(_compaction_controller.get())) {
        return controller;
    }
    return dynamic_cast<const rate_matching_compaction_controller*>(_shadow_compaction_controller.get());
}

void compaction_manager::stop_compaction_controller(std::unique_ptr<compaction_controller> controller) {
    // The controller stops right away, and is destroyed once its shutdown completes.
    auto shutdown = controller->shutdown().finally([controller = std::move(controller)] {});
    _replaced_compaction_controller_shutdown = _replaced_compaction_controller_shutdown.then([shutdown = std::move(shutdown)] () mutable {
        return std::move(shutdown);
    });
}

void compaction_manager::bind_rate_matching_settings() {
    // The controllers read them from here, so that they can change at runtime.
    _rate_matching_gain.set(_cfg.rate_matching_controller.gain());
    _cfg.rate_matching_controller.gain = utils::updateable_value<double>(_rate_matching_gain);
    _rate_matching_max_step.set(_cfg.rate_matching_controller.max_step());
    _cfg.rate_matching_controller.max_step = utils::updateable_value<double>(_rate_matching_max_step);
}

void compaction_manager::set_rate_matching_rate_window(std::chrono::seconds window) {
    auto cfg = _cfg.rate_matching_controller;
    cfg.rate_window = window;
    try {
        cfg.validate();
    } catch (...) {
        cmlog.error("Ignoring the rate window of the rate-matching compaction controller: {}", std::current_exception());
        return;
    }
    _cfg.rate_matching_controller.rate_window = window;
}

void compaction_manager::set_rate_matching_achieved_window(std::chrono::seconds window) {
    auto cfg = _cfg.rate_matching_controller;
    cfg.achieved_window = window;
    try {
        cfg.validate();
    } catch (...) {
        cmlog.error("Ignoring the achieved window of the rate-matching compaction controller: {}", std::current_exception());
        return;
    }
    _cfg.rate_matching_controller.achieved_window = window;
}

void compaction_manager::set_rate_matching_responsiveness(double responsiveness) {
    // The controller checks it at every update, and leaves the shares alone while it is out of range.
    _rate_matching_gain.set(responsiveness);
}

void compaction_manager::set_rate_matching_max_step(double max_step) {
    _rate_matching_max_step.set(max_step);
}

std::unique_ptr<compaction_controller> compaction_manager::make_backlog_proportional_compaction_controller() {
    return make_compaction_controller(compaction_sg(), static_shares(), _cfg.max_shares.get(), [this] () -> float {
        _last_backlog = backlog();
        auto b = _last_backlog / available_memory();
        // This means we are using an unimplemented strategy
        if (compaction_controller::backlog_disabled(b)) {
            // returning the normalization factor means that we'll return the maximum
            // output in the _control_points. We can get rid of this when we implement
            // all strategies.
            return backlog_proportional_compaction_controller::normalization_factor;
        }
        return b;
    });
}

void compaction_manager::use_backlog_proportional_compaction_controller() {
    if (dynamic_cast<backlog_proportional_compaction_controller*>(_compaction_controller.get())) {
        return;
    }
    stop_compaction_controller(std::exchange(_compaction_controller, make_backlog_proportional_compaction_controller()));
    cmlog.info("Using the backlog-proportional compaction controller");
    if (_rate_matching_shadow_mode) {
        shadow_compaction_controller_with_rate_matching();
    }
}

void compaction_manager::set_compaction_controller(std::string_view controller) {
    // The manager is stopped as soon as the node is asked to stop, while the cluster config
    // listener still runs. A controller started now would never be shut down.
    if (_state == state::stopped) {
        return;
    }
    if (controller == "rate_matching") {
        use_rate_matching_compaction_controller();
    } else {
        use_backlog_proportional_compaction_controller();
    }
}

void compaction_manager::use_rate_matching_compaction_controller() {
    if (dynamic_cast<rate_matching_compaction_controller*>(_compaction_controller.get())) {
        return;
    }
    // The replaced controller stops right away, so that it doesn't set the shares anymore.
    // So does the shadow one, if any: there is nothing left to compare it with.
    stop_compaction_controller(std::exchange(_compaction_controller, make_rate_matching_compaction_controller(rate_matching_compaction_controller::dry_run::no)));
    if (_shadow_compaction_controller) {
        stop_compaction_controller(std::move(_shadow_compaction_controller));
    }
    cmlog.info("Using the rate-matching compaction controller");
}

void compaction_manager::shadow_compaction_controller_with_rate_matching() {
    if (_shadow_compaction_controller || dynamic_cast<rate_matching_compaction_controller*>(_compaction_controller.get())) {
        return;
    }
    _shadow_compaction_controller = make_rate_matching_compaction_controller(rate_matching_compaction_controller::dry_run::yes);
    cmlog.info("Running the rate-matching compaction controller in a dry run alongside the compaction controller");
}

void compaction_manager::set_rate_matching_shadow_mode(bool enabled) {
    // See set_compaction_controller().
    if (_state == state::stopped) {
        return;
    }
    _rate_matching_shadow_mode = enabled;
    if (enabled) {
        shadow_compaction_controller_with_rate_matching();
    } else if (_shadow_compaction_controller) {
        stop_compaction_controller(std::move(_shadow_compaction_controller));
        cmlog.info("Stopped the dry run of the rate-matching compaction controller");
    }
}

compaction::compaction_state::~compaction_state() {
    compaction_done.broken();
}

const std::unordered_set<sstables::shared_sstable>& compaction::compaction_state::sstables_requiring_cleanup() const {
    static const std::unordered_set<sstables::shared_sstable> empty;
    return _cleanup_state ? _cleanup_state->sstables_requiring_cleanup : empty;
}

bool compaction::compaction_state::requires_cleanup(const sstables::shared_sstable& sst) const {
    return _cleanup_state && _cleanup_state->sstables_requiring_cleanup.contains(sst);
}

compaction::owned_ranges_ptr compaction::compaction_state::cleanup_owned_ranges() const {
    return _cleanup_state ? _cleanup_state->owned_ranges_ptr : compaction::owned_ranges_ptr{};
}

void compaction::compaction_state::insert_sstable_requiring_cleanup(const sstables::shared_sstable& sst) {
    if (!_cleanup_state) {
        _cleanup_state = std::make_unique<cleanup_state>();
    }
    _cleanup_state->sstables_requiring_cleanup.insert(sst);
}

bool compaction::compaction_state::erase_sstable_requiring_cleanup(const sstables::shared_sstable& sst) {
    if (!_cleanup_state) {
        return false;
    }
    bool erased = _cleanup_state->sstables_requiring_cleanup.erase(sst) != 0;
    if (_cleanup_state->sstables_requiring_cleanup.empty()) {
        // Releasing the cleanup state also drops the associated owned ranges,
        // matching the previous behaviour of clearing owned_ranges_ptr once the
        // cleanup set became empty.
        _cleanup_state.reset();
    }
    return erased;
}

void compaction::compaction_state::set_cleanup_owned_ranges(compaction::owned_ranges_ptr ranges) {
    // Owned ranges are only meaningful while there are sstables requiring
    // cleanup: they are released together with the cleanup_state once the
    // sstable set drains (see erase_sstable_requiring_cleanup). Storing ranges
    // with no such sstables would create a cleanup_state that never drains,
    // leaking the ranges and defeating the lazy-allocation memory saving. The
    // sole caller already guards this with has_sstables_requiring_cleanup();
    // report it so a future unguarded caller is caught rather than silently
    // resurrecting that footgun.
    if (!has_sstables_requiring_cleanup()) {
        on_internal_error(cmlog, "set_cleanup_owned_ranges() called with no sstables requiring cleanup");
    }
    _cleanup_state->owned_ranges_ptr = std::move(ranges);
}

void sstables_task_executor::release() noexcept {
    _cm._stats.pending_tasks -= _sstables.size() - (_state == state::pending);
    _sstables = {};
    compaction_task_executor::release();
}

void compaction_task_executor::release() noexcept {
}

future<compaction_manager::compaction_stats_opt> compaction_task_executor::run_compaction() noexcept {
    try {
        _compaction_done = stopping() ? make_exception_future<compaction_manager::compaction_stats_opt>(make_compaction_stopped_exception())
            : do_run();
        return compaction_done();
    } catch (...) {
        return current_exception_as_future<compaction_manager::compaction_stats_opt>();
    }
}

compaction_task_executor::state compaction_task_executor::switch_state(state new_state) {
    auto old_state = std::exchange(_state, new_state);
    switch (old_state) {
    case state::none:
    case state::done:
    case state::postponed:
    case state::failed:
        break;
    case state::pending:
        --_cm._stats.pending_tasks;
        break;
    case state::active:
        --_cm._stats.active_tasks;
        if (_type == compaction_type::Compaction && --_cm._stats.running_regular_compactions == 0) {
            _cm._stats.regular_compaction_busy_time += lowres_clock::now() - _cm._stats.regular_compaction_busy_since;
        }
        break;
    }
    switch (new_state) {
    case state::none:
    case state::postponed:
    case state::failed:
        break;
    case state::pending:
        ++_cm._stats.pending_tasks;
        break;
    case state::active:
        ++_cm._stats.active_tasks;
        if (_type == compaction_type::Compaction && _cm._stats.running_regular_compactions++ == 0) {
            _cm._stats.regular_compaction_busy_since = lowres_clock::now();
        }
        break;
    case state::done:
        ++_cm._stats.completed_tasks;
        break;
    }
    cmlog.debug("{}: switch_state: {} -> {}: pending={} active={} done={} errors={}", *this, old_state, new_state,
            _cm._stats.pending_tasks, _cm._stats.active_tasks, _cm._stats.completed_tasks, _cm._stats.errors);
    return old_state;
}

void sstables_task_executor::set_sstables(std::vector<sstables::shared_sstable> new_sstables) {
    if (!_sstables.empty()) {
        on_internal_error(cmlog, format("sstables were already set"));
    }
    _sstables = std::move(new_sstables);
    cmlog.debug("{}: set_sstables: {} sstable{}", *this, _sstables.size(), _sstables.size() > 1 ? "s" : "");
    _cm._stats.pending_tasks += _sstables.size() - (_state == state::pending);
}

sstables::shared_sstable sstables_task_executor::consume_sstable() {
    if (_sstables.empty()) {
        on_internal_error(cmlog, format("no more sstables"));
    }
    auto sst = _sstables.back();
    _sstables.pop_back();
    --_cm._stats.pending_tasks; // from this point on, switch_state(pending|active) works the same way as any other task
    cmlog.debug("{}", format("consumed {}", sst->get_filename()));
    return sst;
}

template <typename ExceptionFactory>
future<semaphore_units<ExceptionFactory>> compaction_task_executor::acquire_semaphore(basic_semaphore<ExceptionFactory>& sem, size_t units) {
    return seastar::get_units(sem, units, _compaction_data.abort).handle_exception_type([this] (const abort_requested_exception& e) {
        auto s = _compacting_table->schema();
        return make_exception_future<semaphore_units<ExceptionFactory>>(
                compaction_stopped_exception(s->ks_name(), s->cf_name(), e.what()));
    });
}

void compaction_task_executor::setup_new_compaction(sstables::run_id output_run_id) {
    _compaction_data = _cm.create_compaction_data();
    _output_run_identifier = output_run_id;
    switch_state(state::active);
}

void compaction_task_executor::finish_compaction(state finish_state) noexcept {
    switch_state(finish_state);
    _output_run_identifier = sstables::run_id::create_null_id();
    if (finish_state != state::failed) {
        _compaction_retry.reset();
    }
    _compaction_state.notify_compaction_done();
}

void compaction_task_executor::stop_compaction(sstring reason) noexcept {
    _compaction_data.stop(std::move(reason));
}

compaction_stopped_exception compaction_task_executor::make_compaction_stopped_exception() const {
    auto s = _compacting_table->schema();
    return compaction_stopped_exception(s->ks_name(), s->cf_name(), _compaction_data.stop_requested);
}

class compaction_manager::strategy_control : public compaction::strategy_control {
    compaction_manager& _cm;
public:
    explicit strategy_control(compaction_manager& cm) noexcept : _cm(cm) {}

    bool has_ongoing_compaction(compaction_group_view& table_s) const noexcept override {
        return std::any_of(_cm._tasks.begin(), _cm._tasks.end(), [&s = table_s.schema()] (const compaction_task_executor& task) {
            return task.compaction_running()
                && task.compacting_table()->schema()->ks_name() == s->ks_name()
                && task.compacting_table()->schema()->cf_name() == s->cf_name();
        });
    }

    future<std::vector<sstables::shared_sstable>> candidates(compaction_group_view& t) const override {
        auto main_set = co_await t.main_sstable_set();
        co_return _cm.get_candidates(t, *main_set->all());
    }

    future<std::vector<sstables::frozen_sstable_run>> candidates_as_runs(compaction_group_view& t) const override {
        auto main_set = co_await t.main_sstable_set();
        co_await utils::get_local_injector().inject("regular_compaction_pause_after_snapshot",
                [this, &t, &main_set] (auto& handler) -> future<> {
            if (is_system_keyspace(t.schema()->ks_name()) || main_set->size() == 0
                    || !_cm.can_proceed(&t)) {
                co_return;
            }
            bool has_compacting = std::ranges::any_of(main_set->all_sstable_runs(),
                    [this] (const auto& run) { return !_cm.eligible_for_compaction(run); });
            if (!has_compacting) {
                co_return;
            }
            cmlog.info("regular_compaction_pause_after_snapshot: waiting");
            co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5});
            cmlog.info("regular_compaction_pause_after_snapshot: released");
        });
        co_return _cm.get_candidates(t, main_set->all_sstable_runs());
    }
};

compaction_manager::compaction_manager(config cfg, abort_source& as, tasks::task_manager& tm)
    : _task_manager_module(make_shared<task_manager_module>(tm))
    , _sys_ks("compaction_manager::system_keyspace")
    , _cfg(std::move(cfg))
    , _compaction_submission_timer(compaction_sg(), compaction_submission_callback())
    , _automatic_scrub_submission_timer(maintenance_sg(), automatic_scrub_submission_callback())
    , _compaction_controller(make_backlog_proportional_compaction_controller())
    , _early_abort_subscription(as.subscribe([this] () noexcept {
        do_stop();
    }))
    , _update_compaction_static_shares_action([this] { return update_static_shares(static_shares()); })
    , _compaction_static_shares_observer(_cfg.static_shares.observe(_update_compaction_static_shares_action.make_observer()))
    , _compaction_max_shares_observer(_cfg.max_shares.observe([this] (const float& max_shares) {
        cmlog.info("Updating max shares to {}", max_shares);
        _compaction_controller->set_max_shares(max_shares);
        if (_shadow_compaction_controller) {
            _shadow_compaction_controller->set_max_shares(max_shares);
        }
    }))
    , _strategy_control(std::make_unique<strategy_control>(*this))
{
    _cfg.rate_matching_controller.validate();
    bind_rate_matching_settings();
    tm.register_module(_task_manager_module->get_name(), _task_manager_module);
    register_metrics();
}

compaction_manager::compaction_manager(tasks::task_manager& tm)
    : _task_manager_module(make_shared<task_manager_module>(tm))
    , _sys_ks("compaction_manager::system_keyspace")
    , _cfg(config{ .available_memory = 1 })
    , _compaction_submission_timer(compaction_sg(), compaction_submission_callback())
    , _automatic_scrub_submission_timer(maintenance_sg(), automatic_scrub_submission_callback())
    , _compaction_controller(make_compaction_controller(compaction_sg(), 1, std::nullopt, [] () -> float { return 1.0; }))
    , _update_compaction_static_shares_action([] { return make_ready_future<>(); })
    , _compaction_static_shares_observer(_cfg.static_shares.observe(_update_compaction_static_shares_action.make_observer()))
    , _compaction_max_shares_observer(_cfg.max_shares.observe([] (const float& max_shares) {}))
    , _strategy_control(std::make_unique<strategy_control>(*this))
{
    bind_rate_matching_settings();
    tm.register_module(_task_manager_module->get_name(), _task_manager_module);
    // No metric registration because this constructor is supposed to be used only by the testing
    // infrastructure.
}

compaction_manager::~compaction_manager() {
    // Assert that compaction manager was explicitly stopped, if started.
    // Otherwise, fiber(s) will be alive after the object is stopped.
    SCYLLA_ASSERT(_state == state::none || _state == state::stopped);
}

void compaction_manager::register_metrics() {
    namespace sm = seastar::metrics;

    _metrics.add_group("compaction_manager", {
        sm::make_gauge("compactions", [this] { return _stats.active_tasks; },
                       sm::description("Holds the number of currently active compactions."))(basic_level),
        sm::make_gauge("pending_compactions", [this] { return _stats.pending_tasks; },
                       sm::description("Holds the number of compaction tasks waiting for an opportunity to run.")),
        sm::make_counter("completed_compactions", [this] { return _stats.completed_tasks; },
                       sm::description("Holds the number of completed compaction tasks.")),
        sm::make_counter("failed_compactions", [this] { return _stats.errors; },
                       sm::description("Holds the number of failed compaction tasks.")),
        sm::make_gauge("postponed_compactions", [this] { return _postponed.size(); },
                       sm::description("Holds the number of tables with postponed compaction.")),
        sm::make_gauge("backlog", [this] { return _last_backlog; },
                       sm::description("Holds the sum of compaction backlog for all tables in the system.")),
        sm::make_gauge("normalized_backlog", [this] { return _last_backlog / available_memory(); },
                       sm::description("Holds the sum of normalized compaction backlog for all tables in the system. Backlog is normalized by dividing backlog by shard's available memory.")),
        sm::make_counter("validation_errors", [this] { return _validation_errors; },
                       sm::description("Holds the number of encountered validation errors.")).set_skip_when_empty(),
        // Of rate_matching_compaction_controller, whether it sets the shares or runs in a dry run.
        sm::make_gauge("rate_matching_controller_shares", [this] { auto controller = get_rate_matching_compaction_controller(); return controller ? controller->shares() : 0; },
                       sm::description("Holds the shares of regular compaction the rate-matching compaction controller set, or would set in shadow mode.")),
        sm::make_gauge("rate_matching_controller_target_bytes_per_second", [this] {
                           auto controller = get_rate_matching_compaction_controller();
                           return controller ? controller->last_rates().target.per_second() : 0;
                       },
                       sm::description("Holds the rate regular compaction must run at, in bytes per second, as of the rate-matching compaction controller's last update.")),
        sm::make_gauge("rate_matching_controller_achieved_bytes_per_second", [this] {
                           auto controller = get_rate_matching_compaction_controller();
                           return controller ? controller->last_rates().achieved.per_second() : 0;
                       },
                       sm::description("Holds the rate regular compaction ran at, in bytes per second, as of the rate-matching compaction controller's last update.")),
    });
}

void compaction_manager::enable() {
    if (_state == state::stopped) {
        // The manager is being (or has been) stopped, e.g. shutdown started
        // before enable() was ever called. A late caller (e.g. a
        // disk_space_monitor callback that fires while the monitor is still
        // alive during shutdown) must not resurrect the state machine.
        return;
    }

    cmlog.info("Asked to enable");

    if (_state == state::none) {
        _state = state::running;
        SCYLLA_ASSERT(_disabled_state_count == 0);
    } else if (_disabled_state_count > 0 && --_disabled_state_count > 0) {
        cmlog.debug("Compaction manager is still disabled, requires {} more call(s) to enable()", _disabled_state_count);
        return;
    }

    _compaction_submission_timer.cancel();
    _compaction_submission_timer.arm_periodic(periodic_compaction_submission_interval());
    // Unlike the periodic compaction submission timer, this one keeps running after the
    // compaction manager is drained and submission is guarded instead in the callback.
    if (!_automatic_scrub_submission_timer.armed()) {
        _automatic_scrub_submission_timer.arm_periodic(automatic_scrub_submission_interval());
    }

    throwing_assert(!_waiting_reevaluation);
    _waiting_reevaluation.emplace(postponed_compactions_reevaluation());
    throwing_assert(!_waiting_automatic_scrub_reevaluation);
    _waiting_automatic_scrub_reevaluation.emplace(automatic_scrub_reevaluation());
    throwing_assert(!_waiting_split_sstable_rewrite_reevaluation);
    _waiting_split_sstable_rewrite_reevaluation.emplace(split_sstable_rewrite_reevaluation());
    // Tables may have been queued while disabled, e.g. by loading sstables at boot.
    reevaluate_split_sstable_rewrite();
    cmlog.info("Enabled");
}

std::function<void()> compaction_manager::compaction_submission_callback() {
    return [this] () mutable {
        auto now = gc_clock::now();
        for (auto& [table, state] : _compaction_state) {
            if (now - state.last_regular_compaction > periodic_compaction_submission_interval()) {
                postpone_compaction_for_table(table);
            }
        }
        reevaluate_postponed_compactions();
    };
}

std::function<void()> compaction_manager::automatic_scrub_submission_callback() {
    return [this] {
        // The timer is independent of enable()/drain(), so a tick landing while the manager
        // is disabled must do nothing: the reevaluation fiber only runs while it is enabled.
        if (is_disabled()) {
            return;
        }
        for (auto& [table, state] : _compaction_state) {
            if (automatic_scrub_enabled(*table) && !state.automatic_scrub_blocked) {
                schedule_table_for_automatic_scrub(table);
            }
        }
        reevaluate_automatic_scrub();
    };
}

future<> compaction_manager::do_one_automatic_scrub_reevaluation() {
    if (!_awaiting_automatic_scrub.empty()) {
        cmlog.debug("Running automatic scrub");
    }

    auto candidates = std::exchange(_awaiting_automatic_scrub, {});

    for (auto t : candidates) {
        try {
            if (is_disabled() || !_compaction_state.contains(t) || !automatic_scrub_enabled(*t)) {
                co_await coroutine::maybe_yield();
                continue;
            }

            co_await submit_automatic_scrub(*t);
        } catch (...) {
            if (_compaction_state.contains(t)) {
                cmlog.warn("Automatic scrub submission for {} failed: {}", *t, std::current_exception());
            } else {
                cmlog.warn("Automatic scrub submission failed: {}", std::current_exception());
            }
        }
    }
}

future<> compaction_manager::automatic_scrub_reevaluation() {
    while (true) {
        co_await _automatic_scrub_reevaluation.when([this] { return _automatic_scrub_reevaluation_requested; });
        _automatic_scrub_reevaluation_requested = false;

        if (is_disabled()) {
            _awaiting_automatic_scrub.clear();
            co_return;
        }

        co_await do_one_automatic_scrub_reevaluation();
    }
}

future<> compaction_manager::do_one_split_sstable_rewrite_reevaluation() {
    auto candidates = std::exchange(_awaiting_split_sstable_rewrite, {});
    for (auto t : candidates) {
        try {
            if (is_disabled() || !_compaction_state.contains(t)) {
                co_await coroutine::maybe_yield();
                continue;
            }
            co_await submit_split_sstable_rewrite(*t);
        } catch (...) {
            cmlog.warn("Rewrite of split sstables failed: {}", std::current_exception());
        }
    }
}

future<> compaction_manager::split_sstable_rewrite_reevaluation() {
    while (true) {
        co_await _split_sstable_rewrite_reevaluation.when([this] { return _split_sstable_rewrite_reevaluation_requested; });
        _split_sstable_rewrite_reevaluation_requested = false;
        if (is_disabled()) {
            co_return;
        }
        co_await do_one_split_sstable_rewrite_reevaluation();
    }
}

future<> compaction_manager::postponed_compactions_reevaluation() {
     while (true) {
        co_await _postponed_reevaluation.when([this] { return _postponed_reevaluation_requested; });
        _postponed_reevaluation_requested = false;
        if (is_disabled()) {
            _postponed.clear();
            co_return;
        }
        // A task_state being reevaluated can re-insert itself into postponed list, which is the reason
        // for moving the list to be processed into a local.
        auto postponed = std::exchange(_postponed, {});
        try {
            for (auto it = postponed.begin(); it != postponed.end();) {
                compaction_group_view* t = *it;
                it = postponed.erase(it);
                // skip reevaluation of a compaction_group_view that became invalid post its removal
                if (!_compaction_state.contains(t)) {
                    continue;
                }
                cmlog.debug("resubmitting postponed compaction for table {} [{}]", *t, fmt::ptr(t));
                submit(*t);
                co_await coroutine::maybe_yield();
            }
        } catch (...) {
            _postponed.insert(postponed.begin(), postponed.end());
        }
    }
}

void compaction_manager::reevaluate_postponed_compactions() noexcept {
    _postponed_reevaluation_requested = true;
    _postponed_reevaluation.signal();
}

void compaction_manager::reevaluate_automatic_scrub() noexcept {
    _automatic_scrub_reevaluation_requested = true;
    _automatic_scrub_reevaluation.signal();
}

void compaction_manager::reevaluate_split_sstable_rewrite() noexcept {
    _split_sstable_rewrite_reevaluation_requested = true;
    _split_sstable_rewrite_reevaluation.signal();
}

future<> compaction_manager::stop_split_sstable_rewrite() noexcept {
    auto waiting_reevaluation = std::exchange(_waiting_split_sstable_rewrite_reevaluation, std::nullopt);
    if (!waiting_reevaluation) {
        return make_ready_future();
    }
    reevaluate_split_sstable_rewrite();
    return std::move(*waiting_reevaluation);
}

void compaction_manager::schedule_split_sstable_rewrite(compaction_group_view& t) {
    if (!_compaction_state.contains(&t)) {
        return;
    }
    _awaiting_split_sstable_rewrite.insert(&t);
    reevaluate_split_sstable_rewrite();
}

bool compaction_manager::should_rewrite_split_sstable(const sstables::shared_sstable& sst) {
    if (!sst->has_data_subrange()) {
        return false;
    }
    // All components but Data.db are those of the sstable it was split off. The
    // sstable needs about the part of them which describes its partitions; a
    // rewrite would drop the rest.
    uint64_t on_disk = sst->get_file_size_stats().on_disk;
    auto shared_bytes = on_disk - sst->ondisk_data_size();
    auto all_partitions = sst->get_stats_metadata().estimated_partition_size.count();
    auto own_fraction = all_partitions ? std::min(1.0, double(sst->get_estimated_key_count()) / all_partitions) : 1.0;
    auto savings = uint64_t(shared_bytes * (1 - own_fraction));
    auto min_savings = utils::get_local_injector().inject_parameter<uint64_t>("split_sstable_rewrite_min_savings").value_or(uint64_t(2) << 20);
    return savings > on_disk / 10 && savings > min_savings;
}

future<> compaction_manager::stop_postponed_compactions() noexcept {
    auto waiting_reevaluation = std::exchange(_waiting_reevaluation, std::nullopt);
    if (!waiting_reevaluation) {
        return make_ready_future();
    }
    // Trigger a signal to properly exit from postponed_compactions_reevaluation() fiber
    reevaluate_postponed_compactions();
    return std::move(*waiting_reevaluation);
}

void compaction_manager::postpone_compaction_for_table(compaction_group_view* t) {
    _postponed.insert(t);
}

future<> compaction_manager::stop_automatic_scrub() noexcept {
    auto waiting_reevaluation = std::exchange(_waiting_automatic_scrub_reevaluation, std::nullopt);
    if (!waiting_reevaluation) {
        return make_ready_future();
    }
    // Trigger a signal to properly exit from automatic_scrub_reevaluation() fiber
    reevaluate_automatic_scrub();
    return std::move(*waiting_reevaluation);
}

void compaction_manager::schedule_table_for_automatic_scrub(compaction_group_view* t) {
    _awaiting_automatic_scrub.insert(t);
}

bool compaction_manager::should_be_automatically_scrubbed(const compaction_group_view& t, const sstables::shared_sstable& sst, for_regular_compaction regular) {
    auto scrub_period = t.scrub_period();
    if (!scrub_period) {
        return false;
    }

    if (sst->get_storage().is_object_storage()) {
        return false;
    }

    auto period = std::chrono::milliseconds{*scrub_period};
    // The scrub period is at least one submission interval, so the result is non-negative.
    auto not_validated_for = regular ? period / 2 : period - automatic_scrub_submission_interval();

    auto now = db_clock::now();
    auto scrub_older_than = now - not_validated_for;

    if (!sst->has_scylla_component()) {
        // We don't know when it was last validated.
        // Automatic scrub will add a Scylla component.
        return true;
    }

    auto timestamp = sst->get_scrub_time();

    if (!timestamp) {
        return true;
    }

    if (*timestamp > now) {
        // db_clock follows the system wall clock. In the case of a backwards
        // jump, treat the sstables validated in the future as requiring validation.
        return true;
    }

    return *timestamp < scrub_older_than;
}

void compaction_manager::stop_tasks(const std::vector<shared_ptr<compaction_task_executor>>& tasks, sstring reason) noexcept {
    // To prevent compaction from being postponed while tasks are being stopped,
    // let's stop all tasks before the deferring point below.
    for (auto& t : tasks) {
        cmlog.debug("Stopping {}", *t);
        t->stop_compaction(reason);
    }
}

future<> compaction_manager::await_tasks(std::vector<shared_ptr<compaction_task_executor>> tasks, bool task_stopped) const noexcept {
    co_await coroutine::parallel_for_each(tasks, [task_stopped] (auto& task) -> future<> {
        auto unlink_task = deferred_action([task, task_stopped] noexcept { if (task_stopped) { task->unlink(); } });
        try {
            co_await task->compaction_done();
        } catch (compaction_stopped_exception&) {
            // swallow stop exception if a given procedure decides to propagate it to the caller,
            // as it happens with reshard and reshape.
        } catch (...) {
            // just log any other errors as the callers have nothing to do with them.
            cmlog.debug("Awaiting {}: task returned error: {:t}", *task, std::current_exception());
            co_return;
        }
        cmlog.debug("Awaiting {}: done", *task);
    });
}

std::vector<shared_ptr<compaction_task_executor>>
compaction_manager::do_stop_ongoing_compactions(sstring reason, std::function<bool(const compaction_group_view*)> filter, std::optional<compaction_type_set> types_opt) noexcept {
    // Avoid get_compactions(filter): it builds a vector<compaction_info>, copying ks_name/cf_name
    // for every matching task, just to be discarded here for its count.
    auto ongoing_compactions = std::ranges::count_if(_tasks, [&filter] (const compaction_task_executor& task) {
        return filter(task.compacting_table());
    });
    auto tasks = _tasks
            | std::views::filter([&filter, types_opt] (const auto& task) {
                return filter(task.compacting_table()) && (!types_opt || types_opt->contains(task.compaction_type()));
            })
            | std::views::transform([] (auto& task) { return task.shared_from_this(); })
            | std::ranges::to<std::vector<shared_ptr<compaction_task_executor>>>();
    logging::log_level level = tasks.empty() ? log_level::debug : log_level::info;
    if (cmlog.is_enabled(level)) {
        std::string scope = "";
        if (!tasks.empty()) {
            const compaction_group_view* t = tasks.front()->compacting_table();
            if (std::find_if(tasks.begin(), tasks.end(), [t] (auto& x) { return x->compacting_table() != t; }) == tasks.end()) {
                scope = fmt::format(" for table {}", *t);
            }
        }
        if (types_opt) {
            scope += fmt::format(" {} types={}", scope.size() ? "and" : "for", fmt::join(*types_opt, ","));
        }
        cmlog.log(level, "Stopping {} tasks for {} ongoing compactions{} due to {}", tasks.size(), ongoing_compactions, scope, reason);
    }
    stop_tasks(tasks, std::move(reason));
    // Stopping compactions, e.g., when auto-compaction is disabled, can end a
    // wait for compaction even if no compaction completes.
    for (auto& [view, cstate] : _compaction_state) {
        if (filter(view)) {
            cstate.notify_compaction_done();
        }
    }
    return tasks;
}

future<> compaction_manager::stop_ongoing_compactions(sstring reason, std::optional<compaction_type_set> types_opt, std::function<bool(const compaction_group_view*)> filter) noexcept {
    try {
        auto tasks = do_stop_ongoing_compactions(std::move(reason), std::move(filter), types_opt);
        bool task_stopped = true;
        co_await await_tasks(std::move(tasks), task_stopped);
    } catch (...) {
        cmlog.error("Stopping ongoing compactions failed: {:t}.  Ignored", std::current_exception());
    }
    co_return;
}

future<> compaction_manager::drain() {
    cmlog.info("Asked to drain");
    if (_state == state::none) {
        _state = state::running;
    }

    ++_disabled_state_count;

    _compaction_submission_timer.cancel();

    // Stop ongoing compactions, if the request has not been sent already and wait for them to stop.
    co_await stop_ongoing_compactions("drain");
    co_await coroutine::all(
        [this] { return stop_postponed_compactions(); },
        [this] { return stop_automatic_scrub(); },
        [this] { return stop_split_sstable_rewrite(); }
    );
    cmlog.info("Drained");
}

future<> compaction_manager::start(const db::config& cfg, utils::disk_space_monitor* dsm) {
    if (dsm && (this_shard_id() == 0)) {
        _out_of_space_subscription = dsm->subscribe(cfg.critical_disk_utilization_level, [this] (auto threshold_reached) {
            if (threshold_reached) {
                return container().invoke_on_all([] (compaction_manager& cm) {
                    cm._in_critical_disk_utilization_mode = true;
                    return cm.drain();
                });
            }
            return container().invoke_on_all([] (compaction_manager& cm) {
                cm._in_critical_disk_utilization_mode = false;
                cm.enable();
            });
        });
    }

    return make_ready_future<>();
}

future<> compaction_manager::stop() noexcept {
    do_stop();
    if (_stop_future) {
        co_await std::exchange(*_stop_future, make_ready_future());
    }
}

future<> compaction_manager::really_do_stop() noexcept {
    cmlog.info("Asked to stop");
    // Reset the metrics registry
    _metrics.clear();
    co_await stop_ongoing_compactions("shutdown");
    co_await _task_manager_module->stop();
    co_await coroutine::parallel_for_each(_compaction_state, [this] (auto& entry) -> future<> {
        auto& [t, cs] = entry;
        if (!cs.gate.is_closed()) {
            cmlog.debug("Closing compaction state gate of {}.{} compaction group {}", t->schema()->ks_name(), t->schema()->cf_name(), t->get_group_id());
            co_await close_compaction_state_gate(cs);
        }
    });
    if (!_tasks.empty()) {
        on_fatal_internal_error(cmlog, format("{} tasks still exist after being stopped", _tasks.size()));
    }
    co_await coroutine::all(
        [this] { return stop_postponed_compactions(); },
        [this] { return stop_automatic_scrub(); },
        [this] { return stop_split_sstable_rewrite(); }
    );
    co_await _sys_ks.close();
    _weight_tracker.clear();
    _compaction_submission_timer.cancel();
    _automatic_scrub_submission_timer.cancel();
    co_await _compaction_controller->shutdown();
    if (_shadow_compaction_controller) {
        co_await _shadow_compaction_controller->shutdown();
    }
    co_await std::move(_replaced_compaction_controller_shutdown);
    co_await _update_compaction_static_shares_action.join();
    cmlog.info("Stopped");
}

void compaction_manager::do_stop() noexcept {
    if (_stop_future) {
        return;
    }

    if (_state == state::none) {
        // Possible when the node shuts down before enable() is called,
        // e.g. due to an early startup failure. The task manager module
        // was registered in the constructor and must be unregistered.
        // The static shares action was subscribed to static_shares config
        // updates in the constructor too, so it can have an invocation in
        // flight, which touches this object after it completes. It has to be
        // drained as well, just like really_do_stop() does.
        // Move to state::stopped right away, so that a late enable()/drain()
        // call (e.g. triggered by a disk_space_monitor callback that is still
        // alive during shutdown) doesn't resurrect the state machine and
        // leave it in a non-terminal state forever (see destructor assert).
        _state = state::stopped;
        _stop_future = _task_manager_module->stop().then([this] {
            return _update_compaction_static_shares_action.join();
        });
        return;
    }

    try {
        _state = state::stopped;
        _stop_future = really_do_stop();
    } catch (...) {
        cmlog.error("Failed to stop the manager: {:t}", std::current_exception());
    }
}

inline bool compaction_manager::can_proceed(compaction_group_view* t) const {
    if (is_disabled()) {
        return false;
    }
    auto found = _compaction_state.find(t);
    if (found == _compaction_state.end()) {
        return false;
    }
    return !found->second.compaction_disabled();
}

future<> compaction_task_executor::perform() {
    _stats = co_await _cm.perform_task(shared_from_this(), _do_throw_if_stopping);
}

inline bool compaction_task_executor::can_proceed(throw_if_stopping do_throw_if_stopping) const {
    if (stopping()) {
        // Allow caller to know that task (e.g. reshape) was asked to stop while waiting for a chance to run.
        if (do_throw_if_stopping) {
            throw make_compaction_stopped_exception();
        }
        return false;
    }
    return _cm.can_proceed(_compacting_table);
}

future<stop_iteration> compaction_task_executor::maybe_retry(std::exception_ptr err, bool throw_on_abort) {
    try {
        std::rethrow_exception(err);
    } catch (compaction_stopped_exception& e) {
        cmlog.info("{}: {}: stopping", *this, e.what());
    } catch (compaction_aborted_exception& e) {
        cmlog.error("{}: {}: stopping", *this, e.what());
        _cm._stats.errors++;
        if (throw_on_abort) {
            throw;
        }
    } catch (storage_io_error& e) {
        cmlog.error("{}: failed due to storage io error: {}: stopping", *this, e.what());
        _cm._stats.errors++;
        _cm.do_stop();
        throw;
    } catch (...) {
        if (can_proceed()) {
            _cm._stats.errors++;
            cmlog.error("{}: failed: {}. Will retry in {} seconds", *this, std::current_exception(),
                    std::chrono::duration_cast<std::chrono::seconds>(_compaction_retry.sleep_time()).count());
            switch_state(state::pending);
            auto retry_future = utils::get_local_injector().enter("compaction_task_executor_compaction_retry_sleep_aborted")
                ? make_exception_future(sleep_aborted{})
                : _compaction_retry.retry(_compaction_data.abort);
            return retry_future.handle_exception_type([this] (sleep_aborted&) {
                return make_exception_future<>(make_compaction_stopped_exception());
            }).then([] {
                return make_ready_future<stop_iteration>(false);
            });
        }
        throw;
    }
    return make_ready_future<stop_iteration>(true);
}

static void log_automatic_sstable_quarantine(std::string_view task_description, utils::UUID compaction_uuid, const sstables::shared_sstable& sst, const compaction_group_view& t) {
    cmlog.error("Automatically quarantined malformed sstable {} in {} by {} (UUID {})", sst, t, task_description, compaction_uuid);
}

class regular_compaction_task_executor : public compaction_task_executor {
public:
    regular_compaction_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view& t)
        : compaction_task_executor(mgr, do_throw_if_stopping, &t, compaction_type::Compaction, "Compaction")
    {}
private:
    static sstables::shared_sstable sstable_to_quarantine(const sstables::malformed_sstable_exception& ex, std::span<const sstables::shared_sstable> ssts) {
        auto it = std::ranges::find(ssts, ex.generation(), &sstables::sstable::generation);
        return it != ssts.end() ? *it : nullptr;
    }

    future<> quarantine_sstable(const sstables::shared_sstable& sst) {
        try {
            utils::get_local_injector().inject("regular_compaction_quarantine_fail", [] { throw std::runtime_error("quarantine failure injection"); });
            co_await sst->change_state(sstables::sstable_state::quarantine);
            log_automatic_sstable_quarantine(description(), _compaction_data.compaction_uuid, sst, *_compacting_table);
        } catch (const storage_io_error&) {
            throw;
        } catch (...) {
            auto s = _compacting_table->schema();
            throw compaction_aborted_exception(s->ks_name(), s->cf_name(),
                fmt::format("Failed to quarantine {}: {}", sst, std::current_exception()));
        }
    }

    future<> maybe_validate_component_digests(std::span<const sstables::shared_sstable> sstables) {
        compaction_group_view& t = *_compacting_table;
        if (!automatic_scrub_enabled(t)) {
            co_return;
        }

        co_await coroutine::parallel_for_each(sstables, [this, &t] (const sstables::shared_sstable& sst) -> future<> {
            if (!compaction_manager::should_be_automatically_scrubbed(t, sst, compaction_manager::for_regular_compaction::yes)) {
                co_return;
            }

            std::exception_ptr ex;
            bool aborted = false;
            try {
                co_await sst->validate_digests(sstables::sstable::skip_data_digest::yes, _compaction_data.abort);
            } catch (const sstables::malformed_sstable_exception&) {
                ex = std::current_exception();
            } catch (const abort_requested_exception&) {
                aborted = true;
            }

            if (aborted) [[unlikely]] {
                co_await coroutine::return_exception(make_compaction_stopped_exception());
            }

            if (ex) [[unlikely]] {
                _cm._validation_errors++;
                co_await coroutine::return_exception_ptr(sstables::maybe_attribute_malformed_sstable_exception(std::move(ex), sst->generation()));
            }
        });
    }

protected:
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        if (!is_system_keyspace(_compacting_table->schema()->ks_name())) {
            co_await utils::get_local_injector().inject("compaction_regular_compaction_task_executor_do_run", utils::wait_for_message(10s));
        }

        co_await coroutine::switch_to(_cm.compaction_sg());

        for (;;) {
            auto uuid = utils::make_random_uuid();
            if (!can_proceed()) {
                co_return std::nullopt;
            }
            switch_state(state::pending);

            std::optional<semaphore_units<>> automatic_scrub_exclusion;
            if (!_compacting_table->get_compaction_strategy().parallel_compaction()) {
                // Wait for auto scrub to finish scrubbing its current sstable.
                automatic_scrub_exclusion = co_await acquire_semaphore(_compaction_state.automatic_compaction_sem);
            }

            // Read lock serializes with major compaction (which takes write lock).
            auto lock_holder = co_await _compaction_state.lock.hold_read_lock();
            if (!can_proceed()) {
                co_return std::nullopt;
            }

            // sstable_set_lock protects the atomicity of snapshot + filter + registration,
            // preventing split's replacer from mutating the sstable set and deregistering
            // sstables between our snapshot capture and eligibility filter.
            auto sstable_set_units = co_await get_units(_compaction_state.sstable_set_lock, 1);
            if (!can_proceed()) {
                co_return std::nullopt;
            }

            compaction_group_view& t = *_compacting_table;
            compaction_strategy cs = t.get_compaction_strategy();
            compaction_descriptor descriptor = co_await cs.get_sstables_for_compaction(t, _cm.get_strategy_control());
            int weight = calculate_weight(descriptor);
            cmlog.debug("Started minor compaction sstables={} sstables_reapired_at={} range={} uuid={} compaction_uuid={}",
                    descriptor.sstables, compacting_table()->get_sstables_repaired_at(),
                    compacting_table()->token_range(), uuid, _compaction_data.compaction_uuid);

            // descriptor is moved into compact_sstables() below; keep a cheap (shared_ptr) copy for the later debug log.
            auto old_sstables = descriptor.sstables;

            if (descriptor.sstables.empty() || !can_proceed() || t.is_auto_compaction_disabled_by_user()) {
                cmlog.debug("{}: sstables={} can_proceed={} auto_compaction={}", *this, descriptor.sstables.size(), can_proceed(), t.is_auto_compaction_disabled_by_user());
                co_return std::nullopt;
            }
            if (descriptor.splice) {
                // Nothing is read or written, so this isn't run as a compaction: the sstables are
                // given their new run identifier right away, and the strategy is asked again.
                // sstable_set_lock is still held, so the sstables can't be picked by anything
                // else meanwhile, and nothing else picks sstables from a set captured before.
                auto fan_in = descriptor.fan_in();
                std::exception_ptr ex;
                try {
                    co_await t.set_run_identifier(std::move(descriptor.sstables), descriptor.run_identifier);
                    cmlog.debug("Spliced {} runs of {} into run {}: sstables={}", fan_in, t, descriptor.run_identifier, old_sstables);
                    continue;
                } catch (...) {
                    ex = std::current_exception();
                }
                // A failed splice is handled like a failed compaction: waiters on compaction_done
                // are woken up, and the task retries after a backoff, without holding
                // sstable_set_lock meanwhile.
                sstable_set_units.return_all();
                automatic_scrub_exclusion.reset();
                finish_compaction(state::failed);
                if ((co_await maybe_retry(std::move(ex))) == stop_iteration::yes) {
                    co_return std::nullopt;
                }
                continue;
            }
            if (!_cm.can_register_compaction(t, weight, descriptor.fan_in())) {
                cmlog.debug("Refused compaction job ({} sstable(s)) of weight {} for {}, postponing it...",
                    descriptor.sstables.size(), weight, t);
                switch_state(state::postponed);
                _cm.postpone_compaction_for_table(&t);
                co_return std::nullopt;
            }
            auto compacting = compacting_sstable_registration(_cm, _cm.get_compaction_state(&t), descriptor.sstables);
            auto weight_r = compaction_weight_registration(&_cm, weight);
            auto on_replace = compacting.update_on_sstable_replacement();
            cmlog.debug("Accepted compaction job: task={} ({} sstable(s)) of weight {} for {}",
                fmt::ptr(this), descriptor.sstables.size(), weight, t);

            // Finished selecting and registering compacting sstables.
            // Release sstable_set_lock (snapshot+filter+registration is complete).
            // Keep read lock held during compaction execution.
            sstable_set_units.return_all();
            automatic_scrub_exclusion.reset();

            setup_new_compaction(descriptor.run_identifier);
            _compaction_state.last_regular_compaction = gc_clock::now();
            std::exception_ptr ex;

            try {
                // The scrub time will be updated by creating new sstables.
                co_await maybe_validate_component_digests(descriptor.sstables);

                compaction_result res = co_await compact_sstables(std::move(descriptor), _compaction_data, on_replace);
                cmlog.debug("Finished minor compaction old_sstables={} new_sstables={} sstables_reapired_at={} range={} uuid={} compaction_uuid={}",
                        old_sstables, res.new_sstables, compacting_table()->get_sstables_repaired_at(), compacting_table()->token_range(), uuid, _compaction_data.compaction_uuid);
                finish_compaction();
                // update_history can take a long time compared to
                // compaction, as a call issued on shard S1 can be
                // handled on shard S2. If the other shard is under
                // heavy load, we may unnecessarily block kicking off a
                // new compaction. Normally it isn't a problem, but there were
                // edge cases where the described behaviour caused
                // compaction to fail to keep up with excessive
                // flushing, leading to too many sstables on disk and
                // OOM during a read.  There is no need to wait with
                // next compaction until history is updated, so release
                // the weight earlier to remove unnecessary
                // serialization.
                weight_r.deregister();
                co_await update_history(*_compacting_table, std::move(res), _compaction_data);
                _cm.reevaluate_postponed_compactions();
                continue;
            } catch (...) {
                ex = std::current_exception();
            }

            if (auto* e = try_catch<sstables::malformed_sstable_exception>(ex); e && e->generation()) {
                auto sst_to_quarantine = sstable_to_quarantine(*e, old_sstables);
                // If no sstable is found, an attributed malformed sstable exception must have originated
                // from one of the output sstables. This is not possible today, but guard against a future change
                // making it possible. In such case, fall back to maybe_retry().
                if (sst_to_quarantine) {
                    cmlog.error("{}: failed: {}", *this, ex);

                    try {
                        co_await quarantine_sstable(sst_to_quarantine);
                        _cm._stats.errors++;
                        finish_compaction(state::failed);
                        _cm.reevaluate_postponed_compactions();
                        continue;
                    } catch (...) {
                        ex = std::current_exception();
                    }
                }
            }

            finish_compaction(state::failed);
            if ((co_await maybe_retry(std::move(ex))) == stop_iteration::yes) {
                co_return std::nullopt;
            }
        }

        co_return std::nullopt;
    }
};

void compaction_manager::submit(compaction_group_view& t) {
    if (t.is_auto_compaction_disabled_by_user()) {
        return;
    }

    auto gh = start_compaction(t);
    if (!gh) {
        return;
    }

    // OK to drop future.
    // waited via compaction_task_executor::compaction_done()
    (void)perform_compaction<regular_compaction_task_executor>({.type = "regular compaction", .internal = tasks::is_internal::yes, .reports_progress = false}, throw_if_stopping::no, tasks::make_empty_task_info(), t).then_wrapped([gh = std::move(gh)] (auto f) { f.ignore_ready_future(); });
}

bool compaction_manager::can_perform_regular_compaction(compaction_group_view& t) {
    return can_proceed(&t) && !t.is_auto_compaction_disabled_by_user();
}

future<> compaction_manager::maybe_wait_for_sstable_count_reduction(compaction_group_view& t, noncopyable_function<void()> before_wait) {
    auto schema = t.schema();
    if (!can_perform_regular_compaction(t)) {
        cmlog.trace("maybe_wait_for_sstable_count_reduction in {}: cannot perform regular compaction", t);
        co_return;
    }
    auto num_runs_for_compaction = [&, this] -> future<size_t> {
        auto cs = t.get_compaction_strategy();
        auto desc = co_await cs.get_sstables_for_compaction(t, get_strategy_control());
        if (desc.splice) {
            // A splice reduces the number of runs right away, and that of sstables not at all.
            co_return 0;
        }
        co_return std::ranges::size(desc.sstables
            | std::views::transform(std::mem_fn(&sstables::sstable::run_identifier))
            | std::ranges::to<std::unordered_set>());
    };
    const auto injected_threshold = utils::get_local_injector().inject_parameter<size_t>("set_sstable_count_reduction_threshold");
    const auto threshold = injected_threshold.value_or(size_t(std::max(schema->max_compaction_threshold(), 32)));

    auto count = co_await num_runs_for_compaction();
    if (count <= threshold) {
        cmlog.trace("No need to wait for sstable count reduction in {}: {} <= {}",
                t, count, threshold);
        co_return;
    }
    // Reduce the chances of falling into an endless wait, if compaction
    // wasn't scheduled for the table due to a problem.
    submit(t);
    before_wait();
    using namespace std::chrono_literals;
    auto start = db_clock::now();
    auto& cstate = get_compaction_state(&t);
    try {
        while (true) {
            // Counting the runs may yield, and a compaction that completes meanwhile
            // must end the wait below.
            auto done = cstate.compactions_done;
            if (!can_perform_regular_compaction(t) || co_await num_runs_for_compaction() <= threshold) {
                break;
            }
            co_await cstate.compaction_done.when([&] { return cstate.compactions_done != done; });
        }
    } catch (const broken_condition_variable&) {
        co_return;
    }
    auto end = db_clock::now();
    auto elapsed_ms = (end - start) / 1ms;
    cmlog.warn("Waited {}ms for compaction of {} to catch up on {} sstable runs",
            elapsed_ms, t, count);
}

class offstrategy_compaction_task_executor : public compaction_task_executor {
    bool& _performed;
public:
    offstrategy_compaction_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view* t, bool& performed)
        : compaction_task_executor(mgr, do_throw_if_stopping, t, compaction_type::Reshape, "Offstrategy compaction")
        , _performed(performed)
    {
        _performed = false;
    }

    bool performed() const noexcept {
        return _performed;
    }
private:
    future<> run_offstrategy_compaction(::compaction::compaction_data& cdata) {
        // Incrementally reshape the SSTables in maintenance set. The output of each reshape
        // round is merged into the main set. The common case is that off-strategy input
        // is mostly disjoint, e.g. repair-based node ops, then all the input will be
        // reshaped in a single round. The incremental approach allows us to be space
        // efficient (avoiding a 100% overhead) as we will incrementally replace input
        // SSTables from maintenance set by output ones into main set.

        compaction_group_view& t = *_compacting_table;

        // Filter out sstables that require view building, to avoid a race between off-strategy
        // and view building. Refs: #11882
        auto get_reshape_candidates = [&t] () -> future<std::vector<sstables::shared_sstable>> {
            auto maintenance_set = co_await t.maintenance_sstable_set();
            co_return *maintenance_set->all()
                | std::views::filter([](const sstables::shared_sstable &sst) {
                        return !sst->requires_view_building();
                })
                | std::ranges::to<std::vector>();
        };

        auto get_next_job = [&] () -> future<std::optional<compaction_descriptor>> {
            auto candidates = co_await get_reshape_candidates();
            if (candidates.empty()) {
                co_return std::nullopt;
            }
            // all sstables added to maintenance set share the same underlying storage.
            auto& storage = candidates.front()->get_storage();
            reshape_config cfg = co_await make_reshape_config(storage, reshape_mode::strict);
            auto desc = t.get_compaction_strategy().get_reshaping_job(co_await get_reshape_candidates(), t.schema(), cfg);
            co_return desc.sstables.size() ? std::make_optional(std::move(desc)) : std::nullopt;
        };

        std::exception_ptr err;
        while (auto desc = co_await get_next_job()) {
            auto compacting = compacting_sstable_registration(_cm, _cm.get_compaction_state(&t), desc->sstables);
            auto on_replace = compacting.update_on_sstable_replacement();

            try {
                setup_new_compaction();
                compaction_result res = co_await compact_sstables(std::move(*desc), _compaction_data, on_replace,
                                                                          compaction_manager::can_purge_tombstones::no,
                                                                          sstables::offstrategy::yes);
                co_await update_history(*_compacting_table, std::move(res), _compaction_data);
            } catch (compaction_stopped_exception&) {
                // If off-strategy compaction stopped on user request, let's not discard the partial work.
                // Therefore, both un-reshaped and reshaped data will be integrated into main set, allowing
                // regular compaction to continue from where off-strategy left off.
                err = std::current_exception();
                break;
            }
            _performed = true;
        }

        // There might be some remaining sstables in maintenance set that didn't require reshape, or the
        // user has aborted off-strategy. So we can only integrate them into the main set, such that
        // they become candidates for regular compaction. We cannot hold them forever in maintenance set,
        // as that causes read and space amplification issues.
        if (auto sstables = co_await get_reshape_candidates(); sstables.size()) {
            auto completion_desc = compaction_completion_desc{
                .old_sstables = sstables, // removes from maintenance set.
                .new_sstables = sstables, // adds into main set.
            };
            co_await _cm.on_compaction_completion(t, std::move(completion_desc), sstables::offstrategy::yes);
        }

        if (err) {
            co_await coroutine::return_exception_ptr(std::move(err));
        }
    }

    future<size_t> maintenance_set_size() const {
        auto maintenance_set = co_await _compacting_table->maintenance_sstable_set();
        co_return maintenance_set->size();
    }
protected:
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        for (;;) {
            if (!can_proceed()) {
                co_return std::nullopt;
            }
            switch_state(state::pending);
            auto units = co_await acquire_semaphore(_cm._off_strategy_sem);
            if (!can_proceed()) {
                co_return std::nullopt;
            }
            setup_new_compaction();

            std::exception_ptr ex;
            try {
                compaction_group_view& t = *_compacting_table;
                auto size = co_await maintenance_set_size();
                if (!size) {
                    cmlog.debug("Skipping off-strategy compaction for {}, No candidates were found", t);
                    finish_compaction();
                    co_return std::nullopt;
                }
                cmlog.info("Starting off-strategy compaction for {}, {} candidates were found", t, size);
                co_await run_offstrategy_compaction(_compaction_data);
                finish_compaction();
                cmlog.info("Done with off-strategy compaction for {}", t);
                co_return std::nullopt;
            } catch (...) {
                ex = std::current_exception();
            }

            finish_compaction(state::failed);
            if ((co_await maybe_retry(std::move(ex))) == stop_iteration::yes) {
                co_return std::nullopt;
            }
        }

        co_return std::nullopt;
    }
};

future<bool> compaction_manager::perform_offstrategy(compaction_group_view& t, tasks::task_info info) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return false;
    }

    bool performed;
    co_await perform_compaction<offstrategy_compaction_task_executor>({.type = offstrategy_compaction_task_type}, throw_if_stopping::no, info, &t, performed);
    co_return performed;
}

class rewrite_sstables_compaction_task_executor : public sstables_task_executor {
    compaction_type_options _options;
    owned_ranges_ptr _owned_ranges_ptr;
    compacting_sstable_registration _compacting;
    compaction_manager::can_purge_tombstones _can_purge;

public:
    rewrite_sstables_compaction_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view* t, compaction_type_options options, owned_ranges_ptr owned_ranges_ptr,
                                     std::vector<sstables::shared_sstable> sstables, compacting_sstable_registration compacting,
                                     compaction_manager::can_purge_tombstones can_purge)
        : sstables_task_executor(mgr, do_throw_if_stopping, t, options.type(), sstring(to_string(options.type())), std::move(sstables))
        , _options(std::move(options))
        , _owned_ranges_ptr(std::move(owned_ranges_ptr))
        , _compacting(std::move(compacting))
        , _can_purge(can_purge)
    {}

protected:
    virtual void release() noexcept override {
        _compacting.release_all();
        _owned_ranges_ptr = nullptr;
        sstables_task_executor::release();
    }

    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        compaction_stats stats{};

        switch_state(state::pending);
        auto maintenance_permit = co_await acquire_semaphore(_cm._maintenance_ops_sem);

        while (!_sstables.empty() && can_proceed()) {
            auto sst = consume_sstable();
            auto res = co_await rewrite_sstable(std::move(sst));
            _cm._validation_errors += res.stats.validation_errors;
            stats += res.stats;
        }

        co_return stats;
    }

    static compaction_descriptor
    make_descriptor(const sstables::shared_sstable& sst, const compaction_type_options& opt, owned_ranges_ptr owned_ranges = {}) {
        auto sstable_level = sst->get_sstable_level();
        auto run_identifier = sst->run_identifier();
        return compaction_descriptor({ sst },
            sstable_level, compaction_descriptor::default_max_sstable_bytes, run_identifier, opt, owned_ranges);
    }

    virtual compaction_descriptor make_descriptor(const sstables::shared_sstable& sst) const {
        return make_descriptor(sst, _options, _owned_ranges_ptr);
    }

    virtual future<compaction_result> rewrite_sstable(const sstables::shared_sstable sst) {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        for (;;) {
            switch_state(state::active);

            auto descriptor = make_descriptor(sst);

            // Releases reference to cleaned sstable such that respective used disk space can be freed.
            auto on_replace = _compacting.update_on_sstable_replacement();

            setup_new_compaction(descriptor.run_identifier);

            std::exception_ptr ex;
            try {
                compaction_result res = co_await compact_sstables_and_update_history(std::move(descriptor), _compaction_data, on_replace, _can_purge);
                finish_compaction();
                _cm.reevaluate_postponed_compactions();
                co_return res;  // done with current sstable
            } catch (...) {
                ex = std::current_exception();
            }

            finish_compaction(state::failed);
            // retry current sstable or rethrows exception
            if ((co_await maybe_retry(std::move(ex), true)) == stop_iteration::yes) {
                co_return compaction_result{};
            }
        }
    }
};

class automatic_scrub_task_executor final : public compaction_task_executor {
    std::unordered_set<sstables::generation_type> _excluded_sstables;
public:
    automatic_scrub_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view& t)
        : compaction_task_executor(mgr, do_throw_if_stopping, &t, compaction_type::Scrub, "Automatic scrub")
    {}
private:
    // Return an sstable eligible for compaction, if there is one.
    future<std::optional<sstables::shared_sstable>> select_sstable(compaction_group_view& t) {
        auto main_set = co_await t.main_sstable_set();

        auto filter = [this, &t] (const sstables::shared_sstable& sst) {
            return _cm.eligible_for_compaction(sst) && !_compaction_state.requires_cleanup(sst)
                    && compaction_manager::should_be_automatically_scrubbed(t, sst) && !_excluded_sstables.contains(sst->generation());
        };

        std::optional<sstables::shared_sstable> res;
        auto do_select = [&res, &filter] (const sstables::shared_sstable& sst) -> future<stop_iteration> {
            if (filter(sst)) {
                res = sst;
                co_return stop_iteration::yes;
            }
            co_return stop_iteration::no;
        };

        co_await main_set->for_each_sstable_gently_until(do_select);
        co_return res;
    }

    static bool is_missing_component_digest(const sstables::shared_sstable& sst) {
        auto metadata = sst->get_scylla_metadata();
        if (!sst->has_scylla_component() || !metadata) {
            return true;
        }

        auto digests = metadata->get_components_digests();

        if (!digests) [[unlikely]] {
            return true;
        }

        for (const auto& [type, _] : sst->all_components()) {
            switch (type) {
            case sstables::component_type::Unknown:
            case sstables::component_type::CRC:
            case sstables::component_type::Digest:
                break;
            case sstables::component_type::Scylla:
                if (!metadata->digest) [[unlikely]] {
                    return true;
                }
                break;
            default:
                if (!digests->map.contains(type)) [[unlikely]] {
                    return true;
                }
            }
        }

        return false;
    }

    static compaction_type_options make_validate_options() {
        return compaction_type_options::make_scrub(
            compaction_type_options::scrub::mode::validate,
            compaction_type_options::scrub::quarantine_invalid_sstables::yes,
            compaction_type_options::scrub::drop_unfixable_sstables::no,
            compaction_type_options::scrub::update_scrub_time::yes,
            compaction_type_options::scrub::is_automatic_scrub::yes
        );
    }

    static compaction_type_options make_abort_options() {
        return compaction_type_options::make_scrub(
            compaction_type_options::scrub::mode::abort,
            compaction_type_options::scrub::quarantine_invalid_sstables::yes,
            compaction_type_options::scrub::drop_unfixable_sstables::no,
            compaction_type_options::scrub::update_scrub_time::yes,
            compaction_type_options::scrub::is_automatic_scrub::yes
        );
    }

    compaction_descriptor make_descriptor(sstables::shared_sstable sst) {
        auto options = is_missing_component_digest(sst) ? make_abort_options() : make_validate_options();
        return compaction_descriptor(
            {sst},
            sst->get_sstable_level(),
            compaction_descriptor::default_max_sstable_bytes,
            sst->run_identifier(),
            std::move(options),
            owned_ranges_ptr{}
        );
    }

    future<compaction_result> do_scrub_validate(compaction_descriptor desc, compacting_sstable_registration registration) {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        auto sst = desc.sstables.front();
        try {
            auto on_replace = registration.update_on_sstable_replacement();
            auto res = co_await compact_sstables(std::move(desc), _compaction_data, on_replace, compaction_manager::can_purge_tombstones::no);
            if (sst->is_quarantined()) {
                log_automatic_sstable_quarantine(description(), _compaction_data.compaction_uuid, sst, *_compacting_table);
            }
            co_return res;
        } catch (compaction_stopped_exception&) {
            throw;
        } catch (...) {
            cmlog.error("Scrubbing in validate mode {} failed due to {:t}, continuing.", sst->get_filename(), std::current_exception());
            throw;
        }
    }

    future<compaction_result> do_scrub_abort(compaction_descriptor desc, compacting_sstable_registration registration) {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        auto sst = desc.sstables.front();
        auto on_replace = registration.update_on_sstable_replacement();
        auto result = initialize_compaction_result(desc);

        std::exception_ptr ex;
        bool valid_component_digests = true;

        try {
            // A no-op for the sstables which have no component digests to begin with.
            co_await sst->validate_digests(sstables::sstable::skip_data_digest::yes, _compaction_data.abort);
        } catch (const sstables::malformed_sstable_exception& e) {
            cmlog.warn("Automatic scrub in abort mode found sstable {} invalid due to: {}", sst, e);
            valid_component_digests = false;
        } catch (const abort_requested_exception&) {
            ex = std::make_exception_ptr(make_compaction_stopped_exception());
        } catch (...) {
            ex = std::current_exception();
        }

        try {
            if (!ex && valid_component_digests) {
                compaction_result res = co_await compact_sstables(std::move(desc), _compaction_data, on_replace, compaction_manager::can_purge_tombstones::no);
                _cm.reevaluate_postponed_compactions();
                co_return res;
            }
        } catch (scrub_compaction_aborted_exception& e) {
            cmlog.warn("Automatic scrub in abort mode found sstable {} invalid due to: {}", sst, e);
        } catch (...) {
            ex = std::current_exception();
        }

        if (!ex) {
            // Scrub found an error and aborted due to that, or non-Data
            // component digests did not match.
            result.stats.validation_errors++;

            try {
                co_await sst->change_state(sstables::sstable_state::quarantine);
                log_automatic_sstable_quarantine(description(), _compaction_data.compaction_uuid, sst, *_compacting_table);
                co_return finalize_compaction_result(std::move(result));
            } catch (const storage_io_error&) {
                throw;
            } catch (...) {
                cmlog.error("Failed to quarantine {} due to: {}", sst, std::current_exception());
                auto s = _compacting_table->schema();
                ex = std::make_exception_ptr(compaction_aborted_exception(s->ks_name(), s->cf_name(),
                        fmt::format("failed to quarantine invalid sstable {}", sst)));
            }
        }

        std::rethrow_exception(std::move(ex));
    }

    future<compaction_result> validate_sstable(compaction_descriptor desc, compacting_sstable_registration registration) {
        auto options = desc.options.as<compaction_type_options::scrub>();
        switch (options.operation_mode) {
        case compaction_type_options::scrub::mode::validate:
            return do_scrub_validate(std::move(desc), std::move(registration));
        case compaction_type_options::scrub::mode::abort:
            return do_scrub_abort(std::move(desc), std::move(registration));
        default:
            on_internal_error(cmlog, fmt::format("Unsupported scrub mode for automatic scrub: {}", options.operation_mode));
        }
    }
public:
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        co_await coroutine::switch_to(_cm.maintenance_sg());
        compaction_group_view& t = *_compacting_table;

        // Whatever the reason for exiting, if compaction is disabled for the view,
        // leave it to the reenabler to reschedule the automatic scrub.
        auto mark_blocked = defer([this] () noexcept {
            if (_compaction_state.compaction_disabled()) {
                _compaction_state.automatic_scrub_blocked = true;
            }
        });

        for (;;) {
            if (!can_proceed()) {
                co_return std::nullopt;
            }
            switch_state(state::pending);

            auto maintenance_permit = co_await acquire_semaphore(_cm._maintenance_ops_sem);

            auto auto_scrub_permit = co_await acquire_semaphore(_compaction_state.automatic_compaction_sem);

            auto lock_holder = co_await _compaction_state.lock.hold_read_lock();
            if (!can_proceed()) {
                co_return std::nullopt;
            }

            auto sstable_set_units = co_await get_units(_compaction_state.sstable_set_lock, 1);
            if (!can_proceed()) {
                co_return std::nullopt;
            }

            auto selected = co_await select_sstable(t);

            if (!selected) {
                co_return std::nullopt;
            }
            auto sst = *selected;

            cmlog.debug("Started automatic scrub compaction sstable={} compaction_uuid={}", sst, _compaction_data.compaction_uuid);

            if (!can_proceed()) {
                co_return std::nullopt;
            }

            // The sstable will not be picked again this automatic scrub cycle.
            // This ensures, that even if scrub compactions fail, this task finishes.
            _excluded_sstables.emplace(sst->generation());

            auto descriptor = make_descriptor(sst);

            // No compaction weight registration, automatic scrub needs to be allowed even if there is a concurrent
            // regular compaction with more sstables.
            auto registration = compacting_sstable_registration(_cm, _compaction_state, descriptor.sstables);
            cmlog.debug("Accepted automatic scrub job: task={} ({} sstable(s)) for {}",
                fmt::ptr(this), descriptor.sstables.size(), t);

            sstable_set_units.return_all();
            if (descriptor.options.as<compaction_type_options::scrub>().operation_mode == compaction_type_options::scrub::mode::validate) {
                maintenance_permit.return_all();
            }

            setup_new_compaction(descriptor.run_identifier);
            std::exception_ptr ex;

            try {
                co_await utils::get_local_injector().inject("automatic_scrub_compaction", [] (auto& handler) -> future<> {
                    const auto& what = handler.get("what");
                    if (what == "throw") {
                        throw std::runtime_error{"automatic_scrub_compaction error injection"};
                    } else if (what == "pause") {
                        co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes{5});
                    }
                }, false);

                compaction_result res = co_await validate_sstable(std::move(descriptor), std::move(registration));
                _cm._validation_errors += res.stats.validation_errors;
                // The newly created sstable should not be selected by the executor, even if it would be eligible.
                for (const auto& new_sst : res.new_sstables) {
                    _excluded_sstables.emplace(new_sst->generation());
                }
                cmlog.debug("Finished automatic scrub compaction old_sstable={} new_sstable={} compaction_uuid={}",
                    sst, res.new_sstables, _compaction_data.compaction_uuid);
                finish_compaction();
                maintenance_permit.return_all();
                auto_scrub_permit.return_all();
                co_await update_history(*_compacting_table, std::move(res), _compaction_data);
            } catch (...) {
                ex = std::current_exception();
            }

            utils::get_local_injector().enter("automatic_scrub_compaction_done");

            if (!ex) {
                continue;
            }

            finish_compaction(state::failed);
            auto_scrub_permit.return_all();
            maintenance_permit.return_all();
            if (utils::get_local_injector().enter("automatic_scrub_retry_immediately")) {
                continue;
            }
            if ((co_await maybe_retry(std::move(ex))) == stop_iteration::yes) {
                co_return std::nullopt;
            }
        }

        co_return std::nullopt;
    }
};

// Rewrites, one at a time, the sstables which were split off larger sstables
// without rewriting them, and which would shrink much by a rewrite (see
// compaction_manager::should_rewrite_split_sstable()). It has a lower priority
// than other maintenance operations: it starts on an sstable only when no other
// maintenance operation runs or waits. The rewrite keeps the run identifier.
class split_sstable_rewrite_task_executor final : public compaction_task_executor {
    std::unordered_set<sstables::generation_type> _excluded_sstables;
public:
    split_sstable_rewrite_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view& t)
        : compaction_task_executor(mgr, do_throw_if_stopping, &t, compaction_type::Upgrade, "Rewrite of split sstables")
    {}

    // Otherwise, a rewrite which found the maintenance semaphore taken would
    // immediately rerun, and spin until it's released.
    virtual bool wakes_split_sstable_rewrite() const noexcept override { return false; }
private:
    future<std::optional<sstables::shared_sstable>> select_sstable() {
        auto main_set = co_await _compacting_table->main_sstable_set();
        std::optional<sstables::shared_sstable> res;
        co_await main_set->for_each_sstable_gently_until([&] (const sstables::shared_sstable& sst) -> future<stop_iteration> {
            if (_cm.eligible_for_compaction(sst) && !_compaction_state.requires_cleanup(sst)
                    && !_excluded_sstables.contains(sst->generation()) && compaction_manager::should_rewrite_split_sstable(sst)) {
                res = sst;
                co_return stop_iteration::yes;
            }
            co_return stop_iteration::no;
        });
        co_return res;
    }

    // Takes the maintenance semaphore if no other maintenance operation holds it or
    // waits for it. Otherwise, the table is left queued, to be reconsidered when a
    // compaction task completes.
    std::optional<semaphore_units<named_semaphore_exception_factory>> try_acquire_maintenance_permit_with_low_priority() {
        auto& sem = _cm._maintenance_ops_sem;
        std::optional<semaphore_units<named_semaphore_exception_factory>> units;
        if (!sem.waiters()) {
            units = try_get_units(sem, 1);
        }
        if (!units) {
            _cm._awaiting_split_sstable_rewrite.insert(_compacting_table);
        }
        return units;
    }
public:
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        // If compaction is disabled for the view, leave it to the reenabler to
        // reschedule the rewrite.
        auto mark_blocked = defer([this] () noexcept {
            if (_compaction_state.compaction_disabled()) {
                _compaction_state.split_sstable_rewrite_blocked = true;
            }
        });

        for (;;) {
            if (!can_proceed()) {
                co_return std::nullopt;
            }
            switch_state(state::pending);
            auto maintenance_permit = try_acquire_maintenance_permit_with_low_priority();
            if (!maintenance_permit) {
                co_return std::nullopt;
            }
            auto lock_holder = co_await _compaction_state.lock.hold_read_lock();
            if (!can_proceed()) {
                co_return std::nullopt;
            }
            auto sstable_set_units = co_await get_units(_compaction_state.sstable_set_lock, 1);
            if (!can_proceed()) {
                co_return std::nullopt;
            }

            auto selected = co_await select_sstable();
            if (!selected) {
                co_return std::nullopt;
            }
            auto sst = std::move(*selected);
            // Not picked again by this task, even if the rewrite fails.
            _excluded_sstables.emplace(sst->generation());

            compaction_descriptor descriptor({sst}, sst->get_sstable_level(), compaction_descriptor::default_max_sstable_bytes,
                    sst->run_identifier(), compaction_type_options::make_upgrade(), owned_ranges_ptr{});
            // Like automatic scrub, no weight registration: the rewrite doesn't
            // compete with regular compaction for the sstable.
            auto registration = compacting_sstable_registration(_cm, _compaction_state, descriptor.sstables);
            sstable_set_units.return_all();

            setup_new_compaction(descriptor.run_identifier);
            cmlog.info("Rewriting split sstable {}, which shares much of the components of the sstable it was split off", sst->get_filename());
            std::exception_ptr ex;
            try {
                auto on_replace = registration.update_on_sstable_replacement();
                compaction_result res = co_await compact_sstables(std::move(descriptor), _compaction_data, on_replace);
                for (const auto& new_sst : res.new_sstables) {
                    _excluded_sstables.emplace(new_sst->generation());
                }
                finish_compaction();
                maintenance_permit->return_all();
                co_await update_history(*_compacting_table, std::move(res), _compaction_data);
                _cm.reevaluate_postponed_compactions();
                continue;
            } catch (...) {
                ex = std::current_exception();
            }

            finish_compaction(state::failed);
            maintenance_permit->return_all();
            if ((co_await maybe_retry(std::move(ex))) == stop_iteration::yes) {
                co_return std::nullopt;
            }
        }
    }
};

class rewrite_sstables_component_compaction_task_executor final : public rewrite_sstables_compaction_task_executor {
    std::unordered_map<sstables::shared_sstable, sstables::shared_sstable>& _rewritten_sstables;
public:
    rewrite_sstables_component_compaction_task_executor(compaction_manager& mgr,
                                       throw_if_stopping do_throw_if_stopping,
                                       compaction_group_view* t,
                                       compaction_type_options options,
                                       std::vector<sstables::shared_sstable> sstables,
                                       compacting_sstable_registration compacting,
                                       std::unordered_map<sstables::shared_sstable, sstables::shared_sstable>& rewritten_sstables)
            : rewrite_sstables_compaction_task_executor(mgr, do_throw_if_stopping, t, options, {},
                std::move(sstables), std::move(compacting), compaction_manager::can_purge_tombstones::no),
            _rewritten_sstables(rewritten_sstables)
    {}
protected:
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        compaction_stats stats{};

        switch_state(state::pending);
        auto maintenance_permit = co_await acquire_semaphore(_cm._maintenance_ops_sem);

        while (!_sstables.empty()) {
            auto sst = consume_sstable();
            auto it = _rewritten_sstables.emplace(sst, sstables::shared_sstable{}).first;
            auto res = co_await rewrite_sstable(std::move(sst));
            _cm._validation_errors += res.stats.validation_errors;
            stats += res.stats;
            it->second = std::move(res.new_sstables.front());
        }

        co_return stats;
    }
};

// Splits `sst` without rewriting it (see sstable::split_in_place()), into sstables
// which don't need to be split according to `opt`. Returns nothing if the sstable
// can't be split in place (see sstable::can_split_in_place()), so the caller
// rewrites it. The result's new_sstables are the children.
static future<std::optional<compaction_result>>
try_split_in_place(const sstables::shared_sstable& sst, compaction_group_view& t, const compaction_type_options::split& opt, abort_source& as) {
    if (!sst->can_split_in_place()) {
        co_return std::nullopt;
    }
    auto started_at = db_clock::now();
    // A failure here would fail a rewrite too (I/O errors, a damaged sstable), or is a
    // bug, which a rewrite would hide. So it isn't retried by rewriting.
    auto children = co_await sst->split_in_place(
            [&t, &sst] (sstables::shared_sstable) { return t.make_sstable(sst->state(), sst->get_version()); },
            [&t] (dht::token token) { return t.get_token_range_after_split(token); },
            t.make_compaction_reader_permit(),
            as);
    if (children.empty()) {
        co_return std::nullopt;
    }
    for (const auto& child : children) {
        if (opt.classifier(child->get_first_decorated_key().token()) != opt.classifier(child->get_last_decorated_key().token())) {
            for (const auto& c : children) {
                c->mark_for_deletion();
            }
            on_internal_error(cmlog, fmt::format("Splitting {} in place produced {} with partitions of more than one group",
                    sst->get_filename(), child->get_filename()));
        }
    }
    cmlog.info("Split {} in place into {}", sst->get_filename(),
            fmt::join(children | std::views::transform([] (const auto& c) { return c->get_filename(); }), ", "));
    // Record the split in compaction history like a split compaction, so it can be seen
    // in nodetool compactionhistory.
    auto basic_info = [] (const sstables::shared_sstable& s) {
        return sstables::basic_info{.generation = s->generation(), .origin = s->get_origin(), .size = s->bytes_on_disk()};
    };
    compaction_result res {
        .shard_id = this_shard_id(),
        .type = compaction_type::Split,
        .sstables_in = {basic_info(sst)},
        .sstables_out = children | std::views::transform(basic_info) | std::ranges::to<std::vector>(),
        .stats {
            .started_at = started_at,
            .ended_at = db_clock::now(),
            .start_size = sst->bytes_on_disk(),
        },
    };
    for (const auto& child : children) {
        res.stats.end_size += child->bytes_on_disk();
    }
    res.new_sstables = std::move(children);
    co_return res;
}

class split_compaction_task_executor final : public rewrite_sstables_compaction_task_executor {
    compaction_type_options::split _opt;
public:
    split_compaction_task_executor(compaction_manager& mgr,
                                       throw_if_stopping do_throw_if_stopping,
                                       compaction_group_view* t,
                                       compaction_type_options options,
                                       owned_ranges_ptr owned_ranges,
                                       std::vector<sstables::shared_sstable> sstables,
                                       compacting_sstable_registration compacting)
            : rewrite_sstables_compaction_task_executor(mgr, do_throw_if_stopping, t, options, std::move(owned_ranges),
                std::move(sstables), std::move(compacting), compaction_manager::can_purge_tombstones::yes)
            , _opt(options.as<compaction_type_options::split>())
    {
        if (utils::get_local_injector().is_enabled("split_sstable_rewrite")) {
            _do_throw_if_stopping = throw_if_stopping::yes;
        }
    }

    static bool sstable_needs_split(const sstables::shared_sstable& sst, const compaction_type_options::split& opt) {
        return opt.classifier(sst->get_first_decorated_key().token()) != opt.classifier(sst->get_last_decorated_key().token());
    }

    static compaction_descriptor
    make_descriptor(const sstables::shared_sstable& sst, const compaction_type_options::split& split_opt) {
        auto opt = compaction_type_options::make_split(split_opt.classifier);
        return rewrite_sstables_compaction_task_executor::make_descriptor(sst, std::move(opt));
    }
private:
    bool sstable_needs_split(const sstables::shared_sstable& sst) const {
        return sstable_needs_split(sst, _opt);
    }
protected:
    compaction_descriptor make_descriptor(const sstables::shared_sstable& sst) const override {
        return make_descriptor(sst, _opt);
    }

    future<compaction_result> do_rewrite_sstable(const sstables::shared_sstable sst) {
        if (sstable_needs_split(sst)) {
            if (!sst->can_split_in_place()) {
                co_return co_await rewrite_sstables_compaction_task_executor::rewrite_sstable(std::move(sst));
            }
            co_await coroutine::switch_to(_cm.maintenance_sg());
            // Retried like a rewrite (see rewrite_sstable()).
            for (;;) {
                setup_new_compaction(sst->run_identifier());
                std::exception_ptr ex;
                try {
                    std::optional<compaction_result> res;
                    try {
                        res = co_await try_split_in_place(sst, *_compacting_table, _opt, _compaction_data.abort);
                    } catch (const abort_requested_exception&) {
                        throw make_compaction_stopped_exception();
                    }
                    if (!res) {
                        // Nothing to split; can't happen, since the sstable needs a split.
                        on_internal_error(cmlog, fmt::format("Splitting {} in place produced nothing", sst->get_filename()));
                    }
                    // Like the bypass below.
                    compaction_completion_desc desc { .old_sstables = {sst}, .new_sstables = res->new_sstables };
                    {
                        auto& cs = _cm.get_compaction_state(_compacting_table);
                        auto units = co_await get_units(cs.sstable_set_lock, 1);
                        co_await _compacting_table->on_compaction_completion(std::move(desc), sstables::offstrategy::no);
                    }
                    co_await _cm.update_history(*_compacting_table, compaction_result(*res), _compaction_data);
                    finish_compaction();
                    co_return std::move(*res);
                } catch (...) {
                    ex = std::current_exception();
                }
                finish_compaction(state::failed);
                if ((co_await maybe_retry(std::move(ex), true)) == stop_iteration::yes) {
                    co_return compaction_result{};
                }
            }
        }
        // SSTable that doesn't require split can bypass compaction and the table will be able to place
        // it into the correct compaction group. Similar approach is done in off-strategy compaction for
        // sstables that don't require reshape and are ready to be moved across sets.
        co_await utils::get_local_injector().inject("split_bypass_before_completion",
                [this, &sst] (auto& handler) -> future<> {
            bool aborted = false;
            cmlog.info("split_bypass_before_completion: parked sst={}", sst->get_filename());
            try {
                co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes(5),
                        &_compaction_data.abort);
            } catch (const abort_requested_exception&) {
                aborted = true;
            }
            if (aborted) {
                cmlog.info("split_bypass_before_completion: aborted due to stop_compaction sst={}", sst->get_filename());
            } else {
                cmlog.info("split_bypass_before_completion: released sst={}", sst->get_filename());
            }
        }, false);
        compaction_completion_desc desc { .old_sstables = {sst}, .new_sstables = {sst} };
        // Must hold sstable_set_lock while calling on_compaction_completion, because it
        // mutates the sstable set (moves sstables between compaction groups). Otherwise
        // a concurrent regular compaction's snapshot+filter+registration (which IS
        // protected by this lock) can capture sstables that are about to be moved out
        // from under it — causing "Unable to remove input SSTable" on completion.
        auto& cs = _cm.get_compaction_state(_compacting_table);
        auto units = co_await get_units(cs.sstable_set_lock, 1);
        co_await _compacting_table->on_compaction_completion(std::move(desc), sstables::offstrategy::no);
        // It's fine to return empty results (zeroed stats) as compaction was bypassed.
        co_return compaction_result{};
    }

    future<compaction_result> rewrite_sstable(const sstables::shared_sstable sst) override {
        co_await utils::get_local_injector().inject("split_sstable_rewrite", [this] (auto& handler) -> future<> {
            cmlog.info("split_sstable_rewrite: waiting");
            while (!handler.poll_for_message() && !_compaction_data.is_stop_requested()) {
                co_await sleep(std::chrono::milliseconds(5));
            }
            cmlog.info("split_sstable_rewrite: released");
            if (_compaction_data.is_stop_requested()) {
                throw make_compaction_stopped_exception();
            }
        }, false);
        if (utils::get_local_injector().is_enabled("split_sstable_force_stop_exception")) {
            throw make_compaction_stopped_exception();
        }

        co_return co_await do_rewrite_sstable(std::move(sst));
    }
};

template<typename TaskType, typename... Args>
requires std::derived_from<TaskType, compaction_task_executor>
future<compaction_manager::compaction_stats_opt> compaction_manager::perform_task_on_all_files(task_params params, sstring reason, tasks::task_info info, compaction_group_view& t, compaction_type_options options, owned_ranges_ptr owned_ranges_ptr,
                                                                                               get_candidates_func get_func, throw_if_stopping do_throw_if_stopping, Args... args) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return std::nullopt;
    }

    // since we might potentially have ongoing compactions, and we
    // must ensure that all sstables created before we run are included
    // in the re-write, we need to barrier out any previously running
    // compaction.
    std::vector<sstables::shared_sstable> sstables;
    compacting_sstable_registration compacting(*this, get_compaction_state(&t));
    co_await run_with_compaction_disabled(t, [&sstables, &compacting, get_func = std::move(get_func)] () -> future<> {
        // Getting sstables and registering them as compacting must be atomic, to avoid a race condition where
        // regular compaction runs in between and picks the same files.
        sstables = co_await get_func();
        compacting.register_compacting(sstables);

        // sort sstables by size in descending order, such that the smallest files will be rewritten first
        // (as sstable to be rewritten is popped off from the back of container), so rewrite will have higher
        // chance to succeed when the biggest files are reached.
        std::sort(sstables.begin(), sstables.end(), [](sstables::shared_sstable& a, sstables::shared_sstable& b) {
            return a->data_size() > b->data_size();
        });
    }, std::move(reason));
    if (sstables.empty()) {
        co_return std::nullopt;
    }
    co_return co_await perform_compaction<TaskType>(std::move(params), do_throw_if_stopping, info, &t, std::move(options), std::move(owned_ranges_ptr), std::move(sstables), std::move(compacting), std::forward<Args>(args)...);
}

future<compaction_manager::compaction_stats_opt>
compaction_manager::rewrite_sstables(compaction_group_view& t, compaction_type_options options, owned_ranges_ptr owned_ranges_ptr,
                                     get_candidates_func get_func, tasks::task_info info, can_purge_tombstones can_purge,
                                     sstring options_desc) {
    return perform_task_on_all_files<rewrite_sstables_compaction_task_executor>({.type = "sstables compaction", .entity = std::move(options_desc)}, "rewrite", info, t, std::move(options), std::move(owned_ranges_ptr), std::move(get_func), throw_if_stopping::no, can_purge);
}

future<compaction_manager::compaction_stats_opt>
compaction_manager::rewrite_sstables_component(compaction_group_view& t,
                                     std::function<bool(const sstables::shared_sstable&)> filter,
                                     compaction_type_options options,
                                     std::unordered_map<sstables::shared_sstable, sstables::shared_sstable>& rewritten_sstables,
                                     tasks::task_info info) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return std::nullopt;
    }

    // Skip the stop on views with no candidate; filters must be side-effect free as they run twice.
    if (!co_await t.has_sstable(filter)) {
        co_return std::nullopt;
    }

    // Capture candidates from view `t` and register them as compacting while
    // compaction is disabled on `t`, so that:
    //   1) every captured sstable belongs to `t`'s compaction group (no
    //      cross-CG routing mismatch), and
    //   2) no other operation can move them to a different CG or pick them up
    //      for a different compaction while the rewrite is in flight.
    std::vector<sstables::shared_sstable> sstables;
    compacting_sstable_registration compacting(*this, get_compaction_state(&t));
    co_await run_with_compaction_disabled(t, [&t, &sstables, &compacting, &filter] () -> future<> {
        auto candidates = co_await t.all_sstables();
        for (auto& sst : candidates) {
            if (filter(sst)) {
                sstables.push_back(sst);
            }
        }
        compacting.register_compacting(sstables);
    }, "component_rewrite");

    if (sstables.empty()) {
        co_return std::nullopt;
    }

    co_return co_await perform_compaction<rewrite_sstables_component_compaction_task_executor>({.type = "sstables compaction", .entity = "component_rewrite"}, throw_if_stopping::no, info, &t,
        std::move(options), std::move(sstables), std::move(compacting), rewritten_sstables);
}

class validate_sstables_compaction_task_executor : public sstables_task_executor {
    compaction_manager::quarantine_invalid_sstables _quarantine_sstables;
public:
    validate_sstables_compaction_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping,
            compaction_group_view* t, std::vector<sstables::shared_sstable> sstables,
            compaction_manager::quarantine_invalid_sstables quarantine_sstables)
        : sstables_task_executor(mgr, do_throw_if_stopping, t, compaction_type::Scrub, "Scrub compaction in validate mode", std::move(sstables))
        , _quarantine_sstables(quarantine_sstables)
    {}

protected:
    virtual future<compaction_manager::compaction_stats_opt> do_run() override {
        compaction_stats stats{};

        while (!_sstables.empty() && can_proceed()) {
            auto sst = consume_sstable();
            auto res = co_await validate_sstable(std::move(sst));
            _cm._validation_errors += res.stats.validation_errors;
            stats += res.stats;
        }

        co_return stats;
    }

private:
    future<compaction_result> validate_sstable(const sstables::shared_sstable& sst) {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        setup_new_compaction();
        std::exception_ptr ex;
        try {
            auto desc = compaction_descriptor(
                    { sst },
                    sst->get_sstable_level(),
                    compaction_descriptor::default_max_sstable_bytes,
                    sst->run_identifier(),
                    compaction_type_options::make_scrub(compaction_type_options::scrub::mode::validate, _quarantine_sstables));
            desc.gc_state = _compacting_table->get_tombstone_gc_state();
            auto res = co_await ::compaction::compact_sstables(std::move(desc), _compaction_data, *_compacting_table, _progress_monitor);
            co_await update_history(*_compacting_table, compaction_result(res), _compaction_data);
            co_return res;
        } catch (compaction_stopped_exception&) {
            // ignore, will be handled by can_proceed()
        } catch (storage_io_error& e) {
            cmlog.error("{}: failed due to storage io error: {}: stopping", *this, e.what());
            _cm._stats.errors++;
            _cm.do_stop();
            throw;
        } catch (...) {
            // We are validating potentially corrupt sstables, errors are
            // expected, just continue with the other sstables when seeing
            // one.
            _cm._stats.errors++;
            cmlog.error("Scrubbing in validate mode {} failed due to {:t}, continuing.", sst->get_filename(), std::current_exception());
        }

        co_return compaction_result{};
    }
};

future<stop_iteration> compaction_group_view::for_each_sstable_until(std::function<stop_iteration(const sstables::shared_sstable&)> func) const {
    // Maintenance first: offstrategy moves sstables to main, so a concurrent move can't hide one from both captures.
    auto maintenance_set = co_await maintenance_sstable_set();
    auto main_set = co_await main_sstable_set();
    std::array lists{maintenance_set->all(), main_set->all()};
    for (auto& list : lists) {
        for (auto& sst : *list) {
            if (func(sst)) {
                co_return stop_iteration::yes;
            }
            co_await coroutine::maybe_yield();
        }
    }
    co_return stop_iteration::no;
}

future<bool> compaction_group_view::has_sstable(std::function<bool(const sstables::shared_sstable&)> pred) const {
    auto stopped = co_await for_each_sstable_until([&pred] (const sstables::shared_sstable& sst) {
        return stop_iteration(pred(sst));
    });
    co_return bool(stopped);
}

future<> compaction_group_view::for_each_sstable(std::function<void(const sstables::shared_sstable&)> func) const {
    co_await for_each_sstable_until([&func] (const sstables::shared_sstable& sst) {
        func(sst);
        return stop_iteration::no;
    });
}

future<std::vector<sstables::shared_sstable>> compaction_group_view::all_sstables() const {
    // For views whose sstables don't move between the sets. The two captures are not atomic.
    auto maintenance_set = co_await maintenance_sstable_set();
    auto main_set = co_await main_sstable_set();
    auto s = *main_set->all() | std::ranges::to<std::vector>();
    auto maintenance_sstables = maintenance_set->all();
    s.insert(s.end(), maintenance_sstables->begin(), maintenance_sstables->end());
    co_return s;
}

future<compaction_manager::compaction_stats_opt> compaction_manager::perform_sstable_scrub_validate_mode(compaction_group_view& t, tasks::task_info info, quarantine_invalid_sstables quarantine_sstables) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return compaction_stats_opt{};
    }

    // Collect and register all sstables as compacting while compaction is disabled, to avoid a race condition where
    // regular compaction runs in between and picks the same files.
    std::vector<sstables::shared_sstable> all_sstables;
    compacting_sstable_registration compacting(*this, get_compaction_state(&t));
    co_await run_with_compaction_disabled(t, [&all_sstables, &compacting, &t] () -> future<> {
        // All sstables must be included.
        all_sstables = co_await t.all_sstables();
        compacting.register_compacting(all_sstables);
    }, "disabling compaction to run scrub validate");
    if (all_sstables.empty()) {
        co_return compaction_stats_opt{};
    }

    co_return co_await perform_compaction<validate_sstables_compaction_task_executor>({.type = "sstables compaction"}, throw_if_stopping::no, info, &t, std::move(all_sstables), quarantine_sstables);
}

class cleanup_sstables_compaction_task_executor : public compaction_task_executor {
    const compaction_type_options _cleanup_options;
    owned_ranges_ptr _owned_ranges_ptr;
    compacting_sstable_registration _compacting;
    std::vector<compaction_descriptor> _pending_cleanup_jobs;
public:
    cleanup_sstables_compaction_task_executor(compaction_manager& mgr, throw_if_stopping do_throw_if_stopping, compaction_group_view* t, compaction_type_options options, owned_ranges_ptr owned_ranges_ptr,
                                     std::vector<sstables::shared_sstable> candidates, compacting_sstable_registration compacting)
            : compaction_task_executor(mgr, do_throw_if_stopping, t, options.type(), sstring(to_string(options.type())))
            , _cleanup_options(std::move(options))
            , _owned_ranges_ptr(std::move(owned_ranges_ptr))
            , _compacting(std::move(compacting))
            , _pending_cleanup_jobs(t->get_compaction_strategy().get_cleanup_compaction_jobs(*t, std::move(candidates)))
    {
        // Cleanup is made more resilient under disk space pressure, by cleaning up smaller jobs first, so larger jobs
        // will have more space available released by previous jobs.
        std::ranges::sort(_pending_cleanup_jobs, std::ranges::greater(), std::mem_fn(&compaction_descriptor::sstables_size));
        _cm._stats.pending_tasks += _pending_cleanup_jobs.size();
    }

    virtual ~cleanup_sstables_compaction_task_executor() = default;
protected:
    virtual void release() noexcept override {
        _cm._stats.pending_tasks -= _pending_cleanup_jobs.size();
        _pending_cleanup_jobs = {};
        _compacting.release_all();
        _owned_ranges_ptr = nullptr;
        compaction_task_executor::release();
    }

    virtual future<compaction_manager::compaction_stats_opt>  do_run() override {
        // Cleanups are serialized among themselves, but not with the other maintenance
        // operations: queueing behind those, FIFO, would stall a topology operation for
        // as long as the user keeps the shard busy with them.
        switch_state(state::pending);
        auto cleanup_permit = co_await acquire_semaphore(_cm._cleanup_sem);

        while (!_pending_cleanup_jobs.empty() && can_proceed()) {
            auto active_job = std::move(_pending_cleanup_jobs.back());
            active_job.options = _cleanup_options;
            active_job.owned_ranges = _owned_ranges_ptr;
            co_await run_cleanup_job(std::move(active_job));
            _pending_cleanup_jobs.pop_back();
            _cm._stats.pending_tasks--;
        }

        co_return std::nullopt;
    }
private:
    future<> run_cleanup_job(compaction_descriptor descriptor) {
        co_await coroutine::switch_to(_cm.maintenance_sg());

        // Releases reference to cleaned files such that respective used disk space can be freed.
        using update_registration = compacting_sstable_registration::update_me;
        class release_exhausted : public update_registration {
            compaction_descriptor& _desc;
        public:
            release_exhausted(compacting_sstable_registration& registration, compaction_descriptor& desc)
                : update_registration{registration}
                , _desc{desc} {}
            void on_removal(const std::vector<sstables::shared_sstable>& sstables) override {
                auto exhausted = sstables | std::ranges::to<std::unordered_set>();
                std::erase_if(_desc.sstables, [&] (const sstables::shared_sstable& sst) {
                    return exhausted.contains(sst);
                });
                update_registration::on_removal(sstables);
            }
        };
        release_exhausted on_replace{_compacting, descriptor};
        for (;;) {
            std::exception_ptr ex;
            try {
                setup_new_compaction(descriptor.run_identifier);
                co_await utils::get_local_injector().inject("sstable_cleanup_wait", utils::wait_for_message(std::chrono::seconds(60)));
                co_await compact_sstables_and_update_history(descriptor, _compaction_data, on_replace);
                finish_compaction();
                _cm.reevaluate_postponed_compactions();
                co_return;  // done with current job
            } catch (...) {
                ex = std::current_exception();
            }

            finish_compaction(state::failed);
            if (_compaction_data.is_stop_requested()) {
                throw make_compaction_stopped_exception();
            }
            // retry current job or rethrows exception
            if ((co_await maybe_retry(std::move(ex))) == stop_iteration::yes) {
                co_return;
            }
        }
    }
};

bool needs_cleanup(const sstables::shared_sstable& sst,
                   const dht::token_range_vector& sorted_owned_ranges) {
    // Finish early if the keyspace has no owned token ranges (in this data center)
    if (sorted_owned_ranges.empty()) {
        return true;
    }

    auto first_token = sst->get_first_decorated_key().token();
    auto last_token = sst->get_last_decorated_key().token();
    dht::token_range sst_token_range = dht::token_range::make(first_token, last_token);

    auto r = std::lower_bound(sorted_owned_ranges.begin(), sorted_owned_ranges.end(), first_token,
            [] (const interval<dht::token>& a, const dht::token& b) {
        // check that range a is before token b.
        return a.after(b, dht::token_comparator());
    });

    // return true iff sst partition range isn't fully contained in any of the owned ranges.
    if (r != sorted_owned_ranges.end()) {
        if (r->contains(sst_token_range, dht::token_comparator())) {
            return false;
        }
    }
    return true;
}

bool compaction_manager::update_sstable_cleanup_state(compaction_group_view& t, const sstables::shared_sstable& sst, const dht::token_range_vector& sorted_owned_ranges) {
    auto& cs = get_compaction_state(&t);
    if (sst->is_shared()) {
        throw std::runtime_error(format("Shared SSTable {} cannot be marked as requiring cleanup, as it can only be processed by resharding",
                                        sst->get_filename()));
    }
    if (needs_cleanup(sst, sorted_owned_ranges)) {
        cs.insert_sstable_requiring_cleanup(sst);
        return true;
    } else {
        cs.erase_sstable_requiring_cleanup(sst);
        return false;
    }
}

bool compaction_manager::erase_sstable_cleanup_state(compaction_group_view& t, const sstables::shared_sstable& sst) {
    auto& cs = get_compaction_state(&t);
    return cs.erase_sstable_requiring_cleanup(sst);
}

bool compaction_manager::requires_cleanup(compaction_group_view& t, const sstables::shared_sstable& sst) const {
    const auto& cs = get_compaction_state(&t);
    return cs.requires_cleanup(sst);
}

const std::unordered_set<sstables::shared_sstable>& compaction_manager::sstables_requiring_cleanup(compaction_group_view& t) const {
    const auto& cs = get_compaction_state(&t);
    return cs.sstables_requiring_cleanup();
}

future<> compaction_manager::perform_cleanup(owned_ranges_ptr sorted_owned_ranges, compaction_group_view& t, tasks::task_info info) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return;
    }

    constexpr auto sleep_duration = std::chrono::seconds(10);
    constexpr auto max_idle_duration = std::chrono::seconds(300);
    auto& cs = get_compaction_state(&t);

    co_await try_perform_cleanup(sorted_owned_ranges, t, info);
    auto last_idle = seastar::lowres_clock::now();

    while (cs.has_sstables_requiring_cleanup()) {
        auto idle = seastar::lowres_clock::now() - last_idle;
        if (idle >= max_idle_duration) {
            auto msg = ::format("Cleanup timed out after {} seconds of no progress", std::chrono::duration_cast<std::chrono::seconds>(idle).count());
            cmlog.warn("{}", msg);
            co_await coroutine::return_exception(std::runtime_error(msg));
        }

        auto has_sstables_eligible_for_compaction = [&] {
            for (auto& sst : cs.sstables_requiring_cleanup()) {
                if (eligible_for_compaction(sst)) {
                    return true;
                }
            }
            return false;
        };

        cmlog.debug("perform_cleanup: waiting for sstables to become eligible for cleanup");
        try {
            co_await t.get_staging_done_condition().when(sleep_duration, [&] { return has_sstables_eligible_for_compaction(); });
        } catch (const seastar::condition_variable_timed_out&) {
            // Ignored.  Keep retrying for max_idle_duration
        }

        if (!has_sstables_eligible_for_compaction()) {
            continue;
        }
        co_await try_perform_cleanup(sorted_owned_ranges, t, info);
        last_idle = seastar::lowres_clock::now();
    }
}

future<> compaction_manager::try_perform_cleanup(owned_ranges_ptr sorted_owned_ranges, compaction_group_view& t, tasks::task_info info) {
    auto check_for_cleanup = [this, &t] {
        return std::ranges::any_of(_tasks, [&t] (auto& task) {
            return task.compacting_table() == &t && task.compaction_type() == compaction_type::Cleanup;
        });
    };
    if (check_for_cleanup()) {
        throw std::runtime_error(format("cleanup request failed: there is an ongoing cleanup on {}", t));
    }

    auto& cs = get_compaction_state(&t);
    co_await run_with_compaction_disabled(t, [&] () -> future<> {
        auto update_sstables_cleanup_state = [&] (lw_shared_ptr<const sstables::sstable_set> set) -> future<> {
            co_await set->for_each_sstable_gently([&] (const sstables::shared_sstable& sst) {
                update_sstable_cleanup_state(t, sst, *sorted_owned_ranges);
            });
        };
        // No need to treat repaired and unrepaired sstables separately here,
        // since it only inserts or deletes sstables into or from
        // sstables_requiring_cleanup.
        co_await update_sstables_cleanup_state(co_await t.main_sstable_set());
        co_await update_sstables_cleanup_state(co_await t.maintenance_sstable_set());

        // Some sstables may remain in sstables_requiring_cleanup
        // for later processing if they can't be cleaned up right now.
        // They are erased from sstables_requiring_cleanup by compacting.release_compacting
        if (cs.has_sstables_requiring_cleanup()) {
            cs.set_cleanup_owned_ranges(std::move(sorted_owned_ranges));
        }
    }, "cleanup");

    if (!cs.has_sstables_requiring_cleanup()) {
        cmlog.debug("perform_cleanup for {} found no sstables requiring cleanup", t);
        co_return;
    }

    auto maintenance_set = co_await t.maintenance_sstable_set();
    auto found_maintenance_sstables = bool(maintenance_set->for_each_sstable_until([this, &t] (const sstables::shared_sstable& sst) {
        return stop_iteration(requires_cleanup(t, sst));
    }));
    if (found_maintenance_sstables) {
        co_await perform_offstrategy(t, info);
    }
    if (utils::get_local_injector().enter("major_compaction_before_cleanup")) {
        co_await perform_major_compaction(t, info);
    }

    // Called with compaction_disabled
    auto get_sstables = [this, &t] () -> future<std::vector<sstables::shared_sstable>> {
        auto& cs = get_compaction_state(&t);
        co_return get_candidates(t, cs.sstables_requiring_cleanup());
    };

    co_await perform_task_on_all_files<cleanup_sstables_compaction_task_executor>({.type = cleanup_compaction_task_type}, "cleanup", info, t, compaction_type_options::make_cleanup(), std::move(sorted_owned_ranges),
                                                                         std::move(get_sstables), throw_if_stopping::yes);

}

// Submit a table to be upgraded and wait for its termination.
future<> compaction_manager::perform_sstable_upgrade(owned_ranges_ptr sorted_owned_ranges, compaction_group_view& t, bool exclude_current_version, tasks::task_info info) {
    auto get_sstables = [this, &t, exclude_current_version] () -> future<std::vector<sstables::shared_sstable>> {
        std::vector<sstables::shared_sstable> tables;

        auto last_version = t.get_sstables_manager().get_preferred_sstable_version();

        for (auto& sst : co_await get_candidates(t)) {
            // if we are a "normal" upgrade, we only care about
            // tables with other versions, but potentially
            // we are to actually rewrite everything. (-a)
            if (!exclude_current_version || sst->get_version() < last_version) {
                tables.emplace_back(sst);
            }
        }

        co_return std::move(tables);
    };

    // doing a "cleanup" is about as compacting as we need
    // to be, provided we get to decide the tables to process,
    // and ignoring any existing operations.
    // Note that we potentially could be doing multiple
    // upgrades here in parallel, but that is really the users
    // problem.
    co_await rewrite_sstables(t, compaction_type_options::make_upgrade(), std::move(sorted_owned_ranges), std::move(get_sstables), info).discard_result();
}

future<compaction_manager::compaction_stats_opt> compaction_manager::perform_split_compaction(compaction_group_view& t, compaction_type_options::split opt, tasks::task_info info) {
    auto get_sstables = [this, &t] () -> future<std::vector<sstables::shared_sstable>> {
        return get_candidates(t);
    };
    owned_ranges_ptr owned_ranges_ptr = {};
    auto options = compaction_type_options::make_split(std::move(opt.classifier));

    return perform_task_on_all_files<split_compaction_task_executor>({.type = "sstables compaction"}, "split", info, t, std::move(options), std::move(owned_ranges_ptr), std::move(get_sstables), throw_if_stopping::no);
}

std::exception_ptr compaction_manager::make_disabled_exception(compaction::compaction_group_view& cg) {
    std::exception_ptr ex;
    if (_in_critical_disk_utilization_mode) {
        ex = std::make_exception_ptr(std::runtime_error("critical disk utilization"));
    } else {
        ex = std::make_exception_ptr(compaction_stopped_exception(cg.schema()->ks_name(), cg.schema()->cf_name(), "compaction disabled"));
    }
    return ex;
}

future<std::vector<sstables::shared_sstable>>
compaction_manager::maybe_split_new_sstable(sstables::shared_sstable sst, compaction_group_view& t, compaction_type_options::split opt) {
    if (!split_compaction_task_executor::sstable_needs_split(sst, opt)) {
        co_return std::vector<sstables::shared_sstable>{sst};
    }
    // Throw an error if split cannot be performed due to e.g. out of space prevention.
    // We don't want to prevent split because compaction is temporarily disabled on a view only for synchronization,
    // which is unneeded against new sstables that aren't part of any set yet, so never use can_proceed(&t) here.
    if (is_disabled()) {
        co_return coroutine::exception(make_disabled_exception(t));
    }
    std::vector<sstables::shared_sstable> ret;

    auto gate = hold_compaction_state_gate(get_compaction_state(&t));
    compaction_progress_monitor monitor;
    compaction_data info = create_compaction_data();
    if (auto res = co_await try_split_in_place(sst, t, opt, info.abort)) {
        co_await update_history(t, compaction_result(*res), info);
        co_await sst->unlink();
        co_return std::move(res->new_sstables);
    }
    compaction_descriptor desc = split_compaction_task_executor::make_descriptor(sst, opt);
    desc.creator = [&t, sst] (shard_id _) {
        // NOTE: preserves the sstable state, since we want the output to be on the same state as the original.
        // For example, if base table has views, it's important that sstable produced by repair will be
        // in the staging state.
        return t.make_sstable(sst->state());
    };
    desc.replacer = [&] (compaction_completion_desc d) {
        std::move(d.new_sstables.begin(), d.new_sstables.end(), std::back_inserter(ret));
    };

    auto res = co_await compact_sstables(std::move(desc), info, t, monitor);
    co_await update_history(t, std::move(res), info);
    co_await sst->unlink();

    co_return ret;
}

future<std::unordered_map<sstables::shared_sstable, sstables::shared_sstable>> compaction_manager::perform_component_rewrite(compaction::compaction_group_view& t,
            tasks::task_info info,
            std::function<bool(const sstables::shared_sstable&)> filter,
            sstables::component_type component,
            std::function<void(sstables::sstable&)> modifier,
            sstables::update_sstable_id update_id) {
    std::unordered_map<sstables::shared_sstable, sstables::shared_sstable> rewritten_sstables;
    co_await rewrite_sstables_component(t, std::move(filter),
            compaction_type_options::make_component_rewrite(component, std::move(modifier), update_id),
            rewritten_sstables, info);
    co_return rewritten_sstables;
}

// Submit a table to be scrubbed and wait for its termination.
future<compaction_manager::compaction_stats_opt> compaction_manager::perform_sstable_scrub(compaction_group_view& t, compaction_type_options::scrub opts, tasks::task_info info) {
    auto scrub_mode = opts.operation_mode;
    if (scrub_mode == compaction_type_options::scrub::mode::validate) {
        co_return co_await perform_sstable_scrub_validate_mode(t, info, opts.quarantine_sstables);
    }
    owned_ranges_ptr owned_ranges_ptr = {};
    sstring option_desc = fmt::format("mode: {};\nquarantine_mode: {}\n", opts.operation_mode, opts.quarantine_operation_mode);
    co_return co_await rewrite_sstables(t, compaction_type_options::make_scrub(scrub_mode, opts.quarantine_sstables, opts.drop_unfixable), std::move(owned_ranges_ptr), [&t, opts] -> future<std::vector<sstables::shared_sstable>> {
        auto all_sstables = co_await t.all_sstables();
        std::vector<sstables::shared_sstable> sstables = all_sstables
                | std::views::filter([&opts] (const sstables::shared_sstable& sst) {
            if (sst->requires_view_building()) {
                return false;
            }
            switch (opts.quarantine_operation_mode) {
            case compaction_type_options::scrub::quarantine_mode::include:
                return true;
            case compaction_type_options::scrub::quarantine_mode::exclude:
                return !sst->is_quarantined();
            case compaction_type_options::scrub::quarantine_mode::only:
                return sst->is_quarantined();
            }
            on_internal_error(cmlog, "bad scrub quarantine mode");
        })
                | std::ranges::to<std::vector>();
        co_return std::vector<sstables::shared_sstable>(std::move(sstables));
    }, info, can_purge_tombstones::no, std::move(option_desc));
}

compaction::compaction_state::compaction_state(compaction_group_view& t)
    : gate(format("compaction_state for table {}.{}", t.schema()->ks_name(), t.schema()->cf_name()))
{
}

void compaction_manager::add(compaction_group_view& t) {
    auto [_, inserted] = _compaction_state.try_emplace(&t, t);
    if (!inserted) {
        on_internal_error(cmlog, format("compaction_state for table {} [{}] already exists", t, fmt::ptr(&t)));
    }
}

compaction_reenabler compaction_manager::add_with_compaction_disabled(compaction_group_view& view) {
    add(view);
    return compaction_reenabler(*this, view);
}

future<> compaction_manager::remove(compaction_group_view& t, sstring reason) noexcept {
    auto& c_state = get_compaction_state(&t);
    auto erase_state = defer([&t, this] () noexcept {
       t.get_backlog_tracker().retire();
       _compaction_state.erase(&t);
    });

    // We need to guarantee that a task being stopped will not retry to compact
    // a table being removed.
    // The requirement above is provided by stop_ongoing_compactions().
    _postponed.erase(&t);
    _awaiting_automatic_scrub.erase(&t);
    _awaiting_split_sstable_rewrite.erase(&t);

    // Wait for all compaction tasks running under gate to terminate
    // and prevent new tasks from entering the gate.
    // really_do_stop() may have closed the gate already, possibly while it was still held: e.g. by
    // a truncate, whose reenablers on other shards are destroyed asynchronously, through foreign_ptr,
    // while the dropped table is already being stopped. Wait for the holders all the same, so the
    // compaction state is not destroyed under them.
    auto close_gate = close_compaction_state_gate(c_state);
    co_await stop_ongoing_compactions(reason, &t);
    // Wait for users of incremental repair lock (can be either repair itself or maintenance compactions).
    // They hold the gate only while acquiring the lock, so closing the gate doesn't wait for them.
    co_await c_state.incremental_repair_lock.write_lock();
    co_await std::move(close_gate);

#ifdef DEBUG
    auto found = false;
    sstring msg;
    for (auto& task : _tasks) {
        if (task.compacting_table() == &t) {
            if (!msg.empty()) {
                msg += "\n";
            }
            msg += format("Found {} after remove", task);
            found = true;
        }
    }
    if (found) {
        on_internal_error_noexcept(cmlog, msg);
    }
#endif
}

const std::vector<compaction_info> compaction_manager::get_compactions(std::function<bool(const compaction_group_view*)> filter) const {
    auto to_info = [] (const compaction_task_executor& task) {
        compaction_info ret;
        ret.compaction_uuid = task.compaction_data().compaction_uuid;
        ret.type = task.compaction_type();
        ret.ks_name = task.compacting_table()->schema()->ks_name();
        ret.cf_name = task.compacting_table()->schema()->cf_name();
        ret.total_partitions = task.compaction_data().total_partitions;
        ret.total_keys_written = task.compaction_data().total_keys_written;
        return ret;
    };
    return _tasks | std::views::filter([&filter] (const compaction_task_executor& task) {
                return filter(task.compacting_table());
            }) | std::views::transform(to_info) | std::ranges::to<std::vector>();
}

bool compaction_manager::has_table_ongoing_compaction(const compaction_group_view& t) const {
    return std::any_of(_tasks.begin(), _tasks.end(), [&t] (const compaction_task_executor& task) {
        return task.compacting_table() == &t && task.compaction_running();
    });
};

bool compaction_manager::compaction_disabled(compaction_group_view& t) const {
    if (auto it = _compaction_state.find(&t); it != _compaction_state.end()) {
        // A stopped manager runs no compaction, so compaction_reenabler doesn't disable it
        // there, and callers checking that it is disabled (e.g. truncate) must see it as such.
        return _state == state::stopped || it->second.compaction_disabled();
    } else {
        cmlog.debug("compaction_disabled: {}:{} not in compaction_state", t.schema()->id(), t.get_group_id());
        // Compaction is not strictly disabled, but it is not enabled either.
        // The callers actually care about if it's enabled or not, not about the actual state of
        // compaction_state::compaction_disabled()
        return true;
    }
}

void compaction_manager::propagate_replacement(compaction_group_view& t,
        const std::vector<sstables::shared_sstable>& removed, const std::vector<sstables::shared_sstable>& added) {
    for (auto& task : _tasks) {
        if (task.compacting_table() == &t && task.compaction_running()) {
            task.compaction_data().pending_replacements.push_back({ removed, added });
        }
    }
}

void compaction_manager::on_memtable_flush(compaction_group_view& t, const std::vector<sstables::shared_sstable>& flushed) {
    // A flush replaces no sstable: the new sstables hold data of the memtables.
    propagate_replacement(t, {}, flushed);
}

strategy_control& compaction_manager::get_strategy_control() const noexcept {
    return *_strategy_control;
}

void compaction_manager::plug_system_keyspace(db::system_keyspace& sys_ks) noexcept {
    _sys_ks.plug(sys_ks.shared_from_this());
}

future<> compaction_manager::unplug_system_keyspace() noexcept {
    co_await _sys_ks.unplug();
}

void compaction_backlog_tracker::retire() {
    if (_manager) {
        _manager->remove_backlog_tracker(this);
        _manager = nullptr;
    }
    disable();
}

double compaction_backlog_tracker::backlog(const compaction_backlog_source& src) {
    if (disabled()) {
        return compaction_controller::disable_backlog;
    }
    try {
        return _impl->backlog(src, _ongoing_writes, _ongoing_compactions);
    } catch (...) {
        // Isolate the failure to this tracker instead of poisoning the whole shard's backlog poll.
        cmlog.error("Disabling backlog tracker due to exception during backlog computation: {}", std::current_exception());
        disable();
        return compaction_controller::disable_backlog;
    }
}

compaction_rates compaction_backlog_tracker::rates(const compaction_backlog_source& src) {
    if (disabled()) {
        return unknown_compaction_rates();
    }
    try {
        return _impl->rates(src);
    } catch (...) {
        // The tracker is left as it was, so the next poll tries again. Disabling it would
        // also lose its backlog, which the backlog controller may be using.
        cmlog.error("Failed to compute compaction rates: {}", std::current_exception());
        return unknown_compaction_rates();
    }
}

void compaction_backlog_tracker::replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) {
    if (disabled()) {
        return;
    }
    auto filter_and_revert_charges = [this] (const std::vector<sstables::shared_sstable>& ssts) {
        std::vector<sstables::shared_sstable> ret;
        for (auto& sst : ssts) {
            if (sstable_belongs_to_tracker(sst)) {
                revert_charges(sst);
                ret.push_back(sst);
            }
        }
        return ret;
    };

    // FIXME: propagate exception to caller once all replace_sstables implementations provide strong exception safety guarantees.
    try {
        _impl->replace_sstables(filter_and_revert_charges(old_ssts), filter_and_revert_charges(new_ssts));
    } catch (...) {
        cmlog.error("Disabling backlog tracker due to exception {:t}", std::current_exception());
        // FIXME: tracker should be able to recover from a failure, e.g. OOM, by having its state reset. More details on https://github.com/scylladb/scylla/issues/10297.
        disable();
    }
}

bool compaction_backlog_tracker::sstable_belongs_to_tracker(const sstables::shared_sstable& sst) {
    return is_eligible_for_compaction(sst);
}

void compaction_backlog_tracker::register_partially_written_sstable(sstables::shared_sstable sst, backlog_write_progress_manager& wp) {
    if (disabled()) {
        return;
    }
    try {
        _ongoing_writes.emplace(sst, &wp);
    } catch (...) {
        // We can potentially recover from adding ongoing compactions or writes when the process
        // ends. The backlog will just be temporarily wrong. If we are are suffering from something
        // more serious like memory exhaustion we will soon fail again in either add / remove and
        // then we'll disable the tracker. For now, try our best.
        cmlog.warn("backlog tracker couldn't register partially written SSTable to exception {:t}", std::current_exception());
    }
}

void compaction_backlog_tracker::register_compacting_sstable(sstables::shared_sstable sst, backlog_read_progress_manager& rp) {
    if (disabled()) {
        return;
    }

    try {
        _ongoing_compactions.emplace(sst, &rp);
    } catch (...) {
        cmlog.warn("backlog tracker couldn't register partially compacting SSTable to exception {:t}", std::current_exception());
    }
}

void compaction_backlog_tracker::copy_ongoing_charges(compaction_backlog_tracker& new_bt, bool move_read_charges) const {
    for (auto&& w : _ongoing_writes) {
        new_bt.register_partially_written_sstable(w.first, *w.second);
    }

    if (move_read_charges) {
        for (auto&& w : _ongoing_compactions) {
            new_bt.register_compacting_sstable(w.first, *w.second);
        }
    }
}

void compaction_backlog_tracker::revert_charges(sstables::shared_sstable sst) {
    _ongoing_writes.erase(sst);
    _ongoing_compactions.erase(sst);
}

compaction_backlog_tracker::compaction_backlog_tracker(compaction_backlog_tracker&& other)
        : _impl(std::move(other._impl))
        , _ongoing_writes(std::move(other._ongoing_writes))
        , _ongoing_compactions(std::move(other._ongoing_compactions))
{
    if (other._manager) {
        on_internal_error(cmlog, "compaction_backlog_tracker is moved while registered");
    }
}

compaction_backlog_tracker::~compaction_backlog_tracker() {
    if (_manager) {
        _manager->remove_backlog_tracker(this);
    }
}

void compaction_backlog_manager::remove_backlog_tracker(compaction_backlog_tracker* tracker) {
    _backlog_trackers.erase(tracker);
}

double compaction_backlog_manager::backlog() const {
    try {
        double backlog = 0;

        for (auto& [tracker, src] : _backlog_trackers) {
            backlog += tracker->backlog(*src);
        }
        if (compaction_controller::backlog_disabled(backlog)) {
            return compaction_controller::disable_backlog;
        } else {
            return backlog;
        }
    } catch (...) {
        // Like a disabled tracker: the controller gives compaction its maximum shares.
        return compaction_controller::disable_backlog;
    }
}

compaction_rates compaction_backlog_manager::rates() const {
    compaction_rates rates;
    for (auto& [tracker, src] : _backlog_trackers) {
        auto r = tracker->rates(*src);
        // A group with nothing pending has no say in the shard's shares: its target
        // would add nothing, and what it compacted recently would only hide how far
        // behind the groups with pending work are.
        if (r.target.per_second() <= 0) {
            continue;
        }
        rates = rates + r;
    }
    return rates;
}

void compaction_backlog_manager::register_backlog_tracker(compaction_backlog_tracker& tracker, const compaction_backlog_source& src) {
    tracker._manager = this;
    _backlog_trackers.insert_or_assign(&tracker, &src);
}

compaction_backlog_manager::~compaction_backlog_manager() {
    for (auto& [tracker, _] : _backlog_trackers) {
        tracker->_manager = nullptr;
    }
}

compaction_backlog_tracker& compaction_manager::get_backlog_tracker(compaction_group_view& t) {
    return t.get_backlog_tracker();
}

future<> compaction_manager::submit_automatic_scrub(compaction_group_view& t) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return;
    }

    co_await perform_compaction<automatic_scrub_task_executor>(
        {.type = "automatic scrub", .internal = tasks::is_internal::yes, .reports_progress = false},
        throw_if_stopping::no,
        tasks::make_empty_task_info(),
        t
    );
}

future<> compaction_manager::submit_split_sstable_rewrite(compaction_group_view& t) {
    auto gh = start_compaction(t);
    if (!gh) {
        co_return;
    }

    co_await perform_compaction<split_sstable_rewrite_task_executor>(
        {.type = "rewrite of split sstables", .internal = tasks::is_internal::yes, .reports_progress = false},
        throw_if_stopping::no,
        tasks::make_empty_task_info(),
        t
    );
}

}
