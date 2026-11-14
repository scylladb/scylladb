/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <set>

#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "compaction/task_manager_module.hh"
#include "compaction/resharding.hh"
#include "compaction/compaction_manager.hh"
#include "replica/database.hh"
#include "locator/abstract_replication_strategy.hh"
#include "sstables/sstables.hh"
#include "sstables/sstable_directory.hh"
#include "utils/error_injection.hh"
#include "utils/pretty_printers.hh"
#include "replica/compaction_group.hh"

using namespace std::chrono_literals;

namespace replica {

// Helper structure for resharding.
//
// Describes the resharding jobs assigned to a shard. Each shard will keep one such descriptor, that
// contains the jobs assigned to it, and their total size. The total size is used to make sure we are
// fairly balancing jobs among shards.
struct reshard_shard_descriptor {
    compaction::reshard_jobs jobs;
    uint64_t uncompressed_data_size = 0;

    bool total_size_smaller(const reshard_shard_descriptor& rhs) const {
        return uncompressed_data_size < rhs.uncompressed_data_size;
    }

    uint64_t size() const {
        return uncompressed_data_size;
    }
};

} // namespace replica

namespace compaction {

// Shared sstables to be resharded, grouped by the compaction strategy, as only the ones of the same
// group can be resharded together.
using reshard_groups = std::map<int64_t, sstables::sstable_directory::sstable_open_info_vector>;

// Collects shared SSTables from all shards and sstables that require cleanup and returns them all, grouped.
// This function assumes that the list of SSTables can be fairly big so it is careful to
// manipulate it in a do_for_each loop (which yields) instead of using standard accumulators.
future<reshard_groups>
collect_all_shared_sstables(sharded<sstables::sstable_directory>& dir, sharded<replica::database>& db, sstring ks_name, sstring table_name, compaction::owned_ranges_ptr owned_ranges_ptr) {
    auto groups = reshard_groups();

    // We want to make sure that each distributed object reshards about the same amount of data.
    // Each sharded object has its own shared SSTables. We can use a clever algorithm in which they
    // all distributely figure out which SSTables to exchange, but we'll keep it simple and move all
    // their foreign_sstable_open_info to a coordinator (the shard who called this function). We can
    // move in bulk and that's efficient. That shard can then distribute the work among all the
    // others who will reshard.
    auto coordinator = this_shard_id();
    const auto* sorted_owned_ranges_ptr = owned_ranges_ptr.get();
    co_await dir.invoke_on_all([&] (sstables::sstable_directory& d) -> future<> {
        const auto& cs = db.local().find_column_family(ks_name, table_name).get_compaction_strategy();
        utils::chunked_vector<std::pair<int64_t, sstables::foreign_sstable_open_info>> to_reshard;
        // The group is determined on the shard that created the open info, where its components live.
        auto add = [&] (sstables::foreign_sstable_open_info info) {
            const auto& stats = *info.components->statistics.contents.at(sstables::metadata_type::Stats);
            auto group = cs.get_resharding_group(static_cast<const sstables::stats_metadata&>(stats));
            to_reshard.emplace_back(group, std::move(info));
        };
        for (auto& info : d.retrieve_shared_sstables()) {
            add(std::move(info));
            co_await coroutine::maybe_yield();
        }
        if (sorted_owned_ranges_ptr) {
            co_await d.filter_sstables([&] (sstables::shared_sstable sst) -> future<bool> {
                if (needs_cleanup(sst, *sorted_owned_ranges_ptr)) {
                    add(co_await sst->get_open_info());
                    co_return false;
                }
                co_return true;
            });
        }
        if (to_reshard.empty()) {
            co_return;
        }
        co_await smp::submit_to(coordinator, [&] () -> future<> {
            for (auto& [group, info] : to_reshard) {
                groups[group].emplace_back(std::move(info));
                co_await coroutine::maybe_yield();
            }
        });
    });

    co_return groups;
}

// A resharding job writes as much as it reads, and its input is only deleted once it's done, so it
// temporarily needs free space for its whole input. When a node boots, resharding runs alone in the
// system: resharding jobs are serialized on each shard by the maintenance semaphore, and nothing else
// writes. So a job can take most of the free space, leaving some for the metadata of its output, which
// is written for every shard owning its data.
static constexpr float reshard_target_space_overhead = 0.7f;

// Resharding of sstables from the upload directory (nodetool refresh) runs online, alongside writes and
// regular compaction, so it takes a smaller share of the free space, but still larger than reshape, which
// targets 10%.
static constexpr float online_reshard_target_space_overhead = 0.4f;

future<reshard_jobs>
make_reshard_jobs(sstables::sstable_directory::sstable_open_info_vector source, uint64_t max_job_size, size_t max_sstables_per_job, uint64_t fair_share) {
    reshard_jobs jobs;
    if (source.empty()) {
        co_return jobs;
    }

    auto total_size = std::ranges::fold_left(source | std::views::transform(&sstables::foreign_sstable_open_info::bytes_on_disk), uint64_t(0), std::plus{});
    fair_share = std::max(fair_share, uint64_t(1));
    auto min_jobs = (total_size + fair_share - 1) / fair_share;

    std::ranges::sort(source, std::ranges::greater{}, &sstables::foreign_sstable_open_info::bytes_on_disk);
    const auto smallest_size = source.back().bytes_on_disk;

    // The jobs that can still take an sstable, as (size, index in jobs), ordered on ascending size and then
    // on index. A job leaves the set once it holds max_sstables_per_job sstables, or once even the smallest
    // sstable doesn't fit in it, so that packing doesn't become quadratic when most jobs are full.
    std::set<std::pair<uint64_t, size_t>> open_jobs;

    for (auto& info : source) {
        auto has_common_owner = [&] (const reshard_job& job) {
            return std::ranges::any_of(job.owners, [&] (shard_id s) { return std::ranges::contains(info.owners, s); });
        };
        // The smallest open job with room for the sstable and a common owner. Once a job has no room,
        // neither have the bigger ones after it.
        auto it = open_jobs.end();
        if (jobs.size() >= min_jobs) {
            for (auto candidate = open_jobs.begin(); candidate != open_jobs.end() && candidate->first + info.bytes_on_disk <= max_job_size; ++candidate) {
                if (has_common_owner(jobs[candidate->second])) {
                    it = candidate;
                    break;
                }
            }
        }
        size_t index;
        if (it == open_jobs.end()) {
            // FIXME: when the sstable is bigger than max_job_size, it's resharded alone, and jobs aren't coordinated
            // across shards, so all shards may run such a job at the same time, needing more than the space budget.
            index = jobs.size();
            jobs.emplace_back(reshard_job{.owners = info.owners});
        } else {
            index = it->second;
            open_jobs.erase(it);
            std::erase_if(jobs[index].owners, [&] (shard_id s) { return !std::ranges::contains(info.owners, s); });
        }
        auto& dest = jobs[index];
        dest.bytes_on_disk += info.bytes_on_disk;
        dest.uncompressed_data_size += info.uncompressed_data_size;
        dest.info_vec.push_back(std::move(info));
        if (dest.info_vec.size() < max_sstables_per_job && dest.bytes_on_disk + smallest_size <= max_job_size) {
            open_jobs.emplace(dest.bytes_on_disk, index);
        }
        co_await coroutine::maybe_yield();
    }

    co_return jobs;
}

// Given a vector of resharding jobs, distribute it among all shards.
// The vector is first sorted to make sure that we are moving the biggest jobs first.
//
// Returns a reshard_shard_descriptor per shard indicating the work that each shard has to do.
future<std::vector<replica::reshard_shard_descriptor>>
distribute_reshard_jobs(reshard_jobs jobs) {
    auto destinations = std::vector<replica::reshard_shard_descriptor>(this_smp_shard_count());

    // Sort on descending job sizes.
    std::ranges::sort(jobs, std::ranges::greater{}, &reshard_job::uncompressed_data_size);

    for (auto& job : jobs) {
        // Choose the job owner with the smallest amount of accumulated work.
        // Note that for sstables that need cleanup via resharding, owners may contain
        // a single shard.
        auto shard_it = std::ranges::min_element(job.owners, [&] (const shard_id& lhs, const shard_id& rhs) {
            return destinations[lhs].total_size_smaller(destinations[rhs]);
        });
        auto& dest = destinations[*shard_it];
        dest.uncompressed_data_size += job.uncompressed_data_size;
        dest.jobs.push_back(std::move(job));
        co_await coroutine::maybe_yield();
    }

    co_return destinations;
}

// reshards a collection of SSTables.
//
// A reference to the compaction manager must be passed so we can register with it. Knowing
// which table is being processed is a requirement of the compaction manager, so this must be
// passed too.
//
// Each job is resharded in a single compaction round.
//
// A creator function must be passed that will create an SSTable object in the correct shard,
// and an I/O priority must be specified.
future<> reshard(sstables::sstable_directory& dir, reshard_jobs jobs, replica::table& table,
                           compaction::compaction_sstable_creator_fn creator, compaction::owned_ranges_ptr owned_ranges_ptr, bool vnodes_resharding, tasks::task_info parent_info)
{
    // Resharding doesn't like empty sstable sets, so bail early. There is nothing
    // to reshard in this shard.
    if (jobs.empty()) {
        co_return;
    }

    utils::chunked_vector<std::vector<sstables::shared_sstable>> buckets(jobs.size());
    co_await coroutine::parallel_for_each(std::views::iota(size_t(0), jobs.size()), [&] (size_t i) -> future<> {
        co_await coroutine::parallel_for_each(jobs[i].info_vec, [&] (sstables::foreign_sstable_open_info& info) -> future<> {
            buckets[i].push_back(co_await dir.load_foreign_sstable(info));
        });
    });
    // There is a semaphore inside the compaction manager in run_resharding_jobs. So we
    // parallel_for_each so the statistics about pending jobs are updated to reflect all
    // jobs. But only one will run in parallel at a time
    //
    // The compaction group view is used here only for job registration and gate-holding;
    // resharding never reads or writes the group's own SSTables. With static (vnode)
    // sharding there is exactly one group per shard; with tablets there may be many.
    // In either case, any registered group suffices.
    auto* cg = table.get_any_compaction_group();
    if (!cg) {
        on_internal_error(tasks::tmlogger, format("No compaction group found for table {}.{}", table.schema()->ks_name(), table.schema()->cf_name()));
    }
    auto& t = cg->view_for_unrepaired_data();
    // Resharding is mandatory for SSTable loading — if it cannot proceed (e.g. due to
    // out-of-space prevention disabling compaction), we must fail loudly rather than
    // silently skipping and leaving SSTables orphaned.
    auto& cm = table.get_compaction_manager();
    co_await coroutine::parallel_for_each(buckets, [&] (std::vector<sstables::shared_sstable>& sstlist) mutable {
        return cm.run_custom_job(t, compaction_type::Reshard, "Reshard compaction", [&] (compaction_data& info, compaction_progress_monitor& progress_monitor) -> future<> {
            co_await utils::get_local_injector().inject("reshard_compaction_wait", [&] (auto& handler) -> future<> {
                if (handler.get("table") != std::string_view(table.schema()->cf_name())) {
                    co_return;
                }
                tasks::tmlogger.info("reshard_compaction_wait: waiting");
                try {
                    co_await handler.wait_for_message(std::chrono::steady_clock::now() + std::chrono::minutes(5), &info.abort);
                } catch (const abort_requested_exception&) {
                    // The job was stopped. Let the compaction writer notice it at the first
                    // fragment and throw compaction_stopped_exception, as it does without the
                    // injection.
                }
                tasks::tmlogger.info("reshard_compaction_wait: released");
            });
            auto erm = table.get_effective_replication_map(); // keep alive around compaction.

            compaction_descriptor desc(sstlist);
            desc.options = compaction_type_options::make_reshard(vnodes_resharding);
            desc.creator = creator;
            desc.sharder = &erm->get_sharder(*table.schema());
            desc.max_sstable_bytes = table.get_compaction_strategy().get_resharding_max_sstable_bytes();
            desc.owned_ranges = owned_ranges_ptr;

            auto result = co_await compact_sstables(std::move(desc), info, t, progress_monitor);
            // input sstables are moved, to guarantee their resources are released once we're done
            // resharding them.
            co_await when_all_succeed(dir.collect_output_unshared_sstables(std::move(result.new_sstables), sstables::sstable_directory::can_be_remote::yes), dir.remove_sstables(std::move(sstlist))).discard_result();
        }, parent_info, throw_if_stopping::yes);
    });
}

struct table_tasks_info {
    current_task_type task;
    table_info ti;

    table_tasks_info(current_task_type t, table_info info)
        : task(std::move(t))
        , ti(info)
    {}
};

future<> run_on_table(sstring op, replica::database& db, std::string keyspace, table_info ti, std::function<future<> (replica::table&)> func) {
    std::exception_ptr ex;
    tasks::tmlogger.debug("Starting {} on {}.{}", op, keyspace, ti.name);
    try {
        auto& t = db.find_column_family(ti.id);
        auto holder = t.hold();
        co_await func(t);
    } catch (const replica::no_such_column_family& e) {
        tasks::tmlogger.warn("Skipping {} of {}.{}: {}", op, keyspace, ti.name, e.what());
    } catch (const gate_closed_exception& e) {
        tasks::tmlogger.warn("Skipping {} of {}.{}: {}", op, keyspace, ti.name, e.what());
    } catch (...) {
        ex = std::current_exception();
        tasks::tmlogger.error("Failed {} of {}.{}: {:t}", op, keyspace, ti.name, ex);
    }
    if (ex) {
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

future<> wait_for_your_turn(seastar::condition_variable& cv, current_task_type& current_task, tasks::task_id id) {
    co_await cv.wait([&] {
        return current_task && current_task->id() == id;
    });
}

future<> run_table_tasks(replica::database& db, std::vector<table_tasks_info> table_tasks, seastar::condition_variable& cv, current_task_type& current_task, bool sort) {
    std::exception_ptr ex;

    // While compaction is run on one table, the size of tables may significantly change.
    // Thus, they are sorted before each individual compaction and the smallest table is chosen.
    while (!table_tasks.empty()) {
        try {
            if (sort) {
                // Major compact smaller tables first, to increase chances of success if low on space.
                // Tables will be kept in descending order.
                std::ranges::sort(table_tasks, std::greater<>(), [&] (const table_tasks_info& tti) {
                    try {
                        return db.find_column_family(tti.ti.id).live_disk_space_used().on_disk;
                    } catch (const replica::no_such_column_family& e) {
                        return int64_t(-1);
                    }
                });
            }
            // Task responsible for the smallest table.
            current_task = table_tasks.back().task;
            table_tasks.pop_back();
            cv.broadcast();
            co_await current_task->done();
        } catch (...) {
            ex = std::current_exception();
            current_task = nullptr;
            cv.broken(ex);
            break;
        }
    }

    if (ex) {
        // Wait for all tasks even on failure.
        for (auto& tti: table_tasks) {
            co_await tti.task->done();
        }
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

struct keyspace_tasks_info {
    current_task_type task;
    sstring keyspace;
    std::vector<table_info> table_infos;

    keyspace_tasks_info(current_task_type t, sstring ks_name, std::vector<table_info> t_infos)
        : task(std::move(t))
        , keyspace(std::move(ks_name))
        , table_infos(std::move(t_infos))
    {}
};

future<> run_keyspace_tasks(replica::database& db, std::vector<keyspace_tasks_info> keyspace_tasks, seastar::condition_variable& cv, current_task_type& current_task, bool sort) {
    std::exception_ptr ex;

    // While compaction is run on one table, the size of tables may significantly change.
    // Thus, they are sorted before each individual compaction and the smallest keyspace is chosen.
    while (!keyspace_tasks.empty()) {
        try {
            if (sort) {
                // Major compact smaller tables first, to increase chances of success if low on space.
                // Tables will be kept in descending order.
                std::ranges::sort(keyspace_tasks, std::greater<>(), [&] (const keyspace_tasks_info& kti) {
                    try {
                        return std::accumulate(kti.table_infos.begin(), kti.table_infos.end(), int64_t(0), [&] (int64_t sum, const table_info& t) {
                            try {
                                sum += db.find_column_family(t.id).live_disk_space_used().on_disk;
                            } catch (const replica::no_such_column_family&) {
                                // ignore
                            }
                            return sum;
                        });
                    } catch (const replica::no_such_keyspace&) {
                        return int64_t(-1);
                    }
                });
            }
            // Task responsible for the smallest keyspace.
            current_task = keyspace_tasks.back().task;
            keyspace_tasks.pop_back();
            cv.broadcast();
            co_await current_task->done();
        } catch (...) {
            ex = std::current_exception();
            current_task = nullptr;
            cv.broken(ex);
            break;
        }
    }

    if (ex) {
        // Wait for all tasks even on failure.
        for (auto& kti: keyspace_tasks) {
            co_await kti.task->done();
        }
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
}

static future<uint64_t> get_table_task_workload(replica::database& db, std::string keyspace, const table_info& ti) {
    uint64_t bytes = 0;
    co_await run_on_table("find_compaction_task_progress", db, keyspace, ti, [&bytes] (replica::table& t) -> future<> {
        co_await t.parallel_foreach_compaction_group_view(coroutine::lambda([&bytes, &t] (compaction::compaction_group_view& view) -> future<> {
            bytes += co_await t.get_compaction_manager().get_candidates_size(view);
        }));
    });
    co_return bytes;
}

static future<uint64_t> get_shard_task_workload(replica::database& db, std::string keyspace, const std::vector<table_info>& tables) {
    uint64_t bytes = 0;
    for (const auto& ti : tables) {
        bytes += co_await get_table_task_workload(db, keyspace, ti);
    }
    co_return bytes;
}

static future<uint64_t> get_keyspace_task_workload(sharded<replica::database>& db, std::string keyspace, const std::vector<table_info>& tables) {
    return db.map_reduce0([keyspace = std::move(keyspace), &tables] (replica::database& local_db) {
        return get_shard_task_workload(local_db, keyspace, tables);
    }, uint64_t{0}, std::plus<uint64_t>{});
}

static std::vector<table_info> get_table_infos(const replica::database& db, const std::string& keyspace, const std::vector<sstring>& column_families) {
    std::vector<table_info> table_infos;
    table_infos.reserve(column_families.size());
    for (const auto& cf : column_families) {
        table_infos.push_back(table_info{
            .name = cf,
            .id = db.find_uuid(keyspace, cf)
        });
    }
    return table_infos;
}

static future<bool> maybe_flush_commitlog(sharded<replica::database>& db, bool force_flush) {
    // flush commitlog if
    // (a) force_flush == true (or)
    // (b) flush_all_tables_before_major > 0s and the configured seconds have elapsed since last all tables flush
    if (!force_flush) {
        auto interval = db.local().get_compaction_manager().flush_all_tables_before_major();
        if (interval <= 0s) {
            co_return false;
        }

        auto when = db_clock::now() - interval;
        if (co_await replica::database::get_all_tables_flushed_at(db) > when) {
            co_return false;
        }
    }

    co_await db.invoke_on_all([&] (replica::database& db) -> future<> {
        co_await db.flush_commitlog();
    });
    co_return true;
}

std::unordered_map<sstring, std::vector<table_info>> get_tables_by_keyspace(replica::database& db) {
    std::unordered_map<sstring, std::vector<table_info>> tables_by_keyspace;
    auto tables_meta = db.get_tables_metadata().get_column_families_copy();
    for (const auto& [table_id, t] : tables_meta) {
        const auto& ks_name = t->schema()->ks_name();
        const auto& table_name = t->schema()->cf_name();
        tables_by_keyspace[ks_name].emplace_back(table_name, table_id);
    }
    return tables_by_keyspace;
}

static future<> run_global_major_compaction(sharded<replica::database>& db, flush_mode fm, bool consider_only_existing_data, tasks::task_info task_info) {
    bool flushed_all_tables = false;
    if (fm == flush_mode::all_tables) {
        flushed_all_tables = co_await maybe_flush_commitlog(db, consider_only_existing_data);
    }

    auto tables_by_keyspace = get_tables_by_keyspace(db.local());
    seastar::condition_variable cv;
    current_task_type current_task;
    std::vector<keyspace_tasks_info> keyspace_tasks;
    flush_mode keyspace_fm = flushed_all_tables ? flush_mode::already_flushed : fm;
    compaction_turn turn{cv, current_task};
    auto& module = db.local().get_compaction_manager().get_task_manager_module();
    for (auto& [ks, table_infos] : tables_by_keyspace) {
        auto task = co_await module.start_major_keyspace_compaction(db, ks, table_infos, keyspace_fm, consider_only_existing_data, &turn, task_info);
        keyspace_tasks.emplace_back(std::move(task), ks, std::move(table_infos));
    }
    co_await run_keyspace_tasks(db.local(), keyspace_tasks, cv, current_task, false);
}

static future<std::optional<double>> get_global_major_compaction_workload(sharded<replica::database>& db) {
    uint64_t bytes = 0;
    auto tables_by_keyspace = get_tables_by_keyspace(db.local());
    for (const auto& [ks, table_infos] : tables_by_keyspace) {
        bytes += co_await get_keyspace_task_workload(db, ks, table_infos);
    }
    co_return bytes;
}

future<tasks::task_manager::task_ptr> task_manager_module::start_global_major_compaction(sharded<replica::database>& db, std::optional<flush_mode> fm, bool consider_only_existing_data) {
    auto flush = fm.value_or(flush_mode::all_tables);
    tasks::task_manager::task_builder task_builder{shared_from_this(), major_compaction_task_type};
    task_builder.set_sequence_number(new_sequence_number())
                .set_scope("global")
                .set_progress_units("bytes")
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_workload_fn([&db] () {
                    return get_global_major_compaction_workload(db);
                });
    return std::move(task_builder).build([&db, flush, consider_only_existing_data] (tasks::task_manager::task::impl& self) {
        return run_global_major_compaction(db, flush, consider_only_existing_data, self.info());
    });
}

static future<> run_major_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, flush_mode fm, bool consider_only_existing_data, compaction_turn* turn, tasks::task_info task_info) {
    co_await utils::get_local_injector().inject("compaction_major_keyspace_compaction_task_impl_run", utils::wait_for_message(10s));
    co_await utils::get_local_injector().inject("compaction_major_keyspace_compaction_task_impl_run_fail", [] (auto& handler) -> future<> {
        co_await handler.wait_for_message(std::chrono::steady_clock::now() + 60s);
        throw utils::injected_error("compaction_major_keyspace_compaction_task_impl_run_fail");
    });

    if (turn) {
        co_await wait_for_your_turn(turn->cv, turn->current_task, task_info.get_id());
    }

    bool flushed_all_tables = false;
    if (fm == flush_mode::all_tables) {
        flushed_all_tables = co_await maybe_flush_commitlog(db, consider_only_existing_data);
    }

    flush_mode shard_fm = flushed_all_tables ? flush_mode::already_flushed : fm;
    co_await db.invoke_on_all([&] (replica::database& local_db) -> future<> {
        auto& module = local_db.get_compaction_manager().get_task_manager_module();
        auto task = co_await module.start_shard_major_compaction(local_db, keyspace, *tables, shard_fm, consider_only_existing_data, task_info);
        co_await task->done();
    });

    utils::get_local_injector().inject("major_keyspace_compaction_task_impl_run_fail", [] () {
        throw std::runtime_error("Injected failure in major_keyspace_compaction_task_impl::run");
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_major_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, std::vector<table_info> table_infos, std::optional<flush_mode> fm, bool consider_only_existing_data, compaction_turn* turn, tasks::task_info parent_info) {
    auto flush = fm.value_or(flush_mode::all_tables);
    auto tables = make_lw_shared<std::vector<table_info>>(std::move(table_infos));
    tasks::task_manager::task_builder task_builder{shared_from_this(), major_compaction_task_type};
    task_builder.set_scope("keyspace")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_is_abortable(tasks::is_abortable{!parent_info})
                .set_is_user_task(tasks::is_user_task{!parent_info})
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_keyspace_task_workload(db, keyspace, *tables);
                });
    if (!parent_info) {
        task_builder.set_sequence_number(new_sequence_number());
    }
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), tables, flush, consider_only_existing_data, turn] (tasks::task_manager::task::impl& self) {
        return run_major_keyspace_compaction(db, keyspace, tables, flush, consider_only_existing_data, turn, self.info());
    });
}

static future<> run_shard_major_compaction(task_manager_module& module, replica::database& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, flush_mode fm, bool consider_only_existing_data, tasks::task_info task_info) {
    seastar::condition_variable cv;
    current_task_type current_task;
    compaction_turn turn{cv, current_task};
    std::vector<table_tasks_info> table_tasks;
    for (auto& ti : *tables) {
        table_tasks.emplace_back(co_await module.start_table_major_compaction(db, keyspace, ti, turn, fm, consider_only_existing_data, task_info), ti);
    }

    co_await run_table_tasks(db, std::move(table_tasks), cv, current_task, true);

    utils::get_local_injector().inject("shard_major_keyspace_compaction_task_impl_run_fail", [] () {
        throw std::runtime_error("Injected failure in shard_major_keyspace_compaction_task_impl::run");
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_shard_major_compaction(replica::database& db, std::string keyspace, const std::vector<table_info>& table_infos, flush_mode fm, bool consider_only_existing_data, tasks::task_info parent_info) {
    auto tables = make_lw_shared<std::vector<table_info>>(table_infos);
    tasks::task_manager::task_builder task_builder{shared_from_this(), major_compaction_task_type};
    task_builder.set_scope("shard")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_shard_task_workload(db, keyspace, *tables);
                });
    return std::move(task_builder).build([this, &db, keyspace = std::move(keyspace), tables, fm, consider_only_existing_data] (tasks::task_manager::task::impl& self) {
        return run_shard_major_compaction(*this, db, keyspace, tables, fm, consider_only_existing_data, self.info());
    });
}

static future<> run_table_major_compaction(replica::database& db, std::string keyspace, lw_shared_ptr<table_info> ti, compaction_turn& turn, flush_mode fm, bool consider_only_existing_data, tasks::task_info task_info) {
    co_await wait_for_your_turn(turn.cv, turn.current_task, task_info.get_id());
    // already_flushed only says that the database-wide flush is done; this table is still
    // flushed here, right before its compaction, so that the compaction's input set is as
    // complete as it is on any other path.
    replica::table::do_flush do_flush(fm != flush_mode::skip);
    co_await run_on_table("force_keyspace_compaction", db, keyspace, *ti, [task_info, do_flush, consider_only_existing_data] (replica::table& t) {
        return t.compact_all_sstables(task_info, do_flush, consider_only_existing_data);
    });

    utils::get_local_injector().inject("table_major_keyspace_compaction_task_impl_run_fail", [] () {
        throw std::runtime_error("Injected failure in table_major_keyspace_compaction_task_impl::run");
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_table_major_compaction(replica::database& db, std::string keyspace, const table_info& info, compaction_turn& turn, flush_mode fm, bool consider_only_existing_data, tasks::task_info parent_info) {
    auto ti = make_lw_shared<table_info>(info);
    tasks::task_manager::task_builder task_builder{shared_from_this(), major_compaction_task_type};
    task_builder.set_scope("table")
                .set_keyspace(keyspace)
                .set_table(ti->name)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, ti] () -> future<std::optional<double>> {
                    co_return co_await get_table_task_workload(db, keyspace, *ti);
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), ti, &turn, fm, consider_only_existing_data] (tasks::task_manager::task::impl& self) {
        return run_table_major_compaction(db, keyspace, ti, turn, fm, consider_only_existing_data, self.info());
    });
}

static future<> run_cleanup_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, flush_mode fm, tasks::task_info task_info) {
    co_await db.invoke_on_all([&] (replica::database& local_db) -> future<> {
        if (fm == flush_mode::all_tables) {
            co_await local_db.flush_commitlog();
        }
        auto& module = local_db.get_compaction_manager().get_task_manager_module();
        auto task = co_await module.start_shard_cleanup_compaction(local_db, keyspace, *tables, task_info);
        co_await task->done();
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_cleanup_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, const std::vector<table_info>& table_infos, flush_mode fm, tasks::is_user_task is_user_task) {
    auto tables = make_lw_shared<std::vector<table_info>>(table_infos);
    tasks::task_manager::task_builder task_builder{shared_from_this(), cleanup_compaction_task_type};
    task_builder.set_sequence_number(new_sequence_number())
                .set_scope("keyspace")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(is_user_task)
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_keyspace_task_workload(db, keyspace, *tables);
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), tables, fm] (tasks::task_manager::task::impl& self) {
        return run_cleanup_keyspace_compaction(db, keyspace, tables, fm, self.info());
    });
}

static future<> run_global_cleanup_compaction(sharded<replica::database>& db, tasks::task_info task_info) {
    co_await db.invoke_on_all([&] (replica::database& local_db) -> future<> {
        co_await local_db.flush_commitlog();
        // Local keyspaces do not require cleanup.
        // Keyspaces using tablets do not support cleanup.
        const auto keyspaces = db.local().get_non_local_vnode_based_strategy_keyspaces();
        co_await coroutine::parallel_for_each(keyspaces, [&] (const sstring& ks) -> future<> {
            std::vector<table_info> tables;
            const auto& cf_meta_data = local_db.find_keyspace(ks).metadata().get()->cf_meta_data();
            for (auto& [name, schema] : cf_meta_data) {
                tables.emplace_back(name, schema->id());
            }
            auto& module = local_db.get_compaction_manager().get_task_manager_module();
            auto task = co_await module.start_shard_cleanup_compaction(local_db, ks, tables, task_info);
            co_await task->done();
        });
    });
}

static future<std::optional<double>> get_global_cleanup_compaction_workload(sharded<replica::database>& db) {
    uint64_t bytes = 0;
    auto keyspaces = db.local().get_non_local_vnode_based_strategy_keyspaces();
    for (const auto& ks : keyspaces) {
        // The keyspace may have been dropped while the previous ones were being summed up.
        if (!db.local().has_keyspace(ks)) {
            continue;
        }
        std::vector<table_info> tables;
        const auto& cf_meta_data = db.local().find_keyspace(ks).metadata().get()->cf_meta_data();
        for (auto& [name, schema] : cf_meta_data) {
            tables.emplace_back(name, schema->id());
        }
        bytes += co_await get_keyspace_task_workload(db, ks, tables);
    }
    co_return bytes;
}

future<tasks::task_manager::task_ptr> task_manager_module::start_global_cleanup_compaction(sharded<replica::database>& db) {
    tasks::task_manager::task_builder task_builder{shared_from_this(), global_cleanup_compaction_task_type};
    task_builder.set_sequence_number(new_sequence_number())
                .set_scope("global")
                .set_progress_units("bytes")
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_workload_fn([&db] () {
                    return get_global_cleanup_compaction_workload(db);
                });
    return std::move(task_builder).build([&db] (tasks::task_manager::task::impl& self) {
        return run_global_cleanup_compaction(db, self.info());
    });
}

static future<> run_shard_cleanup_compaction(task_manager_module& module, replica::database& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, tasks::task_info task_info) {
    seastar::condition_variable cv;
    current_task_type current_task;
    compaction_turn turn{cv, current_task};
    std::vector<table_tasks_info> table_tasks;
    for (auto& ti : *tables) {
        table_tasks.emplace_back(co_await module.start_table_cleanup_compaction(db, keyspace, ti, turn, task_info), ti);
    }

    co_await run_table_tasks(db, std::move(table_tasks), cv, current_task, true);
}

future<tasks::task_manager::task_ptr> task_manager_module::start_shard_cleanup_compaction(replica::database& db, std::string keyspace, const std::vector<table_info>& table_infos, tasks::task_info parent_info) {
    auto tables = make_lw_shared<std::vector<table_info>>(table_infos);
    tasks::task_manager::task_builder task_builder{shared_from_this(), cleanup_compaction_task_type};
    task_builder.set_scope("shard")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_shard_task_workload(db, keyspace, *tables);
                });
    return std::move(task_builder).build([this, &db, keyspace = std::move(keyspace), tables] (tasks::task_manager::task::impl& self) {
        return run_shard_cleanup_compaction(*this, db, keyspace, tables, self.info());
    });
}

static future<> run_table_cleanup_compaction(replica::database& db, std::string keyspace, lw_shared_ptr<table_info> ti, compaction_turn& turn, tasks::task_info task_info) {
    co_await wait_for_your_turn(turn.cv, turn.current_task, task_info.get_id());
    // Note that we do not hold an effective_replication_map_ptr throughout
    // the cleanup operation, so the topology might change.
    // Since clenaup is an admin operation required for vnodes,
    // it is the responsibility of the system operator to not
    // perform additional incompatible range movements during cleanup.
    auto get_owned_ranges = [&] (std::string_view ks_name) -> future<owned_ranges_ptr> {
        const auto& erm = db.find_keyspace(ks_name).get_static_effective_replication_map();
        co_return compaction::make_owned_ranges_ptr(co_await db.get_keyspace_local_ranges(erm));
    };
    auto owned_ranges_ptr = co_await get_owned_ranges(keyspace);
    co_await run_on_table("force_keyspace_cleanup", db, keyspace, *ti, [&] (replica::table& t) {
        // skip the flush, as the keyspace cleanup compaction task should have done this.
        return t.perform_cleanup_compaction(owned_ranges_ptr, task_info, replica::table::do_flush::no);
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_table_cleanup_compaction(replica::database& db, std::string keyspace, const table_info& info, compaction_turn& turn, tasks::task_info parent_info) {
    auto ti = make_lw_shared<table_info>(info);
    tasks::task_manager::task_builder task_builder{shared_from_this(), cleanup_compaction_task_type};
    task_builder.set_scope("table")
                .set_keyspace(keyspace)
                .set_table(ti->name)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, ti] () -> future<std::optional<double>> {
                    co_return co_await get_table_task_workload(db, keyspace, *ti);
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), ti, &turn] (tasks::task_manager::task::impl& self) {
        return run_table_cleanup_compaction(db, keyspace, ti, turn, self.info());
    });
}

static future<> run_offstrategy_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, bool* needed, tasks::task_info task_info) {
    bool res = co_await db.map_reduce0([&] (replica::database& local_db) -> future<bool> {
        bool shard_needed = false;
        auto& module = local_db.get_compaction_manager().get_task_manager_module();
        auto task = co_await module.start_shard_offstrategy_compaction(local_db, keyspace, *tables, shard_needed, task_info);
        co_await task->done();
        co_return shard_needed;
    }, false, std::plus<bool>());
    if (needed) {
        *needed = res;
    }
}

future<tasks::task_manager::task_ptr> task_manager_module::start_offstrategy_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, std::vector<table_info> table_infos, bool* needed) {
    auto tables = make_lw_shared<std::vector<table_info>>(std::move(table_infos));
    tasks::task_manager::task_builder task_builder{shared_from_this(), offstrategy_compaction_task_type};
    task_builder.set_sequence_number(new_sequence_number())
                .set_scope("keyspace")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_keyspace_task_workload(db, keyspace, *tables);
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), tables, needed] (tasks::task_manager::task::impl& self) {
        return run_offstrategy_keyspace_compaction(db, keyspace, tables, needed, self.info());
    });
}

static future<> run_shard_offstrategy_compaction(task_manager_module& module, replica::database& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, bool& needed, tasks::task_info task_info) {
    seastar::condition_variable cv;
    current_task_type current_task;
    compaction_turn turn{cv, current_task};
    std::vector<table_tasks_info> table_tasks;
    for (auto& ti : *tables) {
        table_tasks.emplace_back(co_await module.start_table_offstrategy_compaction(db, keyspace, ti, turn, needed, task_info), ti);
    }

    co_await run_table_tasks(db, std::move(table_tasks), cv, current_task, false);
}

future<tasks::task_manager::task_ptr> task_manager_module::start_shard_offstrategy_compaction(replica::database& db, std::string keyspace, const std::vector<table_info>& table_infos, bool& needed, tasks::task_info parent_info) {
    auto tables = make_lw_shared<std::vector<table_info>>(table_infos);
    tasks::task_manager::task_builder task_builder{shared_from_this(), offstrategy_compaction_task_type};
    task_builder.set_scope("shard")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_shard_task_workload(db, keyspace, *tables);
                });
    return std::move(task_builder).build([this, &db, keyspace = std::move(keyspace), tables, &needed] (tasks::task_manager::task::impl& self) {
        return run_shard_offstrategy_compaction(*this, db, keyspace, tables, needed, self.info());
    });
}

static future<> run_table_offstrategy_compaction(replica::database& db, std::string keyspace, lw_shared_ptr<table_info> ti, compaction_turn& turn, bool& needed, tasks::task_info task_info) {
    co_await wait_for_your_turn(turn.cv, turn.current_task, task_info.get_id());
    co_await run_on_table("perform_keyspace_offstrategy_compaction", db, keyspace, *ti, [&needed, task_info] (replica::table& t) -> future<> {
        needed |= co_await t.perform_offstrategy_compaction(task_info);
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_table_offstrategy_compaction(replica::database& db, std::string keyspace, const table_info& info, compaction_turn& turn, bool& needed, tasks::task_info parent_info) {
    auto ti = make_lw_shared<table_info>(info);
    tasks::task_manager::task_builder task_builder{shared_from_this(), offstrategy_compaction_task_type};
    task_builder.set_scope("table")
                .set_keyspace(keyspace)
                .set_table(ti->name)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, ti] () -> future<std::optional<double>> {
                    co_return co_await get_table_task_workload(db, keyspace, *ti);
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), ti, &turn, &needed] (tasks::task_manager::task::impl& self) {
        return run_table_offstrategy_compaction(db, keyspace, ti, turn, needed, self.info());
    });
}

static future<> run_upgrade_sstables_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, bool exclude_current_version, tasks::task_info task_info) {
    co_await db.invoke_on_all([&] (replica::database& local_db) -> future<> {
        auto& module = local_db.get_compaction_manager().get_task_manager_module();
        auto task = co_await module.start_shard_upgrade_sstables_compaction(local_db, keyspace, *tables, exclude_current_version, task_info);
        co_await task->done();
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_upgrade_sstables_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, std::vector<table_info> table_infos, bool exclude_current_version) {
    auto tables = make_lw_shared<std::vector<table_info>>(std::move(table_infos));
    tasks::task_manager::task_builder task_builder{shared_from_this(), upgrade_sstables_compaction_task_type};
    task_builder.set_sequence_number(new_sequence_number())
                .set_scope("keyspace")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_keyspace_task_workload(db, keyspace, *tables);
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), tables, exclude_current_version] (tasks::task_manager::task::impl& self) {
        return run_upgrade_sstables_keyspace_compaction(db, keyspace, tables, exclude_current_version, self.info());
    });
}

static future<> run_shard_upgrade_sstables_compaction(task_manager_module& module, replica::database& db, std::string keyspace, lw_shared_ptr<std::vector<table_info>> tables, bool exclude_current_version, tasks::task_info task_info) {
    seastar::condition_variable cv;
    current_task_type current_task;
    compaction_turn turn{cv, current_task};
    std::vector<table_tasks_info> table_tasks;
    for (auto& ti : *tables) {
        table_tasks.emplace_back(co_await module.start_table_upgrade_sstables_compaction(db, keyspace, ti, turn, exclude_current_version, task_info), ti);
    }

    co_await run_table_tasks(db, std::move(table_tasks), cv, current_task, false);
}

future<tasks::task_manager::task_ptr> task_manager_module::start_shard_upgrade_sstables_compaction(replica::database& db, std::string keyspace, const std::vector<table_info>& table_infos, bool exclude_current_version, tasks::task_info parent_info) {
    auto tables = make_lw_shared<std::vector<table_info>>(table_infos);
    tasks::task_manager::task_builder task_builder{shared_from_this(), upgrade_sstables_compaction_task_type};
    task_builder.set_scope("shard")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, tables] () -> future<std::optional<double>> {
                    co_return co_await get_shard_task_workload(db, keyspace, *tables);
                });
    return std::move(task_builder).build([this, &db, keyspace = std::move(keyspace), tables, exclude_current_version] (tasks::task_manager::task::impl& self) {
        return run_shard_upgrade_sstables_compaction(*this, db, keyspace, tables, exclude_current_version, self.info());
    });
}

static future<> run_table_upgrade_sstables_compaction(replica::database& db, std::string keyspace, lw_shared_ptr<table_info> ti, compaction_turn& turn, bool exclude_current_version, tasks::task_info task_info) {
    co_await wait_for_your_turn(turn.cv, turn.current_task, task_info.get_id());
    auto get_owned_ranges = [&] (std::string_view keyspace_name) -> future<owned_ranges_ptr> {
        const auto& ks = db.find_keyspace(keyspace_name);
        if (ks.get_replication_strategy().is_per_table()) {
            co_return nullptr;
        }
        const auto& erm = ks.get_static_effective_replication_map();
        co_return compaction::make_owned_ranges_ptr(co_await db.get_keyspace_local_ranges(erm));
    };
    auto owned_ranges_ptr = co_await get_owned_ranges(keyspace);
    co_await run_on_table("upgrade_sstables", db, keyspace, *ti, [&] (replica::table& t) -> future<> {
        return t.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) -> future<> {
            auto lock_holder = co_await t.get_compaction_manager().get_incremental_repair_read_lock(ts, "upgrade_sstables_compaction");
            co_await t.get_compaction_manager().perform_sstable_upgrade(owned_ranges_ptr, ts, exclude_current_version, task_info);
        });
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_table_upgrade_sstables_compaction(replica::database& db, std::string keyspace, const table_info& info, compaction_turn& turn, bool exclude_current_version, tasks::task_info parent_info) {
    auto ti = make_lw_shared<table_info>(info);
    tasks::task_manager::task_builder task_builder{shared_from_this(), upgrade_sstables_compaction_task_type};
    task_builder.set_scope("table")
                .set_keyspace(keyspace)
                .set_table(ti->name)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, ti] () -> future<std::optional<double>> {
                    co_return co_await get_table_task_workload(db, keyspace, *ti);
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), ti, &turn, exclude_current_version] (tasks::task_manager::task::impl& self) {
        return run_table_upgrade_sstables_compaction(db, keyspace, ti, turn, exclude_current_version, self.info());
    });
}

static future<> run_scrub_sstables_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, lw_shared_ptr<std::vector<sstring>> column_families, compaction_type_options::scrub opts, compaction_stats* stats, tasks::task_info task_info) {
    auto res = co_await db.map_reduce0([&] (replica::database& local_db) -> future<compaction_stats> {
        compaction_stats shard_stats;
        auto& module = local_db.get_compaction_manager().get_task_manager_module();
        auto task = co_await module.start_shard_scrub_sstables_compaction(local_db, keyspace, *column_families, opts, shard_stats, task_info);
        co_await task->done();
        co_return shard_stats;
    }, compaction_stats{}, std::plus<compaction_stats>());
    if (stats) {
        *stats = res;
    }
}

future<tasks::task_manager::task_ptr> task_manager_module::start_scrub_sstables_keyspace_compaction(sharded<replica::database>& db, std::string keyspace, std::vector<sstring> column_families, compaction_type_options::scrub opts, compaction_stats* stats) {
    auto cfs = make_lw_shared<std::vector<sstring>>(std::move(column_families));
    tasks::task_manager::task_builder task_builder{shared_from_this(), scrub_sstables_compaction_task_type};
    task_builder.set_sequence_number(new_sequence_number())
                .set_scope("keyspace")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_workload_fn([&db, keyspace, cfs] () -> future<std::optional<double>> {
                    try {
                        auto table_infos = get_table_infos(db.local(), keyspace, *cfs);
                        co_return co_await get_keyspace_task_workload(db, keyspace, table_infos);
                    } catch (...) {
                        // The workload is unknown, e.g. if a table was dropped since the task was created.
                    }
                    co_return std::nullopt;
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), cfs, opts, stats] (tasks::task_manager::task::impl& self) {
        return run_scrub_sstables_keyspace_compaction(db, keyspace, cfs, opts, stats, self.info());
    });
}

static future<> run_shard_scrub_sstables_compaction(task_manager_module& module, replica::database& db, std::string keyspace, lw_shared_ptr<std::vector<sstring>> column_families, compaction_type_options::scrub opts, compaction_stats& stats, tasks::task_info task_info) {
    stats = co_await map_reduce(*column_families, [&] (sstring cfname) -> future<compaction_stats> {
        compaction_stats table_stats{};
        auto task = co_await module.start_table_scrub_sstables_compaction(db, keyspace, cfname, opts, table_stats, task_info);
        co_await task->done();
        co_return table_stats;
    }, compaction_stats{}, std::plus<compaction_stats>());
}

future<tasks::task_manager::task_ptr> task_manager_module::start_shard_scrub_sstables_compaction(replica::database& db, std::string keyspace, const std::vector<sstring>& column_families, compaction_type_options::scrub opts, compaction_stats& stats, tasks::task_info parent_info) {
    auto cfs = make_lw_shared<std::vector<sstring>>(column_families);
    tasks::task_manager::task_builder task_builder{shared_from_this(), scrub_sstables_compaction_task_type};
    task_builder.set_scope("shard")
                .set_keyspace(keyspace)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, cfs] () -> future<std::optional<double>> {
                    try {
                        auto table_infos = get_table_infos(db, keyspace, *cfs);
                        co_return co_await get_shard_task_workload(db, keyspace, table_infos);
                    } catch (...) {
                        // The workload is unknown, e.g. if a table was dropped since the task was created.
                    }
                    co_return std::nullopt;
                });
    return std::move(task_builder).build([this, &db, keyspace = std::move(keyspace), cfs, opts, &stats] (tasks::task_manager::task::impl& self) {
        return run_shard_scrub_sstables_compaction(*this, db, keyspace, cfs, opts, stats, self.info());
    });
}

static future<> run_table_scrub_sstables_compaction(replica::database& db, std::string keyspace, std::string table, compaction_type_options::scrub opts, compaction_stats& stats, tasks::task_info task_info) {
    auto& cm = db.get_compaction_manager();
    auto& cf = db.find_column_family(keyspace, table);
    co_await cf.parallel_foreach_compaction_group_view([&] (compaction::compaction_group_view& ts) mutable -> future<> {
        auto lock_holder = co_await cm.get_incremental_repair_read_lock(ts, "scrub_sstables_compaction");
        auto r = co_await cm.perform_sstable_scrub(ts, opts, task_info);
        stats += r.value_or(compaction_stats{});
    });
}

future<tasks::task_manager::task_ptr> task_manager_module::start_table_scrub_sstables_compaction(replica::database& db, std::string keyspace, std::string table, compaction_type_options::scrub opts, compaction_stats& stats, tasks::task_info parent_info) {
    tasks::task_manager::task_builder task_builder{shared_from_this(), scrub_sstables_compaction_task_type};
    task_builder.set_scope("table")
                .set_keyspace(keyspace)
                .set_table(table)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([&db, keyspace, table] () -> future<std::optional<double>> {
                    try {
                        table_info ti{
                            .name = table,
                            .id = db.find_uuid(keyspace, table)
                        };
                        co_return co_await get_table_task_workload(db, keyspace, ti);
                    } catch (...) {
                        // The workload is unknown, e.g. if a table was dropped since the task was created.
                    }
                    co_return std::nullopt;
                });
    return std::move(task_builder).build([&db, keyspace = std::move(keyspace), table = std::move(table), opts, &stats] (tasks::task_manager::task::impl& self) {
        return run_table_scrub_sstables_compaction(db, keyspace, table, opts, stats, self.info());
    });
}

static future<> run_table_reshaping_compaction(sharded<sstables::sstable_directory>& dir, sharded<replica::database>& db, std::string keyspace, std::string table, reshape_mode mode, compaction_sstable_creator_fn creator, std::function<bool (const sstables::shared_sstable&)> filter, tasks::task_info task_info) {
    auto start = std::chrono::steady_clock::now();
    auto total_size = co_await dir.map_reduce0([&] (sstables::sstable_directory& d) -> future<uint64_t> {
        uint64_t total_shard_size = 0;
        auto& compaction_module = db.local().get_compaction_manager().get_task_manager_module();
        auto task = co_await compaction_module.start_shard_reshaping_compaction(d, db, keyspace, table, mode, creator, filter, total_shard_size, task_info);
        co_await task->done();
        co_return total_shard_size;
    }, uint64_t(0), std::plus<uint64_t>());

    if (total_size > 0) {
        auto duration = std::chrono::duration_cast<std::chrono::duration<float>>(std::chrono::steady_clock::now() - start);
        dblog.info("Reshaped {} in {:.2f} seconds, {}", utils::pretty_printed_data_size(total_size), duration.count(), utils::pretty_printed_throughput(total_size, duration));
    }
}

future<tasks::task_manager::task_ptr> task_manager_module::start_table_reshaping_compaction(sharded<sstables::sstable_directory>& dir, sharded<replica::database>& db, std::string keyspace, std::string table, reshape_mode mode, compaction_sstable_creator_fn creator, std::function<bool (const sstables::shared_sstable&)> filter) {
    tasks::task_manager::task_builder task_builder{shared_from_this(), reshaping_compaction_task_type};
    task_builder.set_sequence_number(new_sequence_number())
                .set_scope("table")
                .set_keyspace(keyspace)
                .set_table(table)
                .set_progress_units("bytes")
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal::no)
                .set_is_user_task(tasks::is_user_task::no);
    return std::move(task_builder).build([&dir, &db, keyspace = std::move(keyspace), table = std::move(table), mode, creator = std::move(creator), filter = std::move(filter)] (tasks::task_manager::task::impl& self) {
        return run_table_reshaping_compaction(dir, db, keyspace, table, mode, creator, filter, self.info());
    });
}

static future<> reshape_compaction_group(compaction::compaction_group_view& t, std::unordered_set<sstables::shared_sstable>& sstables_in_cg, replica::column_family& table, sstables::sstable_directory& dir, reshape_mode mode, const compaction_sstable_creator_fn& creator, const std::function<bool (const sstables::shared_sstable&)>& filter, uint64_t& total_shard_size, const tasks::task_info& info) {

    while (true) {
        auto reshape_candidates = sstables_in_cg
                | std::views::filter([&filter] (const auto& sst) {
            return filter(sst);
        }) | std::ranges::to<std::vector>();
        if (reshape_candidates.empty()) {
            break;
        }
        // all sstables were found in the same sstable_directory instance, so they share the same underlying storage.
        auto& storage = reshape_candidates.front()->get_storage();
        auto cfg = co_await make_reshape_config(storage, mode);
        auto desc = table.get_compaction_strategy().get_reshaping_job(std::move(reshape_candidates), table.schema(), cfg);
        if (desc.sstables.empty()) {
            break;
        }

        if (!total_shard_size) {
            dblog.info("Table {}.{} with compaction strategy {} found SSTables that need reshape. Starting reshape process", table.schema()->ks_name(), table.schema()->cf_name(), table.get_compaction_strategy().name());
        }

        uint64_t reshaped_size = 0;
        std::vector<sstables::shared_sstable> sstlist;
        for (auto& sst : desc.sstables) {
            reshaped_size += sst->data_size();
            sstlist.push_back(sst);
        }

        desc.creator = creator;

        try {
            co_await table.get_compaction_manager().run_custom_job(t, compaction_type::Reshape, "Reshape compaction", [&dir, sstlist = std::move(sstlist), desc = std::move(desc), &sstables_in_cg, &t] (compaction_data& info, compaction_progress_monitor& progress_monitor) mutable -> future<> {
                co_await utils::get_local_injector().inject("reshape_compaction_group_before_compact",
                    utils::wait_for_message(std::chrono::minutes{5}));
                compaction_result result = co_await compact_sstables(std::move(desc), info, t, progress_monitor);
                // update the sstables_in_cg set with new sstables and remove the reshaped ones
                for (auto& sst : sstlist) {
                    sstables_in_cg.erase(sst);
                }
                sstables_in_cg.insert(result.new_sstables.begin(), result.new_sstables.end());
                // remove the reshaped sstables from the sstable directory and collect the new ones
                co_await dir.remove_unshared_sstables(std::move(sstlist));
                co_await dir.collect_output_unshared_sstables(std::move(result.new_sstables), sstables::sstable_directory::can_be_remote::no);
            }, info, throw_if_stopping::yes);
        } catch (compaction::compaction_stopped_exception& e) {
            dblog.info("Table {}.{} with compaction strategy {} had reshape successfully aborted.", table.schema()->ks_name(), table.schema()->cf_name(), table.get_compaction_strategy().name());
            throw;
        } catch (...) {
            dblog.error("Reshape failed for Table {}.{} with compaction strategy {} due to {:t}", table.schema()->ks_name(), table.schema()->cf_name(), table.get_compaction_strategy().name(), std::current_exception());
            break;
        }

        // reshape succeeded - update the total reshaped size
        total_shard_size += reshaped_size;

        co_await coroutine::maybe_yield();
    }
}

static future<> run_shard_reshaping_compaction(sstables::sstable_directory& dir, sharded<replica::database>& db, std::string keyspace, std::string table_name, reshape_mode mode, compaction_sstable_creator_fn creator, std::function<bool (const sstables::shared_sstable&)> filter, uint64_t& total_shard_size, tasks::task_info task_info) {
    auto& table = db.local().find_column_family(keyspace, table_name);
    auto holder = table.async_gate().hold();

    std::unordered_map<compaction::compaction_group_view*, std::unordered_set<sstables::shared_sstable>> sstables_grouped_by_compaction_group;
    for (auto& sstable : dir.get_unshared_local_sstables()) {
        auto& t = table.compaction_group_view_for_sstable(sstable);
        sstables_grouped_by_compaction_group[&t].insert(sstable);
    }

    // reshape sstables individually within the compaction groups
    for (auto& sstables_in_cg : sstables_grouped_by_compaction_group) {
        auto lock_holder = co_await table.get_compaction_manager().get_incremental_repair_read_lock(*sstables_in_cg.first, "reshaping_compaction");
        try {
            co_await reshape_compaction_group(*sstables_in_cg.first, sstables_in_cg.second, table, dir, mode, creator, filter, total_shard_size, task_info);
        } catch (compaction::compaction_stopped_exception&) {
            break;
        }
    }
}

future<tasks::task_manager::task_ptr> task_manager_module::start_shard_reshaping_compaction(sstables::sstable_directory& dir, sharded<replica::database>& db, std::string keyspace, std::string table, reshape_mode mode, compaction_sstable_creator_fn creator, std::function<bool (const sstables::shared_sstable&)> filter, uint64_t& total_shard_size, tasks::task_info parent_info) {
    tasks::task_manager::task_builder task_builder{shared_from_this(), reshaping_compaction_task_type};
    task_builder.set_scope("shard")
                .set_keyspace(keyspace)
                .set_table(table)
                .set_progress_units("bytes")
                .set_parent_info(parent_info);
    return std::move(task_builder).build([&dir, &db, keyspace = std::move(keyspace), table = std::move(table), mode, creator = std::move(creator), filter = std::move(filter), &total_shard_size] (tasks::task_manager::task::impl& self) {
        return run_shard_reshaping_compaction(dir, db, keyspace, table, mode, creator, filter, total_shard_size, self.info());
    });
}

static future<> run_table_resharding_compaction(sharded<sstables::sstable_directory>& dir, sharded<replica::database>& db, std::string keyspace, std::string table, compaction_sstable_creator_fn creator, compaction::owned_ranges_ptr owned_ranges_ptr, bool vnodes_resharding, std::optional<uint64_t>& expected_workload, tasks::task_info task_info) {
    auto groups = co_await collect_all_shared_sstables(dir, db, keyspace, table, owned_ranges_ptr);
    if (groups.empty()) {
        // The directory of an sstable state might not even exist, so its free space can't be queried.
        expected_workload = 0;
        co_return;
    }

    auto space_overhead = dir.local().state() == sstables::sstable_state::upload ? online_reshard_target_space_overhead : reshard_target_space_overhead;
    uint64_t max_job_size = co_await free_space_per_shard(dir.local().get_storage()) * space_overhead;
    auto max_sstables_per_job = db.local().find_column_family(keyspace, table).schema()->max_compaction_threshold();
    uint64_t total_bytes_on_disk = 0;
    for (const auto& [_, ssts] : groups) {
        total_bytes_on_disk += std::ranges::fold_left(ssts | std::views::transform(&sstables::foreign_sstable_open_info::bytes_on_disk), uint64_t(0), std::plus{});
    }
    auto fair_share = (total_bytes_on_disk + this_smp_shard_count() - 1) / this_smp_shard_count();
    reshard_jobs jobs;
    for (auto& [_, ssts] : groups) {
        std::ranges::move(co_await make_reshard_jobs(std::move(ssts), max_job_size, max_sstables_per_job, fair_share), std::back_inserter(jobs));
    }
    dblog.debug("Resharding {}.{} in {} jobs, each limited to {} and {} sstables", keyspace, table, jobs.size(),
            utils::pretty_printed_data_size(max_job_size), max_sstables_per_job);
    auto destinations = co_await distribute_reshard_jobs(std::move(jobs));

    uint64_t total_size = std::ranges::fold_left(destinations | std::views::transform(std::mem_fn(&replica::reshard_shard_descriptor::size)), uint64_t(0), std::plus{});
    expected_workload = total_size;

    auto start = std::chrono::steady_clock::now();
    dblog.info("Resharding {} for {}.{}", utils::pretty_printed_data_size(total_size), keyspace, table);

    co_await db.invoke_on_all(coroutine::lambda([&] (replica::database& local_db) -> future<> {
        auto& compaction_module = local_db.get_compaction_manager().get_task_manager_module();
        // make shard-local copy of owned_ranges
        compaction::owned_ranges_ptr local_owned_ranges_ptr;
        if (owned_ranges_ptr) {
            local_owned_ranges_ptr = make_lw_shared<const dht::token_range_vector>(*owned_ranges_ptr);
        }
        auto task = co_await compaction_module.start_shard_resharding_compaction(dir, local_db, keyspace, table, creator, std::move(local_owned_ranges_ptr), vnodes_resharding, destinations, task_info);
        co_await task->done();
    }));

    auto duration = std::chrono::duration_cast<std::chrono::duration<float>>(std::chrono::steady_clock::now() - start);
    dblog.info("Resharded {} for {}.{} in {:.2f} seconds, {}", utils::pretty_printed_data_size(total_size), keyspace, table, duration.count(), utils::pretty_printed_throughput(total_size, duration));
}

future<tasks::task_manager::task_ptr> task_manager_module::start_table_resharding_compaction(sharded<sstables::sstable_directory>& dir, sharded<replica::database>& db, std::string keyspace, std::string table, compaction_sstable_creator_fn creator, compaction::owned_ranges_ptr owned_ranges_ptr, bool vnodes_resharding, tasks::task_info parent_info) {
    // The action finds out the workload once it has distributed the sstables among the shards.
    auto expected_workload = make_lw_shared<std::optional<uint64_t>>();
    tasks::task_manager::task_builder task_builder{shared_from_this(), resharding_compaction_task_type};
    task_builder.set_scope("table")
                .set_keyspace(keyspace)
                .set_table(table)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_is_abortable(tasks::is_abortable{!parent_info})
                .set_is_user_task(tasks::is_user_task::no)
                .set_workload_fn([expected_workload] () -> future<std::optional<double>> {
                    co_return *expected_workload;
                });
    if (!parent_info) {
        task_builder.set_sequence_number(new_sequence_number());
    }
    return std::move(task_builder).build([&dir, &db, keyspace = std::move(keyspace), table = std::move(table), creator = std::move(creator), owned_ranges_ptr = std::move(owned_ranges_ptr), vnodes_resharding, expected_workload] (tasks::task_manager::task::impl& self) {
        return run_table_resharding_compaction(dir, db, keyspace, table, creator, owned_ranges_ptr, vnodes_resharding, *expected_workload, self.info());
    });
}

static future<> run_shard_resharding_compaction(sharded<sstables::sstable_directory>& dir, replica::database& db, std::string keyspace, std::string table_name, compaction_sstable_creator_fn creator, compaction::owned_ranges_ptr local_owned_ranges_ptr, bool vnodes_resharding, std::vector<replica::reshard_shard_descriptor>& destinations, tasks::task_info task_info) {
    auto& table = db.find_column_family(keyspace, table_name);
    auto jobs = std::move(destinations[this_shard_id()].jobs);
    co_await reshard(dir.local(), std::move(jobs), table, creator, std::move(local_owned_ranges_ptr), vnodes_resharding, task_info);
    co_await dir.local().move_foreign_sstables(dir);
}

future<tasks::task_manager::task_ptr> task_manager_module::start_shard_resharding_compaction(sharded<sstables::sstable_directory>& dir, replica::database& db, std::string keyspace, std::string table, compaction_sstable_creator_fn creator, compaction::owned_ranges_ptr local_owned_ranges_ptr, bool vnodes_resharding, std::vector<replica::reshard_shard_descriptor>& destinations, tasks::task_info parent_info) {
    tasks::task_manager::task_builder task_builder{shared_from_this(), resharding_compaction_task_type};
    task_builder.set_scope("shard")
                .set_keyspace(keyspace)
                .set_table(table)
                .set_progress_units("bytes")
                .set_parent_info(parent_info)
                .set_workload_fn([workload = destinations[this_shard_id()].size()] () -> future<std::optional<double>> {
                    co_return workload;
                });
    return std::move(task_builder).build([&dir, &db, keyspace = std::move(keyspace), table = std::move(table), creator = std::move(creator), local_owned_ranges_ptr = std::move(local_owned_ranges_ptr), vnodes_resharding, &destinations] (tasks::task_manager::task::impl& self) {
        return run_shard_resharding_compaction(dir, db, keyspace, table, creator, local_owned_ranges_ptr, vnodes_resharding, destinations, self.info());
    });
}

}

auto fmt::formatter<compaction::flush_mode>::format(compaction::flush_mode fm, fmt::format_context& ctx) const -> decltype(ctx.out()) {
    std::string_view name;
    switch (fm) {
    using enum compaction::flush_mode;
    case skip:
        name = "skip";
        break;
    case already_flushed:
        name = "already_flushed";
        break;
    case compacted_tables:
        name = "compacted_tables";
        break;
    case all_tables:
        name = "all_tables";
        break;
    }
    return fmt::format_to(ctx.out(), "{}", name);
}
