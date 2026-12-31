/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/base_cut.hh"

#include <algorithm>

#include <seastar/core/coroutine.hh>
#include <seastar/core/smp.hh>

#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "db/commitlog/commitlog.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/restore_mark.hh"
#include "replica/database.hh"

namespace db::pitr {

utils::chunked_vector<table_id> tables_to_cut(const replica::database& db, const cluster_config_manager& ccm,
        const std::unordered_set<table_id>& tables) {
    namespace reg = cluster_config_registry;
    static const auto& opt = *reg::find(reg::option_name::continuous_backup_enabled);
    utils::chunked_vector<table_id> ret;
    for (const auto& id : tables) {
        const auto table = db.get_tables_metadata().get_table_if_exists(id);
        if (!table) {
            continue;
        }
        const auto s = table->schema();
        if (ccm.resolve_boolean_config(opt, {.keyspace_name = s->ks_name(), .table_name = s->cf_name()})
                && !unsupported_reason(*db.find_keyspace(s->ks_name()).metadata(), *s)
                && !is_being_restored(*s)) {
            ret.push_back(id);
        }
    }
    return ret;
}

bool commitlog_cut::has(replay_position position) const {
    const auto shard = position.shard_id();
    if (shard < positions.size()) {
        return position <= positions[shard];
    }
    // The ids of segments are larger after each restart than those of all the
    // shards before it. So what this shard wrote in an earlier run is not after
    // any of the positions, and what it wrote in a later run is after all of
    // them.
    return std::ranges::any_of(positions, [&] (const replay_position& p) { return position.base_id() <= p.base_id(); });
}

future<commitlog_cut> cut_commitlog(sharded<replica::database>& db, table_id id) {
    commitlog_cut cut;
    // Before the positions. Otherwise, a later write could be archived between
    // them, in an earlier object.
    cut.first_object = co_await db.invoke_on(0, [] (replica::database& db) {
        auto* archiver = db.commitlog() ? db.commitlog()->archiver() : nullptr;
        return archiver ? archiver->first_object_of_new_entries() : make_ready_future<std::optional<uint64_t>>();
    });
    cut.positions.resize(this_smp_shard_count());
    co_await db.invoke_on_all([&] (replica::database& db) -> future<> {
        auto& table = db.find_column_family(id);
        auto* log = table.commitlog();
        if (!log) {
            throw std::runtime_error(fmt::format("Table {}.{} has no commitlog", table.schema()->ks_name(), table.schema()->cf_name()));
        }
        // A write enters write_in_progress() before it is added to the
        // commitlog, and leaves it after it is in the memtable. There is no
        // preemption between these two lines, so each write either entered
        // before both, and is waited for, or enters after both, and then its
        // position is after the cut.
        const auto position = log->cut_position();
        auto earlier_writes = table.await_pending_writes();
        co_await std::move(earlier_writes);
        // Otherwise, after the node restarts with a clock that was set back, new
        // writes might have positions before the cut, and a restore would skip
        // them.
        co_await log->never_reuse_ids();
        cut.positions[this_shard_id()] = position;
    });
    co_return cut;
}

}
