/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <set>
#include <unordered_map>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/noncopyable_function.hh>

#include "db/pitr/replay.hh"
#include "db_clock.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "service/migration_listener.hh"
#include "tasks/task_manager.hh"
#include "utils/observable.hh"

/// Restores of tables to a point in time: their state, how one is started, and
/// how it is run until it ends.
///
/// A restore fills a new table with the data that another table had at the
/// requested time. start_restore() only writes to group0 what to do: it creates
/// the new table, which can't be used yet, and adds a row to
/// system.table_restores. Then the group0 leader runs the restore (see
/// restorer): in the end it makes the table ready, or drops it if there was an
/// error, and writes the result in the same row. All this state is in group0,
/// so if the leader changes, the new one runs the restores that didn't end.
///
/// Restoring the data itself, which all the nodes do together, is in replay.hh.

namespace auth {
class service;
}

namespace cql3 {
class query_processor;
}

namespace service {
class group0_batch;
class migration_manager;
class raft_group0;
class storage_service;
}

namespace db::pitr {

/// A restore of a table to a point in time: a row of system.table_restores,
/// which isn't specific to this kind of restore.
///
/// The code that runs a restore must check that the row is still about the same
/// `table`, and not only about the same name. If the user drops the table and
/// restores again into the same name, the new restore replaces the row, perhaps
/// before the leader stopped running the first restore.
struct restore {
    enum class status {
        // The table exists, but can't be used yet.
        restoring,
        // The table is ready.
        done,
        // There was an error. The table was dropped.
        failed,
        // The user dropped the table before the restore ended, or aborted the
        // task. The table was dropped.
        aborted,
    };

    status state;
    // Why it failed or was aborted.
    sstring error;
    // What may be wrong with the restored data, one line for each problem.
    sstring warnings;
    // The restored table.
    sstring keyspace_name;
    sstring table_name;
    table_id table;
    // The table whose backup is restored.
    sstring source_keyspace_name;
    sstring source_table_name;
    table_id source_table;
    // Writes with a timestamp until this one, inclusive, are restored.
    api::timestamp_type restore_timestamp;
    db_clock::time_point start_time;
    db_clock::time_point end_time;
};

/// Adds to `mc` the mutations that start to restore the table
/// `source_keyspace_name.source_table_name` into a new table: they create the
/// table and register the restore. Later, the group0 leader runs it (see
/// restorer). `restore_timestamp` is nullopt for the latest possible time; the
/// returned restore has the time that was chosen. Throws if there can be no
/// such restore, for example if the new table exists.
///
/// Doesn't check permissions.
future<restore> start_restore(cql3::query_processor& qp, sstring source_keyspace_name, sstring source_table_name,
        sstring keyspace_name, sstring table_name, std::optional<api::timestamp_type> restore_timestamp, service::group0_batch& mc);

/// The tables that other tables are being restored from now, on this node's
/// knowledge. They may have been dropped.
future<std::vector<table_id>> restore_sources(cql3::query_processor& qp);

/// Runs the restores. Only shard 0 of the group0 leader does this. The state of
/// the restores is in group0, so when the leader changes, the new one continues
/// them. The other shards only have the module of the task manager. See
/// docs/dev/point-in-time-recovery.md.
class restorer final : private service::migration_listener::empty_listener {
public:
    restorer(cql3::query_processor& qp, service::migration_manager& mm, service::raft_group0& group0, const auth::service& auth,
            sharded<replayer>& replayer, service::storage_service& ss, tasks::task_manager& tm);
    ~restorer();

    future<> start_coordinator();
    future<> stop();

    // The restore of this table, if it is running or ended lately.
    future<std::optional<restore>> find(table_id table);
    // Waits until the restore ends. Can be called on every node.
    future<> wait(table_id table, abort_source& as);
    // Stops the restore and drops its table. Can be called on every node.
    // Does nothing if the restore already ended, or if its table is ready.
    future<> abort(table_id table);
    // The restores that are running or ended lately.
    future<std::vector<restore>> list();

private:
    // migration_listener. A restore starts with the creation of its table, and
    // ends if its table is dropped.
    void on_create_column_family(const sstring& ks_name, const sstring& cf_name) override;
    void on_update_column_family(const sstring& ks_name, const sstring& cf_name, bool columns_changed) override;
    void on_drop_column_family(const sstring& ks_name, const sstring& cf_name) override;
    // The command that drops a table also deletes its backup periods.
    void on_before_drop_column_family(const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) override;
    void on_before_drop_keyspace(const sstring& ks_name, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) override;

    void wake_up() noexcept;
    future<> coordinator_fiber();
    // Runs the restores that aren't running, and stops those that should not.
    future<> update_running();
    // Runs the restore until it ends, or until `as` is aborted.
    future<> run(restore r, abort_source& as);
    future<> replay(const restore& r, replayer::progress& progress, abort_source& as);
    // Adds these to what the users see in the state of the restore.
    future<> add_warnings(const restore& r, const std::set<sstring>& warnings, abort_source& as);
    enum class restore_result {
        success,
        failure,
        // The user aborted the task.
        aborted,
        // There is no table.
        dropped,
    };
    // Makes the table an ordinary table, and waits until all the live nodes
    // know this.
    future<> make_table_ready(const restore& r, abort_source& as);
    // Ends the restore, unless it already ended. If it failed or was aborted,
    // also drops the table, and `error` says why. But does nothing if this
    // happened after the table was made ready. Returns false if the result was
    // `dropped`, but there is a table.
    future<bool> end(const restore& r, restore_result result, sstring error, abort_source& as);
    // The current state of the restore, or nullopt if it ended. Called with a
    // group0 guard.
    future<std::optional<restore>> find_unended(const restore& r);
    future<> commit(service::group0_batch mc, const restore& r, std::string_view what, abort_source& as);

    cql3::query_processor& _qp;
    service::migration_manager& _mm;
    service::raft_group0& _group0;
    const auth::service& _auth;
    replayer& _replayer;
    service::storage_service& _ss;
    tasks::task_manager::module_ptr _task_module;

    bool _is_leader = false;
    std::optional<utils::observer<bool>> _leadership_observer;
    // Something may have changed since update_running() began.
    bool _update_needed = true;
    condition_variable _changed;
    // The running restores, by the ids of the restored tables.
    std::unordered_map<table_id, abort_source> _running;
    abort_source _as;
    gate _gate;
    future<> _coordinator_fiber = make_ready_future<>();
};

}
