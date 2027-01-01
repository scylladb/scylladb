/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/noncopyable_function.hh>

#include "db/pitr/base.hh"
#include "db/pitr/pitr.hh"
#include "db/pitr/replay.hh"
#include "db/pitr/schema_history.hh"
#include "db_clock.hh"
#include "exceptions/exceptions.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "service/migration_listener.hh"
#include "tasks/task_manager.hh"
#include "utils/observable.hh"
#include "utils/rjson.hh"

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

namespace data_dictionary {
class keyspace_metadata;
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
        // The user dropped the table before the restore ended, or aborted the
        // task. The table was dropped.
        aborted,
    };

    status state;
    // Why it was aborted. If it is still running but stuck now, what it is
    // waiting for and since when.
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
    // If set, writes with this timestamp or an earlier one are not restored,
    // because the table was truncated then. See backup_period::older_writes_until.
    std::optional<api::timestamp_type> restore_after;
    // The base that the restore begins with, or empty if it uses only the
    // archived commitlog.
    sstring base_name;
    db_clock::time_point start_time;
    db_clock::time_point end_time;
};

/// The backup of a table can't restore it to any time, for example because
/// continuous backup isn't enabled.
struct backup_unavailable_exception : public exceptions::invalid_request_exception {
    using invalid_request_exception::invalid_request_exception;
};

/// The table can be restored, but not to the requested time.
struct invalid_restore_time_exception : public exceptions::invalid_request_exception {
    using invalid_request_exception::invalid_request_exception;
};

/// What a restore will do, as plan_restore() decided.
struct restore_plan {
    table_id source_table;
    // The time to restore to.
    api::timestamp_type until;
    // The start of the period, in the backup of the source, that has this time.
    api::timestamp_type period_start;
    // See restore::restore_after.
    std::optional<api::timestamp_type> after;
    // The base to begin with. Without it, the period began with an empty table.
    std::optional<base_summary> from_base;
    // What may be wrong with the restored data.
    std::vector<sstring> warnings;
};

/// start_restore() needs a new plan: it didn't get any, or the backup of the
/// source changed since it was made.
struct restore_plan_needed : public std::runtime_error {
    restore_plan_needed() : std::runtime_error("the restore should be planned again, because the backup of the table changed") {}
};

/// Decides how to restore this table to this time, or to the latest possible
/// time if it is nullopt. Throws if it can't be restored to this time.
///
/// If several tables had this name, each after the previous was dropped, the one
/// that existed at this time is restored. Without a time, it is the one that
/// exists now, or if there is none, the last one, as it was just before it was
/// dropped.
///
/// This is separate from start_restore() because it reads the object storage,
/// which may take long, so it must not be done with a group0 guard. The caller
/// should first call start_restore() without a plan, to check everything else.
/// When it throws restore_plan_needed, the caller should release the guard,
/// call this function, and try again.
///
/// `base_name` is the base to begin with, if the user chose it.
future<restore_plan> plan_restore(cql3::query_processor& qp, const sstring& source_keyspace_name, const sstring& source_table_name,
        std::optional<api::timestamp_type> restore_timestamp, abort_source& as, const std::optional<sstring>& base_name = {});

/// The last definition of the table that this plan restores: the current one, or
/// if it was dropped, from just before that. Throws restore_plan_needed if it
/// can't be found, because something changed since the plan was made.
future<table_definition> find_last_definition(cql3::query_processor& qp, const sstring& source_keyspace_name, const sstring& source_table_name,
        const restore_plan& plan);

/// What start_restore() needs to know to restore an Alternator table.
struct alternator_target {
    // Each Alternator table has its own keyspace. This one is created with the
    // table, unless a keyspace with this name exists.
    lw_shared_ptr<data_dictionary::keyspace_metadata> keyspace;
    // The tags that the new table will have.
    std::map<sstring, sstring> tags;
    // The indexes that the new table will have, in the format of
    // alternator::describe_indexes(). They are created and built after the data
    // is restored: until then, each write that is restored would also need to
    // update them. Vector indexes are added to the table when it becomes ready.
    rjson::value indexes;
};

/// The names that the user chose for the user-defined types, indexes and
/// materialized views that are restored with a CQL table. Without a choice, they
/// are all restored, with the names that start_restore() decides.
struct restored_names {
    // By the name that it had in the source, the new name, or nullopt to not
    // restore it. The name "*" is for all those that are not in the map, and a
    // "*" in a new name stands for the old name.
    using map = std::map<sstring, std::optional<sstring>>;
    map types;
    map indexes;
    map views;
};

/// Adds to `mc` the mutations that start to restore the table
/// `source_keyspace_name.source_table_name` into a new table: they create the
/// table and register the restore. Later, the group0 leader runs it (see
/// restorer). Throws if there can be no such restore, for example if the new
/// table exists, and restore_plan_needed as explained above. `alternator` is
/// needed if the tables are Alternator's, and must be nullptr if they are not.
/// Throws also if a name in `names` can't be used, for example if the source had
/// no such view at the time to restore to, or the new name is taken.
///
/// The new table gets the schema that the source had at the time to restore to.
/// But an Alternator table gets its last schema, as in DynamoDB.
///
/// Doesn't check permissions.
future<restore> start_restore(cql3::query_processor& qp, sstring source_keyspace_name, sstring source_table_name,
        sstring keyspace_name, sstring table_name, const std::optional<restore_plan>& plan, service::group0_batch& mc,
        const alternator_target* alternator = nullptr, const restored_names& names = {});

/// The times that a table can be restored to, both included. There may be times
/// between them that it can't be restored to: from when continuous backup was
/// disabled, or sstables were loaded into the table, until the next base.
struct restorable_times {
    // When the backup that has these times began. It is before `earliest` if the
    // table had data then, or if this was before the retention period.
    api::timestamp_type backup_start;
    api::timestamp_type earliest;
    api::timestamp_type latest;
};

/// The times that the table can be restored to now, for showing them to users.
/// `settings` are the settings of the table.
/// Returns nullopt if it can't be restored to any time.
future<std::optional<restorable_times>> find_restorable_times(cql3::query_processor& qp, const schema& s, const table_settings& settings);

/// A table that has continuous backup, or can be restored because it had it.
struct restorable_table {
    sstring keyspace_name;
    sstring table_name;
    table_id table;
    // All the times that it can be restored to, from the oldest. Empty if there
    // are none.
    std::vector<restorable_times> ranges;
    // Since when its backup is kept. Two tables with the same name and ID have
    // different times.
    api::timestamp_type backup_start;
    // When it was dropped, if it was.
    std::optional<api::timestamp_type> dropped;
};

/// Those of the tables that have a continuous backup whose names pass the
/// filter. Tables that were dropped, or whose continuous backup was disabled,
/// are listed only if they can be restored. Several tables may have the same
/// name, and even the same ID.
future<std::vector<restorable_table>> list_restorable_tables(cql3::query_processor& qp,
        std::function<bool(const sstring& keyspace_name, const sstring& table_name)> filter);

/// The last restore into a table with this name, if it is running or ended
/// lately. Its table may have been dropped, and may not be the one that has
/// this name now.
future<std::optional<restore>> find_restore(cql3::query_processor& qp, const sstring& keyspace_name, const sstring& table_name);

/// The indexes that this Alternator table, which is being restored, will have:
/// alternator_target::indexes.
rjson::value indexes_after_restore(const schema& s);

/// The names of the views of these indexes. The views may not exist yet, but the
/// user that started the restore already has permissions on them. So whoever
/// drops the table needs to revoke these permissions. Empty for a table that
/// isn't an Alternator table that is being restored.
std::vector<sstring> index_views_after_restore(const schema& s);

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

    // Starts to restore a table, like the CQL statement RESTORE TABLE and like
    // Alternator's RestoreTableToPointInTime, and returns after all the live
    // nodes know about it. Must be called on shard 0. Doesn't check permissions,
    // and doesn't grant any on the new table. Throws an
    // exceptions::request_validation_exception if the table can't be restored.
    // `base_name` is the base to begin with, if the user chose it.
    future<restore> start(sstring source_keyspace_name, sstring source_table_name, sstring keyspace_name, sstring table_name,
            std::optional<api::timestamp_type> restore_timestamp, std::optional<sstring> base_name);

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
    // A command that changes or drops a table also records what a restore will
    // need to know about the table as it was before that.
    void on_before_create_column_family(const data_dictionary::keyspace_metadata& ks, const schema& s, utils::chunked_vector<mutation>& mutations,
            api::timestamp_type timestamp) override;
    void on_before_update_column_family(const schema& new_schema, const schema& old_schema, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) override;
    void on_before_drop_column_family(const schema& s, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) override;
    void on_before_drop_keyspace(const sstring& ks_name, utils::chunked_vector<mutation>& mutations, api::timestamp_type timestamp) override;

    void wake_up() noexcept;
    future<> coordinator_fiber();
    // Runs the restores that aren't running, and stops those that should not.
    future<> update_running();
    // Runs the restore until it ends, or until `as` is aborted.
    future<> run(restore r, abort_source& as);
    future<> restore_data(restore& r, replayer::progress& progress, abort_source& as);
    // Loads the base into the table, unless a previous leader did, and tells
    // `progress` that the replay begins after it. If a part of the base is
    // missing or damaged, changes `r` to use an earlier base, and loads it.
    future<> load_base(restore& r, replayer::progress& progress, abort_source& as);
    // Changes `r` to use an earlier base, or none if the archived commitlog has
    // everything, and adds a warning that says `problem`. If there is no such
    // way to restore the table, returns false. With `even_partly`, if none of
    // the sstables of this base can be used, restores only what is in the
    // archived commitlog, even if it isn't everything.
    future<bool> replace_base(restore& r, replayer::progress& progress, const archive_storage& storage, const bad_base& bad, std::string_view problem,
            bool even_partly, abort_source& as);
    // If a node that may have had the only copy of a part of the base is lost,
    // throws, and then the base will be loaded again.
    void check_base_nodes(replayer::progress& progress) const;
    // Adds these to what the users see in the state of the restore.
    future<> add_warnings(const restore& r, const std::set<sstring>& warnings, abort_source& as);
    // Saves the progress, and adds to the warnings that the users see what could
    // not be read.
    future<> save_progress(const restore& r, replayer::progress& progress, abort_source& as);
    // Changes `error` of a restore that is still running.
    future<> set_error(const restore& r, sstring error, abort_source& as);
    // Shows the users that the restore makes no progress since this time, and
    // why. Doesn't fail. save_progress() clears it.
    future<> show_waiting(const restore& r, db_clock::time_point since, std::string_view error, abort_source& as);
    // Waits for `step`, a part of the restore that other nodes do and that may
    // wait for a node that is down without failing. If `count_left`, the number
    // of things that are left to do, doesn't change for a long time, shows the
    // users that the restore waits. `what` is, for example, "repair the table".
    future<> show_if_stuck(const restore& r, std::string_view what, noncopyable_function<future<size_t>()> count_left, future<> step, abort_source& as);
    // Changes the schema of the table to what `make_schema` returns for the
    // current one, unless the restore ended.
    future<> update_schema(const restore& r, std::string_view what, noncopyable_function<schema_ptr(const schema_ptr&)> make_schema, abort_source& as);
    enum class restore_result {
        success,
        // The user aborted the task.
        aborted,
        // There is no table.
        dropped,
    };
    // Creates the indexes that the table should have, if it doesn't have them
    // yet, and waits until they are built.
    future<> build_indexes(const restore& r, abort_source& as);
    // Waits until all the nodes built them. Takes out each one that was built.
    future<> wait_for_views(std::vector<view_ptr>& views, abort_source& as);
    // Adds to the command the indexes that a CQL table should have, and returns
    // their views and the materialized views, for the caller to add.
    future<std::vector<view_ptr>> add_views(const restore& r, schema_ptr base, service::group0_batch& mc, std::set<sstring>& warnings);
    // Makes the table an ordinary table, and waits until all the live nodes
    // know this.
    future<> make_table_ready(const restore& r, abort_source& as);
    // Ends the restore, unless it already ended. If it was aborted, also drops
    // the table, and `error` says why. But does nothing if this happened after
    // the table was made ready. Returns false if the result was `dropped`, but
    // there is a table.
    future<bool> end(const restore& r, restore_result result, sstring error, abort_source& as);
    // The current state of the restore, or nullopt if it ended. Called with a
    // group0 guard, or after a read barrier.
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
