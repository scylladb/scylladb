/*
 *
 * Modified by ScyllaDB
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 *
 * Copyright (C) 2020-present ScyllaDB
 */

#pragma once

#include <unordered_map>
#include <optional>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/sharded.hh>
#include <seastar/util/bool_class.hh>
#include <seastar/core/future.hh>
#include "replica/database_fwd.hh"
#include "tasks/task_manager.hh"
#include "sstables/types.hh"
#include "db/snapshot_types.hh"
#include "utils/scoped_item_list.hh"
#include <seastar/core/gate.hh>
#include <seastar/core/rwlock.hh>
#include <seastar/core/condition-variable.hh>

using namespace seastar;

namespace netw { class messaging_service; }
namespace sstables { class storage_manager; }
namespace service { class storage_proxy; }

namespace dht {
class token;
}

namespace cql3 {
class query_processor;
}
namespace db {

struct snapshot_dc_location;

namespace snapshot {

class task_manager_module : public tasks::task_manager::module {
public:
    task_manager_module(tasks::task_manager& tm) noexcept : tasks::task_manager::module(tm, "snapshot") {}
};

} // snapshot namespace

// Reading the snapshot creation and expiration times requires parsing the
// snapshot manifest, so they are read only when the caller is going to
// report them, and left disengaged otherwise.
enum class with_snapshot_times { no, yes };

struct snapshot_options {
    bool skip_flush = false;
    gc_clock::time_point created_at = gc_clock::now();
    std::optional<gc_clock::time_point> expires_at;
    // The datacenter of a cluster snapshot (a snapshot_tables topology request). If set,
    // only the nodes of this datacenter with a replica of a tablet of the tables take the
    // snapshot. If not set, such nodes of all datacenters take it.
    std::optional<sstring> dc;
    // If true, each node that takes a cluster snapshot first checks that it has the free disk
    // space for it, see db::snapshot_disk_space_error. If a node does not have it, the
    // snapshot request fails, and no node takes the snapshot.
    bool check_disk_space = false;
};

class snapshot_ctl : public peering_sharded_service<snapshot_ctl> {
public:
    struct table_snapshot_details {
        int64_t total;
        int64_t live;
        // Taken from the snapshot manifest. Disengaged when the manifest
        // does not record them, e.g. for snapshots taken by older versions.
        std::optional<gc_clock::time_point> created_at;
        // Engaged only for snapshots that were taken with a ttl.
        std::optional<gc_clock::time_point> expires_at;
    };

    struct table_snapshot_details_ext {
        sstring ks;
        sstring cf;
        table_snapshot_details details;
    };

    struct config {
        seastar::scheduling_group backup_sched_group;
    };

    using db_snapshot_details = std::vector<table_snapshot_details_ext>;

    snapshot_ctl(sharded<replica::database>& db, sharded<service::storage_proxy>& sp, sharded<cql3::query_processor>& qp, netw::messaging_service& ms, tasks::task_manager& tm, sstables::storage_manager& sstm, config cfg);

    future<> stop();

    sharded<replica::database>& db() { return _db; };
    sharded<service::storage_proxy>& sp() { return _sp; }
    sharded<cql3::query_processor>& qp() { return _qp; }
    netw::messaging_service& ms() { return _ms; }
    sstables::storage_manager& sstm() { return _storage_manager; }

    /**
     * Takes the snapshot for all keyspaces. A snapshot name must be specified.
     *
     * @param tag the tag given to the snapshot; may not be null or empty
     */
    future<> take_snapshot(sstring tag, snapshot_options opts = {}) {
        return take_snapshot(tag, {}, opts);
    }

    /**
     * Takes the snapshot for the given keyspaces. A snapshot name must be specified.
     *
     * @param tag the tag given to the snapshot; may not be null or empty
     * @param keyspace_names the names of the keyspaces to snapshot; empty means "all"
     */
    future<> take_snapshot(sstring tag, std::vector<sstring> keyspace_names, snapshot_options opts = {});

    /**
     * Takes the snapshot of multiple tables. A snapshot name must be specified.
     *
     * @param ks_name the keyspace which holds the specified column family
     * @param tables a vector of tables names to snapshot
     * @param tag the tag given to the snapshot; may not be null or empty
     */
    future<> take_column_family_snapshot(sstring ks_name, std::vector<sstring> tables, sstring tag, snapshot_options opts = {});

    /**
     * Takes the snapshot of a set of tables, of any number of keyspaces,
     * using global, clusterwide topology coordinated op.
     * A snapshot name must be specified.
     *
     * @param ks_tables the (keyspace, table) pairs to snapshot. An empty table name
     *        selects all tables of the keyspace, an empty set selects all keyspaces
     * @param tag the tag given to the snapshot; may not be null or empty
     */
    future<> take_cluster_column_family_snapshot(std::unordered_multimap<sstring, sstring> ks_tables, sstring tag, snapshot_options opts = {});

    /**
     * Remove the snapshot with the given name from the given keyspaces.
     * If no tag is specified we will remove all snapshots.
     * If a cf_name is specified, only that table will be deleted
     */
    future<> clear_snapshot(sstring tag, std::vector<sstring> keyspace_names, sstring cf_name);

    future<tasks::task_id> start_backup(snapshot_dc_location location, sstring keyspace, sstring table, sstring snapshot_name, bool move_files);

    future<std::unordered_map<sstring, db_snapshot_details>> get_snapshot_details();

    future<int64_t> true_snapshots_size();
    future<int64_t> true_snapshots_size(sstring ks, sstring cf);

    future<tasks::task_id> start_global_backup(std::unordered_map<sstring, snapshot_dc_location> locations, std::unordered_multimap<sstring, sstring> requested, sstring tag, bool move_files);

    // Clears a cluster snapshot. It deletes the snapshot directories of the tag,
    // the bucket references of its object-storage tables and its catalog
    // rows. A backup of the tag stays.
    future<tasks::task_id> clear_cluster_snapshot(sstring tag);

    // Stops the uploads of all backups of the snapshot `tag` on this node, and waits until they end. Unlike
    // the abort of a backup, it also reaches the uploads whose coordinator is gone.
    future<> stop_backups_of_snapshot(sstring tag);

    future<> disable_all_operations();

    // Must be called on shard 0
    void schedule_expiration(gc_clock::time_point when, sstring ks_name, sstring table_name, sstring tag);

    // For canceling expiration, ks_name or table_name can be empty
    // And then all snapshots with the given tag (or all, if `tag` is empty) are erased from the expiration queue
    // within the given scope.
    // Must be called on shard 0
    void cancel_expiration(sstring tag, std::vector<sstring> ks_names = {}, sstring table_name = "");

    // The lock lives on shard 0, so a caller that wants to abort the wait for
    // it must run there too.
    future<> run_snapshot_modify_operation(noncopyable_function<future<>()>&&, seastar::abort_source* = nullptr);
    future<> run_snapshot_gate_operation(noncopyable_function<future<>()>&&);

private:
    config _config;
    sharded<replica::database>& _db;
    sharded<service::storage_proxy>& _sp;
    sharded<cql3::query_processor>& _qp;
    netw::messaging_service& _ms;
    seastar::rwlock _lock;
    seastar::named_gate _ops;
    shared_ptr<snapshot::task_manager_module> _task_manager_module;
    sstables::storage_manager& _storage_manager;
    condition_variable _expiration_cond;

    struct expiration_info {
        gc_clock::time_point expires_at;
        sstring ks_name;
        sstring table_name;
        sstring tag;
    };
    std::vector<expiration_info> _expiration_queue;
    future<> _delete_expired_snapshots = make_ready_future<>();

    // The running calls of backup_sstables(), on shard 0.
    struct sstables_backup {
        // Null if a coordinator of an older version sent the request.
        backup_run_id run_id;
        // The name of the snapshot attempt, "{tag}/{attempt}".
        std::string snapshot_name;
        abort_source as;
    };
    utils::scoped_item_list<sstables_backup> _sstables_backups;
    // Broadcast when a call of backup_sstables() ends.
    condition_variable _sstables_backup_ended;

    future<> check_snapshot_not_exist(sstring ks_name, sstring name, std::optional<std::vector<sstring>> filter = {});

    // Resolve a user-provided table name that may be a logical index name
    // (e.g. "myindex") to its backing column family name (e.g.
    // "myindex_index"). Returns the name unchanged if it already
    // matches a column family.
    sstring resolve_table_name(const sstring& ks_name, const sstring& name) const;

    template <typename Func>
    std::invoke_result_t<Func> run_snapshot_list_operation(Func&& f) {
        return with_gate(_ops, [f = std::move(f), this] () {
            return container().invoke_on(0, [f = std::move(f)] (snapshot_ctl& snap) mutable {
                return with_lock(snap._lock.for_read(), std::move(f));
            });
        });
    }

    future<> do_take_snapshot(sstring tag, std::vector<sstring> keyspace_names, snapshot_options opts = {}  );
    future<> do_take_column_family_snapshot(sstring ks_name, std::vector<sstring> tables, sstring tag, snapshot_options opts = {});
    future<> do_take_cluster_column_family_snapshot(std::unordered_multimap<sstring, sstring> ks_tables, sstring tag, snapshot_options opts = {});
    // Validates the tag and options when the snapshot involves object-storage
    // tables, and rejects a tag already committed in the snapshot catalog.
    // Must happen before the topology request starts: per-node handlers
    // cannot reject, the coordinator retries their failures forever.
    using reject_committed_snapshot = bool_class<class reject_committed_snapshot_tag>;
    future<> check_object_storage_snapshot_preconditions(const std::unordered_multimap<sstring, sstring>& ks_tables, const sstring& tag,
            const snapshot_options& opts, reject_committed_snapshot reject_committed);

    future<> delete_expired_snapshots();
    future<> backup_sstables(table_id, std::string, snapshot_dc_location, dht::token, dht::token, utils::chunked_vector<sstables::sstable_id>, bool, backup_run_id);
    // Aborts each backup_sstables() of the backup `run_id`. Does not wait for its end.
    future<> stop_sstables_backups(backup_run_id run_id);
};

}
