/*
 * Copyright (C) 2027-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <exception>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/sharded.hh>

#include "db/pitr/archive_storage.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/changed_keyspaces.hh"
#include "db/pitr/saved_history.hh"
#include "db_clock.hh"
#include "mutation/timestamp.hh"
#include "seastarx.hh"
#include "utils/observable.hh"

/// Saves the history of the tables with continuous backup in the object storage.
///
/// Group0 knows the schemas that each table had, and when it was backed up. This
/// writes the same to continuous_backup_location, as the objects that
/// saved_history.hh describes, so that the backup can be restored also if the
/// whole cluster is lost.
///
/// Only the group0 leader does this, every continuous_backup_sealing_seconds, like
/// the data. There is no need to do it sooner: until the cluster is lost,
/// everything is in group0. Only what changed is written, and only the names of
/// what changed are kept in memory until then. When everything until some group0
/// command was written, the leader says so in node_object::history_until. A new
/// leader looks for this in the objects of all the nodes, and begins with the
/// tables that changed after it, by their last_change in
/// system.continuous_backup_periods.
///
/// For each table, the definitions are written first and the periods last. So if
/// there is an object with the periods, everything until its version is there,
/// and only newer definitions need to be read and written.
namespace cql3 {
class query_processor;
}

namespace db {
class cluster_config_manager;
}

namespace db::pitr {
class archiver;
}

namespace service {
class raft_group0;
}

namespace sstables {
class storage_manager;
}

namespace db::pitr {

/// It exists on every node, but only shard 0 of the group0 leader does anything.
class history_uploader final : public peering_sharded_service<history_uploader> {
public:
    struct config {
        scheduling_group sched_group;
    };

    history_uploader(config cfg, cql3::query_processor& qp, service::raft_group0& group0, cluster_config_manager& ccm, sharded<sstables::storage_manager>& sstm,
            sharded<archiver>& archiver);

    /// Must be called on shard 0.
    future<> start_uploading();
    future<> stop();
    /// Writes now what changed until now, without waiting for the next interval,
    /// if this node is the leader. Fails if that fails. Can be called on any
    /// shard.
    future<> upload_now();
    /// Does this, and then archives everything that is now in this node's
    /// commitlog, also if the first part failed. Fails if any of them did.
    future<> sync_node();

private:
    // What to write about one table.
    struct table_changes {
        std::vector<backup_period> periods;
        struct definition {
            api::timestamp_type since;
            saved_table_definition saved;
        };
        std::vector<definition> definitions;
    };

    void wake_up() noexcept;
    future<> fiber();
    future<> round(abort_source& as);
    // Adds to _tables and _keyspaces what changed since the last time.
    future<> find_changes(const archive_storage& storage, abort_source& as);
    // Writes what is in _tables and _keyspaces, and removes it from there.
    future<> write_changes(const archive_storage& storage, abort_source& as);
    future<> write_keyspace(const archive_storage& storage, const sstring& keyspace_name, abort_source& as);
    future<> write_table(const archive_storage& storage, const table_key& table, abort_source& as);
    // Reads the last state of a table, all of it from the same time. Leaves out
    // the periods of other locations, and the definitions that the table had
    // already at the time `version`.
    future<table_changes> read_table(const table_key& table, api::timestamp_type version, abort_source& as);
    bool is_in_location(const backup_period& p) const { return p.location == _location; }
    std::chrono::seconds interval() const;
    void register_metrics();

    config _cfg;
    cql3::query_processor& _qp;
    service::raft_group0& _group0;
    cluster_config_manager& _ccm;
    sharded<sstables::storage_manager>& _sstm;
    sharded<archiver>& _archiver;

    bool _is_leader = false;
    std::optional<utils::observer<bool>> _leadership_observer;
    // Begin a round now, also if the last one failed.
    bool _wake_up = true;
    condition_variable _changed;
    // How many rounds began, and how the last one ended.
    uint64_t _rounds = 0;
    std::exception_ptr _last_error;
    condition_variable _round_done;
    named_gate _gate{"history_uploader"};
    abort_source _as;
    // Of the current round.
    std::optional<abort_source> _round_as;
    future<> _fiber = make_ready_future<>();

    // As the text that the periods have. What was backed up in another location
    // was written before the location was changed.
    sstring _location;
    changed_keyspaces _changed_periods;
    changed_keyspaces _changed_definitions;
    // Everything until this group0 timestamp was written, or is in _tables and
    // _keyspaces.
    api::timestamp_type _noticed_until = api::min_timestamp;
    // What changed and wasn't written yet.
    std::set<table_key> _tables;
    std::set<sstring> _keyspaces;
    // After a failure, when to try again, and how long to wait if it fails again.
    std::optional<lowres_clock::time_point> _next_attempt;
    lowres_clock::duration _next_delay{};
    // Until when everything was written, if this node is the leader and any
    // table has continuous backup.
    std::optional<db_clock::time_point> _saved_until;
    uint64_t _objects = 0;
    uint64_t _errors = 0;
    seastar::metrics::metric_groups _metrics;
};

}
