/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <unordered_map>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/sstring.hh>

#include "db/cluster_config_manager.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/local_keys.hh"
#include "locator/host_id.hh"
#include "seastarx.hh"
#include "service/migration_listener.hh"
#include "utils/chunked_vector.hh"
#include "utils/observable.hh"

/// The bases of point-in-time recovery, and the scheduler that takes them.
///
/// A base is a snapshot of a table, in object storage, from which a restore of
/// the table can begin. To restore the table to some time, take the last base
/// before it, and repeat the writes that the archived commitlog has after the
/// base. Without bases, a restore would have to repeat every write since the
/// table was created. Also, some data can only be in a base, because the
/// archived commitlog doesn't have it: what the table had when its continuous
/// backup was enabled, and sstables that were loaded into it.
///
/// The base scheduler takes these bases, without the user asking for them. It
/// decides when each table needs a new base: immediately if the table has such
/// data, and then every continuous_backup_snapshot_interval_seconds. For each
/// base, it takes a cluster snapshot, asks all the nodes to upload it to
/// continuous_backup_location, records it in group0, and deletes the snapshot
/// from the nodes. One base is usually of many tables. If the leader changes in
/// the middle, the new leader continues from there.
///
/// Only the group0 leader does this. For more details, see "When bases are
/// taken" in docs/dev/point-in-time-recovery.md.

namespace cql3 {
class query_processor;
}

namespace db {
class snapshot_ctl;
}

namespace gms {
class gossiper;
}

namespace locator {
class shared_token_metadata;
}

namespace service {
class migration_manager;
class raft_group0;
}

namespace db::pitr {

/// Of these tables, those that need a base now, first those that need it most.
/// A table without a base, which doesn't begin its period empty, needs one
/// immediately. The others need one every `interval`, together: when one needs
/// it, so does each one that will need it soon.
utils::chunked_vector<open_period> choose_tables_for_base(utils::chunked_vector<open_period> tables, api::timestamp_type now, std::chrono::seconds interval);

/// Takes the bases of all the tables with continuous backup, as explained
/// above. It exists on every node, but only shard 0 of the group0 leader does
/// anything.
class base_scheduler final : private service::migration_listener::empty_listener {
public:
    base_scheduler(cql3::query_processor& qp, service::migration_manager& mm, service::raft_group0& group0, snapshot_ctl& snapshots,
            cluster_config_manager& ccm, const locator::shared_token_metadata& stm, const gms::gossiper& gossiper);

    /// Must be called on shard 0.
    future<> start_scheduling();
    future<> stop();

private:
    // migration_listener. A restored table needs a base when it becomes ready.
    void on_update_column_family(const sstring& ks_name, const sstring& cf_name, bool columns_changed) override;

    void wake_up() noexcept;
    future<> fiber();
    // The tables that should have bases. Also updates _oldest_base.
    future<utils::chunked_vector<open_period>> find_tables();
    // Sets real_start of those of the tables whose period began in the future,
    // which is how we notice that a clock was ahead and was corrected.
    future<> correct_starts(utils::chunked_vector<open_period>& tables, abort_source& as);
    // Takes one base, if any table needs it.
    future<> round(abort_source& as);
    future<> take_base(utils::chunked_vector<open_period> tables, abort_source& as);
    // If the previous leader left a snapshot that it didn't finish to back up,
    // finishes it.
    future<> continue_base(abort_source& as);
    // Makes this snapshot, which was already taken, a base of its tables:
    // upload() and record(). Returns the tables that now have this base. This
    // is all in the catalog of snapshots, so the snapshot may be of another
    // node.
    future<std::unordered_set<table_id>> finish_base(const sstring& tag, abort_source& as);
    struct table_in_snapshot {
        open_period table;
        // The time of the base.
        api::timestamp_type time;
    };
    // The tables that this snapshot can be a base of: if the table was dropped
    // or truncated after the snapshot, it can't.
    future<utils::chunked_vector<table_in_snapshot>> read_tables(const sstring& snapshot_name) const;
    // Uploads the snapshot, unless it was already uploaded. A table that is
    // dropped meanwhile is left out.
    future<> upload(const sstring& tag, const sstring& snapshot_name, const utils::chunked_vector<table_in_snapshot>& tables, abort_source& as);
    // Writes to group0 that there is a base of these tables.
    future<> record(const sstring& tag, const utils::chunked_vector<table_in_snapshot>& tables, abort_source& as);
    // Deletes the snapshots that this class took, on this or on another node,
    // and didn't delete.
    future<> delete_old_snapshots(abort_source& as);
    future<> delete_snapshot(const sstring& tag, abort_source& as);
    // Throws if a node is down.
    void check_nodes() const;
    void on_failure(std::exception_ptr error);
    // Compares the encryption keys and the user_info_encryption of the nodes, if
    // enough time passed or something changed. Doesn't fail.
    future<> compare_encryption(const utils::chunked_vector<open_period>& tables);
    std::chrono::seconds interval() const;
    void register_metrics();

    cql3::query_processor& _qp;
    service::migration_manager& _mm;
    service::raft_group0& _group0;
    snapshot_ctl& _snapshots;
    cluster_config_manager& _ccm;
    const locator::shared_token_metadata& _stm;
    const gms::gossiper& _gossiper;

    bool _is_leader = false;
    std::optional<utils::observer<bool>> _leadership_observer;
    changed_keyspaces _changed_periods;
    // Of all the tables, if this node is the leader.
    std::map<table_key, backup_period> _open_periods;
    cluster_config_manager::config_callback_registration _enabled_callback;
    cluster_config_manager::config_callback_registration _interval_callback;
    // Something may have changed since the last round began.
    bool _wake_up = true;
    condition_variable _changed;
    abort_source _as;
    // Of the current round.
    std::optional<abort_source> _round_as;
    future<> _fiber = make_ready_future<>();

    // After a failure, when to try again, and how long to wait if it fails
    // again.
    lowres_clock::time_point _next_attempt;
    lowres_clock::duration _next_delay{};
    std::optional<lowres_clock::time_point> _last_warning;
    // The current round began to take a snapshot.
    bool _snapshot_taken = false;
    // The most tables in the next base. After a failure it is lower.
    size_t _max_tables;
    // The tables whose last base failed, and in which attempt.
    std::unordered_map<table_id, uint64_t> _failed;
    uint64_t _attempts = 0;

    // This node just became the leader, so see continue_base().
    bool _new_leader = false;
    // When to look for snapshots that were not deleted.
    lowres_clock::time_point _next_cleanup;

    // See compare_encryption(). The nodes that were alive the last time, and the
    // gossip generation of each, which changes when a node restarts, perhaps with
    // another configuration.
    std::unordered_map<locator::host_id, int32_t> _compared_nodes;
    lowres_clock::time_point _last_comparison;
    bool _compare_again = false;
    encryption_differences _encryption_differences;

    // The latest time that every table has a base of, if this node is the
    // leader and there are such tables.
    std::optional<api::timestamp_type> _oldest_base;
    uint64_t _bases = 0;
    uint64_t _errors = 0;
    seastar::metrics::metric_groups _metrics;
};

}
