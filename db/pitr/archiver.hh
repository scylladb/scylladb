/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include "db/cluster_config_manager.hh"
#include "db/commitlog/commitlog.hh"
#include "db/pitr/archive_builder.hh"
#include "db/pitr/archive_status.hh"
#include "db/pitr/archive_storage.hh"
#include "db/pitr/changed_keyspaces.hh"
#include "db/pitr/pitr.hh"
#include "db_clock.hh"
#include "locator/host_id.hh"
#include "seastarx.hh"
#include "utils/serialized_action.hh"

namespace db {
class system_keyspace;
}

namespace replica {
class database;
}

namespace locator {
class shared_token_metadata;
}

namespace service {
class raft_group0_client;
}

namespace sstables {
class object_storage_client;
class storage_manager;
}

namespace db::pitr {

/// A write may reach a replica this long after its write timestamp, because it
/// was slow or because of a difference between clocks.
inline constexpr std::chrono::seconds max_write_delay{5};

/// Archives the commitlog: uploads to continuous_backup_location, every
/// continuous_backup_sealing_seconds, the new writes of the tables with
/// continuous backup.
///
/// This is done in rounds. Shard 0 begins a round, in which each shard reads and
/// compresses what is new in the segments that it wrote. Each request to the
/// object storage costs money, so usually shard 0 puts all of this together in
/// one object. Only a shard that has a lot uploads it by itself. See
/// docs/dev/point-in-time-recovery.md.
class archiver final : public peering_sharded_service<archiver>, private commitlog::segment_archiver {
public:
    struct config {
        // Where the archiver's work runs.
        scheduling_group sched_group;
    };

    archiver(config cfg, replica::database& db, db::system_keyspace& sys_ks, sstables::storage_manager& sstm, cluster_config_manager& ccm,
            const locator::shared_token_metadata& stm);

    /// Starts to keep the commitlog's segments until they are archived. Must be
    /// called before the segments from before start are deleted, and after the
    /// schema and the cluster config are loaded.
    future<> attach();
    /// Starts to archive. Called on shard 0, after the node joined the cluster.
    future<> start_archiving(service::raft_group0_client& group0_client);
    /// Must be called on all the shards before any of them is stopped.
    future<> stop_archiving();
    future<> stop();

    /// Archives everything that this node wrote until now, on all the shards,
    /// without waiting for the next interval. Fails if archiving fails.
    future<> sync_node();

    /// Archives the last writes of a node that is being decommissioned, because
    /// its disk may be deleted as soon as the decommission completes. Doesn't
    /// fail, and gives up after a minute, so that an outage of the object
    /// storage doesn't prevent the decommission.
    future<> archive_before_leaving();

    struct saved_history_state {
        location loc;
        // See node_object::history_until.
        api::timestamp_type until;
    };
    /// What this node will write, as the leader, in its object in this location.
    /// Must be called on shard 0.
    void set_history_until(std::optional<saved_history_state> state) {
        _history_until = std::move(state);
    }

    /// The state of the archiving on all the shards of this node.
    future<archive_status> node_status();

private:
    // A commitlog segment whose file exists.
    struct tracked_segment {
        // How much of it was archived, and how much there is.
        uint64_t archived = 0;
        uint64_t size = 0;
        // Its file, after it was moved to the archive directory.
        sstring moved_path;
        // The commitlog was told to move the file, and is doing it now.
        bool moving = false;
        // See commitlog_range.
        bool unknown_end = false;
        uint64_t archived_until = 0;
    };

    // commitlog::segment_archiver
    action on_segment_released(segment_id_type id, uint64_t synced_size) noexcept override;
    void on_segment_moved(segment_id_type id, const sstring& path, uint64_t size) noexcept override;
    void on_segment_move_failed(segment_id_type id) noexcept override;
    future<std::optional<uint64_t>> first_object_of_new_entries() override;

    // What one shard has for the current round.
    struct shard_writes {
        // What it leaves for shard 0 to upload.
        std::vector<archive_part> parts;
        bool failed = false;
        // It needs more rounds.
        bool active = true;
        // The tables whose backup ended, but this shard may still get writes
        // from before that.
        std::vector<table_id> still_written;
    };

    future<> scan_archive_directory();
    // The next ones run only on shard 0.
    future<> archiving_fiber();
    // Archives what all the shards wrote until now. Returns false if a shard
    // failed. Then what the others wrote is archived.
    future<bool> archive_round();
    // Uploads the parts that the shards left, together.
    future<> store_together(const std::vector<foreign_ptr<std::unique_ptr<shard_writes>>>& writes);
    // Finds the last object of this node in the current location, if that isn't
    // known yet, and sets _last_object and _archived_until_position.
    future<> find_last_object(const archive_storage& dest);
    struct new_object {
        uint64_t number;
        // For its footer.
        std::map<uint32_t, replay_position> archived_until;
    };
    // Begins an object, which has everything that these shards wrote until these
    // positions, and was not archived before. end_object() must be called when
    // it was stored.
    future<new_object> begin_object(std::map<uint32_t, replay_position> archived_until);
    void end_object(uint64_t number, const std::map<uint32_t, replay_position>& archived_until);

    // The next ones run on each shard. First, reads what this shard wrote until
    // now. Uploads it if it is a lot, and returns the rest.
    future<shard_writes> read_new_writes();
    // What read_new_writes() returned was uploaded too.
    future<> finish_round();
    // Skips what the previous runs of this node archived: everything until these
    // positions.
    void skip_archived(const std::map<uint32_t, replay_position>& archived_until);
    void update_segments();
    // The tables whose continuous backup ended, because they were dropped or it
    // was disabled, and the group0 timestamp of this, if their last writes weren't
    // archived yet on all the shards. Usually there are none. After a restart
    // these are all those that are known, and the first round archives whatever
    // is still left of them.
    using ended_backups_map = std::unordered_map<table_id, api::timestamp_type>;
    // Updates _ended_backups.
    future<> find_ended_backups();
    future<ended_backups_map> ended_backups();
    // Updates _tables and _active by the current schema and the cluster config
    // cache.
    future<> update_tables();
    // What isn't archived yet, by the shard that wrote it.
    std::map<shard_id, std::vector<commitlog_range>> pending_ranges() const;
    future<sstring> segment_path(segment_id_type id);
    // Whether the table is encrypted at rest, and its key. Returns nullopt if
    // that isn't known.
    future<std::optional<section_key>> find_key(table_id id);
    void mark_archived(std::span<const commitlog_range> ranges);
    // Deletes the files of the archive directory that are fully archived.
    future<> delete_archived_files();
    // Uploads an object with these parts.
    future<> store(const std::vector<const archive_part*>& parts);
    // The same with one part, if it isn't empty.
    future<> store_one(archive_part part);
    // Runs the operation until it succeeds. Throws if the archiver is stopped,
    // or if there is nothing to archive any more.
    future<> retry_storage(std::string_view what, noncopyable_function<future<>(const archive_storage&)> op);
    locator::host_id my_id() const;
    uint64_t pending_bytes() const;
    // The part of it that is in files that were moved, or will be.
    uint64_t moved_bytes() const;
    uint64_t max_moved_bytes() const;
    std::chrono::seconds interval() const;
    future<> store_node_object();
    void register_metrics();

    // Used only by shard 0, for store_node_object(). Since when this node gets no
    // more writes, because it is leaving the cluster.
    std::optional<db_clock::time_point> _left_since;
    // The object was last written when there was something to back up.
    bool _was_active = false;

    config _cfg;
    replica::database& _db;
    db::system_keyspace& _sys_ks;
    sstables::storage_manager& _sstm;
    cluster_config_manager& _ccm;
    const locator::shared_token_metadata& _stm;
    commitlog* _log = nullptr;
    cluster_config_manager::config_callback_registration _enabled_callback;

    std::map<segment_id_type, tracked_segment> _segments;
    condition_variable _segment_moved;
    // The segments from before start that the commitlog still had.
    std::unordered_set<segment_id_type> _old_segments;
    // The tables to archive: those with continuous backup, those that had it
    // until it was disabled or they were dropped, until a round archives their
    // last writes, and those that another table is being restored from. Only
    // the writes with a timestamp before this one are archived: a table whose
    // continuous backup was disabled still gets writes, which must not be.
    std::unordered_map<table_id, api::timestamp_type> _tables;
    // Used only by shard 0, for ended_backups().
    ended_backups_map _ended_backups;
    // All those that ended until the first of these are there, except those that
    // ended until the second, whose last writes were archived.
    api::timestamp_type _ended_known_until = api::min_timestamp;
    api::timestamp_type _ended_archived_until = api::min_timestamp;
    changed_keyspaces _changed_periods;
    serialized_action _find_ended_backups;
    // Whether the commitlog must be kept until it is archived. It is set as
    // soon as a table gets continuous backup, while _tables is updated only in
    // the next round.
    bool _active = false;
    // continuous_backup_enabled was set somewhere since update_tables() began.
    bool _enabled_now = false;
    bool _segments_waiting = false;
    // What read_new_writes() read in the current round. It is archived only when
    // what it returned is uploaded.
    std::vector<commitlog_range> _round_ranges;

    // All these are used only by shard 0.
    //
    // Where _last_object was found, as the text of continuous_backup_location.
    sstring _listed_location;
    // The highest number that an object of this node has, or had in an earlier
    // run, or is going to have. Unset until find_last_object().
    std::optional<uint64_t> _last_object;
    // The highest number of an object that was stored.
    uint64_t _last_stored_object = 0;
    // By the shard that wrote it, until where the commitlog is archived.
    std::map<uint32_t, replay_position> _archived_until_position;
    bool _skipped_archived = false;
    semaphore _listing{1};
    // Something may need to be archived. If not, there are no rounds.
    bool _needs_rounds = true;
    std::optional<db_clock::time_point> _archived_until;
    // See set_history_until(). Only on shard 0.
    std::optional<saved_history_state> _history_until;
    uint64_t _filesystem_size = 0;

    // Rounds are numbered from 1. sync_node() waits for one that started after
    // it was called. Used only by shard 0.
    uint64_t _rounds_requested = 0;
    uint64_t _rounds_started = 0;
    uint64_t _rounds_done = 0;
    condition_variable _round_done;
    // The last failure on any shard. Used only by shard 0.
    std::exception_ptr _last_error;
    std::optional<db_clock::time_point> _last_error_time;
    uint64_t _last_failed_sync_call = 0;
    // How many times sync_node() was called. Each shard has it, so that
    // sync_node() can ignore the failure of an attempt that began before it was
    // called: the failure is reported with the number from when it began.
    uint64_t _sync_calls = 0;
    future<> report_failure(uint64_t sync_calls, std::exception_ptr error);
    // This shard failed in the last round because of this.
    bool _missing_encryption_key = false;
    condition_variable _wake_up;

    abort_source _as;
    // Held by the operations that the REST API calls.
    gate _gate;
    future<> _archiving_fiber = make_ready_future<>();

    struct stats {
        uint64_t objects = 0;
        uint64_t bytes = 0;
        uint64_t errors = 0;
    };
    stats _stats;
    seastar::metrics::metric_groups _metrics;
};

}
