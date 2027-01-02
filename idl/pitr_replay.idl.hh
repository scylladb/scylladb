/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/archive_status.hh"
#include "db/pitr/base_cut.hh"
#include "db/pitr/local_keys.hh"
#include "db/pitr/replay_request.hh"

#include "idl/replay_position.idl.hh"
#include "idl/uuid.idl.hh"

namespace db {
namespace pitr {

struct commitlog_cut {
    std::vector<db::replay_position> positions;
    std::optional<uint64_t> first_object;
};

struct replay_request {
    table_id table;
    table_id source_table;
    api::timestamp_type after;
    api::timestamp_type until;
    locator::host_id writer_host;
    uint32_t part;
    uint32_t parts;
    bool late;
    sstring writer_dc;
    sstring writer_rack;
    db::pitr::commitlog_cut in_base;
    uint64_t from;
    uint32_t shard;
    std::unordered_set<locator::host_id> targets;
    uint32_t max_seconds;
    bool skip_unusable_key;
};

struct replay_result {
    uint64_t done_until;
    bool done;
    uint64_t writes;
    std::vector<sstring> unreadable;
    sstring key_problem;
};

struct archive_status {
    bool active;
    std::optional<db_clock::time_point> archived_until;
    uint64_t pending_bytes;
    sstring last_error;
    std::optional<db_clock::time_point> last_error_time;
};

struct key_challenge_answer {
    std::vector<std::optional<bytes>> keys;
    std::optional<sstring> user_info_encryption;
};

}
}

// The leader of group0 sends these to the live nodes when it restores a table to
// a point in time. They are sent only after the cluster feature
// POINT_IN_TIME_RECOVERY is enabled, because there are no restores before that.

// Upload to the archive everything that is now in the node's commitlog, and if it
// is the leader of group0, what changed in the history of the tables. Also sent
// by a statement that changes continuous_backup_location.
verb [[cancellable]] pitr_archive_commitlog ();
// The state of the archiving of the node's commitlog. Not used by restores, only
// by the REST API.
verb [[cancellable]] pitr_archive_status () -> db::pitr::archive_status;
// Write again a part of what one node wrote to its commitlog.
verb [[cancellable]] pitr_replay (db::pitr::replay_request request) -> db::pitr::replay_result;
// Flush the table on all the shards. Returns the node's gossip generation.
verb [[cancellable]] pitr_flush (table_id table) -> int32_t;
// Stop the replay into this table, and wait until it stops.
verb [[cancellable]] pitr_stop_replay (table_id table);
// Prove which local encryption keys the node has, and tell its
// user_info_encryption: see db/pitr/local_keys.hh. Not used by restores, only by
// statements that enable continuous backup, and from time to time.
verb [[cancellable]] pitr_key_challenge (bytes challenge, std::vector<std::map<sstring, sstring>> keys) -> db::pitr::key_challenge_answer;
