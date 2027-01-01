/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "message/messaging_service.hh"

#include "db/snapshot_types.hh"
#include "utils/chunked_vector.hh"
#include "idl/uuid.idl.hh"
#include "idl/sstables.idl.hh"

class db::backup_run_id final {
    utils::UUID uuid();
};

// RPC verb for cluster level backup. Sent by coordinator to sstable owning nodes.
// "endpoint" is an object storage endpoint reference. Needs to be equivalent across
// all participating nodes.
// first_token and last_token represent the range covered by the sstables requested
// for backing up.   
// stop_snapshot_backup uses run_id to find the uploads of the backup.
verb [[]] backup_snapshot_sstables(table_id table_id, sstring tag, sstring endpoint, sstring bucket, sstring prefix, dht::token first_token, dht::token last_token, utils::chunked_vector<sstables::sstable_id> sstable_ids, bool use_move, db::backup_run_id run_id [[version 2027.1]]);

// RPC verb for cluster level clearsnapshot. Sent by the node running the clear to the
// nodes which hold the snapshot. Removes the node's snapshot directories of the tag.
verb [[cancellable]] clear_snapshot_directory(sstring tag);

// RPC verb which stops the uploads that backup_snapshot_sstables runs on the node for the backup
// `run_id`. It does not wait for their end. A backup_snapshot_sstables call fails if the stop
// aborted one of its uploads.
verb [[]] stop_snapshot_backup(db::backup_run_id run_id);
