/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "message/messaging_service.hh"

#include "utils/chunked_vector.hh"
#include "db/snapshot_types.hh"

#include "idl/uuid.idl.hh"
#include "idl/sstables.idl.hh"

// RPC verb for cluster level backup. Sent by coordinator to sstable owning nodes.
// "endpoint" is an object storage endpoint reference. Needs to be equivalent across
// all participating nodes.
// first_token and last_token represent the range covered by the sstables requested
// for backing up.   
verb [[]] backup_snapshot_sstables(table_id table_id, sstring tag, sstring endpoint, sstring bucket, sstring prefix, dht::token first_token, dht::token last_token, utils::chunked_vector<sstables::sstable_id> sstable_ids, bool use_move);

// RPC verb for cluster level clearsnapshot. Sent by the node running the clear to the
// nodes which hold the snapshot. Removes the node's snapshot directories of the tag.
verb [[cancellable]] clear_snapshot_directory(sstring tag);
// Fallback RPC to have node in other dc (or whatnot) store manifest data
// for those cases where we cannot access the object storage endpoint in question
// from coordinator
verb [[]] store_backup_snapshot_manifest(sstring tag, sstring endpoint, sstring bucket, sstring prefix, bytes_ostream manifest);
