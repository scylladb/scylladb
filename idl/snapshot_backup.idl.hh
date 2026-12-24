/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "message/messaging_service.hh"

#include "db/snapshot/cluster_backup.hh"
#include "utils/chunked_vector.hh"
#include "idl/uuid.idl.hh"
#include "idl/sstables.idl.hh"

namespace db {

enum class snapshot_table_type : uint32_t {
    cql_table,
    cql_view,
    alternator_table,
};

class snapshot_table_entry {
    std::string snapshot_name;
    std::string keyspace_name;
    std::string table_name;
    table_id table_id;
    db::snapshot_table_type type;
    table_id base_table_id;
    std::string table_schema;
    std::string tablet_layout;
};

namespace snapshot {

class backup_manifest_info {
    db::snapshot_table_entry table_info;
    std::unordered_set<std::string> datacenters;
    uint64_t size;
    uint64_t num_sstables;
    uint64_t num_nodes;
};

}

}

// RPC verb for cluster level backup. Sent by coordinator to sstable owning nodes.
// "endpoint" is an object storage endpoint reference. Needs to be equivalent across
// all participating nodes.
// first_token and last_token represent the range covered by the sstables requested
// for backing up.   
verb [[]] backup_snapshot_sstables(table_id table_id, sstring tag, sstring endpoint, sstring bucket, sstring prefix, dht::token first_token, dht::token last_token, utils::chunked_vector<sstables::sstable_id> sstable_ids, bool use_move);

// RPC verb for cluster level clearsnapshot. Sent by the node running the clear to the
// nodes which hold the snapshot. Removes the node's snapshot directories of the tag.
verb [[cancellable]] clear_snapshot_directory(sstring tag);

// Sent by the node that handles a backup listing request to a node of another datacenter, which
// can access the backup location of that datacenter. `ks_tables` maps a keyspace to its tables to
// list, where an empty table name selects the whole keyspace; an empty map selects all keyspaces.
// An empty snapshot name selects all snapshots.
verb [[cancellable]] list_backup_manifests(sstring snapshot_name, std::unordered_map<sstring, std::vector<sstring>> ks_tables, sstring endpoint, sstring bucket, sstring prefix) -> std::vector<db::snapshot::backup_manifest_info>;
