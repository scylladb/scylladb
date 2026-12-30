/*
 * Copyright (C) 2026-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include "tasks/task_manager.hh"
#include "db/snapshot_types.hh"
#include "schema/schema_fwd.hh"
#include "utils/chunked_vector.hh"

namespace db {
class snapshot_ctl;
class snapshot_table_helper;
}

namespace service {
class storage_proxy;
}

namespace replica {
    class database;
    class table;
}

namespace sstables {
    class storage_manager;
}

namespace db::snapshot {

std::string sstables_location(std::string_view prefix);
std::string snapshot_meta_location(std::string_view prefix, const replica::table&, std::string_view snapshot_name);
std::string snapshot_meta_location(std::string_view prefix, std::string_view ks_name, std::string_view cf_name, std::string_view snapshot_name);
std::string snapshot_prefix_from_manifest(std::string_view manifest_path);

// Throws std::invalid_argument naming the tables that the committed snapshot attempt lacks.
future<> check_snapshot_has_tables(db::snapshot_table_helper&, std::string_view tag, std::string_view committed_name, const std::set<std::pair<sstring, sstring>>& tables);

// Releases the references and deletes the catalog rows written under
// `name`, the catalog name of one snapshot attempt. `tables` are the names on
// the schema rows of `name`, written before the attempt's RPCs, so they cover
// tables dropped since. A reference may be a compacted-away sstable's last
// claim, so it is released, not deleted, and its components go with it. Local
// tables have no references, their residue is the rows alone. The schema rows
// and the attempt row of `name` are left to the caller. An abort of `as` stops the release of a reference.
future<> collect_snapshot_residue(replica::database& db, const std::unordered_set<sstring>& datacenters, const sstring& name,
        const utils::chunked_vector<std::pair<sstring, sstring>>& tables, db::snapshot_table_helper& sth, abort_source* as = nullptr);

// named_tables are the tables the request named explicitly, which the snapshot must hold.
future<tasks::task_id> 
start_global_backup(db::snapshot_ctl&, tasks::task_manager::module_ptr, std::string snapshot_name, std::unordered_multimap<sstring, sstring> ks_tables, std::set<std::pair<sstring, sstring>> named_tables, std::unordered_map<sstring, snapshot_dc_location> locations, bool move_files);

// Deletes the catalog rows of the cluster snapshot `tag`, as the cluster clear snapshot does, but in the
// calling fiber, without a task of the task manager. Releases the references of a table on object
// storage that the rows name. Unlike the cluster clear snapshot, it does not clear the snapshot
// directories of the nodes, and it deletes the rows of the tablets only in `datacenters`. Does nothing
// if the catalog has no snapshot `tag`. Must run on shard 0.
future<>
clear_cluster_snapshot_catalog(db::snapshot_ctl&, std::string tag, std::unordered_set<sstring> datacenters, abort_source& as);

// Backs up the committed cluster snapshot `snapshot_name` of `ks_tables` to `locations`, as
// start_global_backup() does, but in the calling fiber, without a task of the task manager.
// Unlike start_global_backup(), it takes no snapshot: it throws if the catalog has no snapshot
// `snapshot_name`.
// An abort of `as` also stops the uploads of the nodes. Must run on shard 0.
// If `move_files` is true, each node deletes each file of its snapshot after its upload.
future<>
backup_cluster_snapshot(db::snapshot_ctl&, std::string snapshot_name, std::unordered_multimap<sstring, sstring> ks_tables,
        std::unordered_map<sstring, snapshot_dc_location> locations, bool move_files, abort_source& as);

// Backs up SSTables of this node. An abort of `as` stops its S3 calls. Must run on shard 0.
future<>
backup_sstables(db::snapshot_ctl&, table_id table_id, std::string tag, snapshot_dc_location location, dht::token first_token, dht::token last_token, utils::chunked_vector<sstables::sstable_id> sstable_ids, bool use_move, abort_source& as);

// Clears a cluster snapshot. It deletes the snapshot directories of the tag, the
// references of its object-storage tables and its catalog rows. A backup of it stays.
// Rejects the request with std::invalid_argument before starting the task when
// the tag is unknown, or when a snapshot or a backup of it is in progress.
future<tasks::task_id>
start_cluster_clear_snapshot(db::snapshot_ctl&, tasks::task_manager::module_ptr, std::string snapshot_name);

struct backup_manifest_info {
    snapshot_table_entry table_info;
    std::unordered_set<std::string> datacenters;

    uint64_t size;
    uint64_t num_sstables;
    uint64_t num_nodes;
};

struct backup_location_info {
    snapshot_dc_location location;
    std::vector<backup_manifest_info> manifests;
};

future<std::vector<backup_location_info>>
list_backups(sstables::storage_manager&, std::string snapshot_name, std::unordered_multimap<sstring, sstring> ks_tables, std::vector<snapshot_dc_location> locations, abort_source* as = nullptr);

}
