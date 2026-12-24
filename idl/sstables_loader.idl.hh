/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/chunked_vector.hh"

class restore_result {
};

class manifest_summary {
    uint64_t tablet_count;
    uint64_t nr_sstables;
};

verb [[cancellable]] restore_tablet (raft::server_id dst_id, locator::global_tablet_id gid) -> restore_result;

// Sent by the node that handles a tablet-aware restore request to a node of `datacenter`, which
// can access the backup location of that datacenter. The receiver reads the manifests and fills
// system_distributed.snapshot_sstables from them.
verb [[]] load_snapshot_manifests (sstring keyspace, sstring table, sstring snapshot_name, sstring datacenter, sstring endpoint, sstring bucket, sstring prefix, utils::chunked_vector<sstring> manifests) -> manifest_summary;
