/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "idl/uuid.idl.hh"

namespace service {

struct tablet_operation_alternator_export_result {
    sstring data_file_key;
    sstring etag;
    sstring md5;
    int64_t item_count;
    int64_t size_bytes;
    sstring failure_code;
    sstring failure_message;
};

struct alternator_export_finalize_result {
    sstring manifest_key;
    sstring failure_code;
    sstring failure_message;
};

}

// Exports one tablet of an Alternator table to S3, see topology_coordinator.
verb [[cancellable]] alternator_export_tablet (raft::server_id dst_id, locator::global_tablet_id gid, utils::UUID export_id) -> service::tablet_operation_alternator_export_result;
// Writes the manifests of an Alternator export to S3 whose tablets were all exported.
verb [[cancellable]] alternator_export_finalize (raft::server_id dst_id, utils::UUID export_id) -> service::alternator_export_finalize_result;
