/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "raft/raft.hh"
#include "idl/uuid.idl.hh"
#include "idl/raft_storage.idl.hh"
#include "idl/storage_service.idl.hh"
#include "idl/streaming.idl.hh"
#include "mutation/timestamp.hh"
#include "service/strong_consistency/snapshot_state.hh"

namespace service {
namespace strong_consistency {

struct truncate_record {
    api::timestamp_type truncated_at;
    utils::UUID last_truncate_request_id;
    raft::index_t truncate_index;
};

struct raft_seal {
    raft::index_t idx;
    api::timestamp_type ts;
};

struct snapshot_request {
    raft::group_id group_id;
    raft::index_t idx;
    streaming::file_stream_id ops_id;
    locator::host_id target_host;
    seastar::shard_id target_shard;
    raft::index_t applied_idx;
};

struct snapshot_state {
    service::strong_consistency::truncate_record truncate;
    std::vector<service::strong_consistency::raft_seal> seals;
    std::optional<service::strong_consistency::raft_seal> promoted_seal;
    table_schema_version schema_version;
    bool optimized;
};

} // namespace strong_consistency
} // namespace service
