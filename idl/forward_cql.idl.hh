/*
 * Copyright 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "message/messaging_service.hh"
#include "idl/consistency_level.idl.hh"
#include "idl/paging_state.idl.hh"
#include "idl/storage_service.idl.hh"
#include "idl/client_state.idl.hh"

namespace cql3 {

struct dialect {
    bool duplicate_bind_variable_names_refer_to_same_variable;
    unsigned max_relations_in_where_clause;
    bool in_bind_variable_name_uses_uppercase_operator [[version 2026.4]] = true;
    unsigned max_type_nesting [[version 2027.1]] = 32;
};

}

namespace cql_transport {

struct forward_cql_execute_request {
    // Raw CQL wire-format request body (EXECUTE or QUERY frame body)
    bytes request_buffer;
    // The opcode of the request (EXECUTE or QUERY)
    uint8_t opcode;
    // Protocol version and dialect for parsing
    uint8_t cql_version;
    cql3::dialect dialect;
    // Forwarded client state (keyspace, user, timeouts, extensions)
    service::forwarded_client_state client_state;
    std::optional<tracing::trace_info> trace_info;
    // Cached PK function call values (e.g. now(), uuid()) that must stay
    // consistent across forwarding hops.
    std::unordered_map<uint8_t, bytes_opt> cached_fn_calls;
    // The request's deadline by the forwarding node's wall clock.
    std::optional<db_clock::time_point> deadline [[version 2027.1]];
    // The rest of the cached PK function call values, whose keys don't fit in
    // cached_fn_calls: those of the later statements of a BATCH.
    std::unordered_map<uint32_t, bytes_opt> batch_cached_fn_calls [[version 2027.1]];
};

enum class forward_cql_status : uint8_t {
    success = 0,
    error = 1,
    prepared_not_found = 2,
    redirect = 3,
};

struct forward_cql_execute_response {
    cql_transport::forward_cql_status status;
    // Raw CQL wire-format response body (includes result, warnings, custom_payload)
    bytes response_body;
    uint8_t response_flags;
    // If status == prepared_not_found, we know the prepared_id of the statement,
    // so to avoid parsing the request again, we return it back.
    bytes prepared_id;
    // If status == redirect, we already found the leader to redirect to while
    // trying to execute the request, so we include it here.
    locator::host_id target_host;
    unsigned target_shard;
    // Optional timeout for read_failure_exception_with_timeout - the coordinator
    // should call sleep_until_timeout_passes() before returning the response
    std::optional<seastar::lowres_clock::time_point> timeout;
};

// Request to prepare a CQL statement on a remote node
struct forward_cql_prepare_request {
    utils::chunked_string query_string;
    service::forwarded_client_state client_state;
    std::optional<tracing::trace_info> trace_info;
    cql3::dialect dialect;
    // Protocol version to encode a failed preparation as a CQL ERROR response.
    uint8_t cql_version;
};

// CQL ERROR response for a statement that failed to prepare on the target node
struct forward_cql_prepare_error {
    bytes response_body;
    uint8_t response_flags;
};

verb [[with_client_info, with_timeout]] forward_cql_execute (unsigned shard, cql_transport::forward_cql_execute_request req [[ref]]) -> cql_transport::forward_cql_execute_response;

// Prepare a CQL statement on a remote node
verb [[with_client_info, with_timeout]] forward_cql_prepare (cql_transport::forward_cql_prepare_request req [[ref]]) -> bytes, std::optional<cql_transport::forward_cql_prepare_error>;

}
