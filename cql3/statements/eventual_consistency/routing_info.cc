/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "cql3/statements/eventual_consistency/routing_info.hh"

#include "cql3/query_options.hh"
#include "replica/database.hh"
#include "service/query_state.hh"
#include "transport/cql_protocol_extension.hh"

namespace cql3::statements::eventual_consistency {

std::optional<locator::tablet_routing_info_v2> tablet_routing_info_v2_for(const schema& s, dht::token token,
        const service::query_state& qs, const query_options& options) {
    // Only EXECUTE and BATCH requests carry a block.
    const auto block = options.get_tablet_version_block();
    if (!block || !qs.get_client_state().is_protocol_extension_set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL)) {
        return std::nullopt;
    }
    // The statement may have run for a while, and the table may be gone by now.
    const replica::table* table = s.maybe_table();
    if (!table) {
        return std::nullopt;
    }
    return table->tablet_routing_info_v2_for(token, *block);
}

}
