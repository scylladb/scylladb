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
#include "transport/messages/result_message_base.hh"

namespace cql3::statements::eventual_consistency {

void add_routing_info(cql_transport::messages::result_message& result, const schema& s, dht::token token,
        const service::query_state& qs, const query_options& options) {
    // The table may have been dropped during the statement.
    const replica::table* table = s.maybe_table();
    if (!table) {
        return;
    }
    const auto& client_state = qs.get_client_state();
    if (client_state.is_protocol_extension_set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL)) {
        // Only EXECUTE requests carry a tablet version block.
        if (const auto block = options.get_tablet_version_block()) {
            if (auto info = table->tablet_routing_info_v2_for(token, *block)) {
                result.add_tablet_info_v2(std::move(*info));
            }
        }
    } else if (client_state.is_protocol_extension_set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1)) {
        if (auto info = table->tablet_routing_info_for(token, client_state.get_original_shard())) {
            result.add_tablet_info(std::move(*info));
        }
    }
}

}
