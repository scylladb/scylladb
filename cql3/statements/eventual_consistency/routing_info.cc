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
#include "utils/overloaded_functor.hh"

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

statement_routing_info statement_routing_info_for(const schema& s, dht::token token,
        const service::query_state& qs, const query_options& options) {
    const auto& client_state = qs.get_client_state();
    if (client_state.is_protocol_extension_set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V2_EXPERIMENTAL)) {
        if (auto info = tablet_routing_info_v2_for(s, token, qs, options)) {
            return std::move(*info);
        }
        return std::monostate{};
    }
    if (!client_state.is_protocol_extension_set(cql_transport::cql_protocol_extension::TABLETS_ROUTING_V1)) {
        return std::monostate{};
    }
    // The table may be gone by now, as above.
    const replica::table* table = s.maybe_table();
    if (!table) {
        return std::monostate{};
    }
    if (auto info = table->tablet_routing_info_for(token, client_state.get_original_shard())) {
        return std::move(*info);
    }
    return std::monostate{};
}

void add_statement_routing_info(cql_transport::messages::result_message& result, statement_routing_info info) {
    std::visit(overloaded_functor{
        [] (std::monostate) {},
        [&] (locator::tablet_routing_info& v1) { result.add_tablet_info(std::move(v1)); },
        [&] (locator::tablet_routing_info_v2& v2) { result.add_tablet_info_v2(std::move(v2)); },
    }, info);
}

}
