/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <variant>

#include "dht/token.hh"
#include "locator/tablet_types.hh"

class schema;

namespace cql_transport::messages {
class result_message;
}

namespace service {
class query_state;
}

namespace cql3 {
class query_options;
}

namespace cql3::statements::eventual_consistency {

// The TABLETS_ROUTING_V2 routing information for the tablet that owns `token`.
// There's none if the request carries no tablet version block, if the block
// matches the version of the tablet, or if the table has been dropped.
std::optional<locator::tablet_routing_info_v2> tablet_routing_info_v2_for(const schema& s, dht::token token,
        const service::query_state& qs, const query_options& options);

// Routing information for the response to a single statement: for
// TABLETS_ROUTING_V1 or TABLETS_ROUTING_V2, whichever the driver uses, or none.
using statement_routing_info = std::variant<std::monostate, locator::tablet_routing_info, locator::tablet_routing_info_v2>;

// The routing information the driver needs for the tablet that owns `token`.
// There's none if the driver doesn't need any, or if the table has been dropped.
statement_routing_info statement_routing_info_for(const schema& s, dht::token token,
        const service::query_state& qs, const query_options& options);

// Adds `info` to the response, if there's any.
void add_statement_routing_info(cql_transport::messages::result_message& result, statement_routing_info info);

}
