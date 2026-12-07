/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>

#include "dht/token.hh"
#include "locator/tablet_types.hh"

class schema;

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

}
