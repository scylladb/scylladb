/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "dht/token.hh"
#include "schema/schema_fwd.hh"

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

// Adds to `result` the routing information the driver needs for the tablet
// that owns `token`, for TABLETS_ROUTING_V1 or TABLETS_ROUTING_V2. Call it once
// the statement is done, so the information is about the tablet as it is then.
// Adds none if the table has been dropped by then.
void add_routing_info(cql_transport::messages::result_message& result, const schema& s, dht::token token,
        const service::query_state& qs, const query_options& options);

}
