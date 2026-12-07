/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "api_init.hh"
#include "gms/endpoint_state.hh"

namespace gms {

class gossiper;

}

namespace api {

/// The state of one endpoint, as GET /failure_detector/endpoints reports it.
struct endpoint_state_info {
    gms::endpoint_state state;
    bool is_alive;
};

/// Stream the body of GET /failure_detector/endpoints to the given output stream, then close it.
/// Writes each application state value in small pieces, so that no allocation grows with its size.
future<> write_endpoint_states(std::vector<endpoint_state_info> endpoints, output_stream<char>&& out);

void set_failure_detector(http_context& ctx, httpd::routes& r, gms::gossiper& g);
void unset_failure_detector(http_context& ctx, httpd::routes& r);

}
