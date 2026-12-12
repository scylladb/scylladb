/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "api_init.hh"

namespace gms {

class endpoint_state;
class gossiper;

}

namespace api {

/// Stream the body of GET /failure_detector/endpoints/states/{addr} to the given output stream, then close it.
/// Writes each application state value in small pieces, so that no allocation grows with its size.
future<> write_endpoint_state(gms::endpoint_state state, output_stream<char>&& out);

void set_failure_detector(http_context& ctx, httpd::routes& r, gms::gossiper& g);
void unset_failure_detector(http_context& ctx, httpd::routes& r);

}
