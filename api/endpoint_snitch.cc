/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "locator/snitch_base.hh"
#include "endpoint_snitch.hh"
#include "api/api-doc/endpoint_snitch_info.json.hh"

namespace api {
using namespace seastar::httpd;

void set_endpoint_snitch(http_context& ctx, routes& r, sharded<locator::snitch_ptr>& snitch) {
    httpd::endpoint_snitch_info_json::get_snitch_name.set(r, [&snitch] (const_req req) {
        return snitch.local()->get_name();
    });
}

void unset_endpoint_snitch(http_context& ctx, routes& r) {
    httpd::endpoint_snitch_info_json::get_snitch_name.unset(r);
}

}
