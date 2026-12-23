/*
 * Copyright (C) 2023-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "api/api_init.hh"

namespace api {

void set_service_levels(http_context& ctx, httpd::routes& r, cql_transport::controller& ctl, sharded<cql3::query_processor>& qp);
void unset_service_levels(http_context& ctx, httpd::routes& r);
// Call once, after unset_service_levels().
future<> wait_for_service_levels_requests();

}
