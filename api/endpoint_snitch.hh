/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "api/api_init.hh"

namespace locator {
struct snitch;
}

namespace api {

void set_endpoint_snitch(http_context& ctx, httpd::routes& r, const locator::snitch&);
void unset_endpoint_snitch(http_context& ctx, httpd::routes& r);

}
