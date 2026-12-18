/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

/*
 * Modified by ScyllaDB
 * Copyright (C) 2018-present ScyllaDB
 */
#pragma once

namespace locator::gce_snitch {

static constexpr const char* ZONE_NAME_QUERY_REQ = "/computeMetadata/v1/instance/zone";
static constexpr const char* GCE_QUERY_SERVER_ADDR = "metadata.google.internal";
static constexpr int GCE_API_CALL_RETRIES = 10;

} // namespace locator::gce_snitch
