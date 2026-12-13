/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <string_view>

// Kept out of cluster_config_registry.hh, which most of the tree includes.
namespace db::cluster_config_registry::option_name {

inline constexpr std::string_view cql_response_compression_threshold_in_bytes = "cql_response_compression_threshold_in_bytes";

}
