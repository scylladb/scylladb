/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <seastar/util/bool_class.hh>
#include "seastarx.hh"

namespace service {
class storage_proxy;

// Per-request flag that restricts query execution to the local node only
// by filtering out all non-local replicas. Standard consistency level rules apply:
// if the local node alone cannot satisfy the requested CL, an exception is thrown.
using node_local_only = bool_class<class node_local_only_tag>;

// Callers that read coordinator_query_result::last_replicas pass yes. query_pager passes yes
// so its next page goes to the same replicas. With no, query_singular() leaves last_replicas
// empty; query_partition_key_range() fills last_replicas either way.
using want_last_replicas = bool_class<class want_last_replicas_tag>;
}
