/*
 * Copyright (C) 2023-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/shared_ptr.hh>
#include <seastar/util/bool_class.hh>

#include "dht/i_partitioner_fwd.hh"

namespace compaction {

class compaction_group_view;
class strategy_control;
struct compaction_state;

using owned_ranges_ptr = seastar::lw_shared_ptr<const dht::token_range_vector>;
using throw_if_stopping = seastar::bool_class<struct throw_if_stopping_tag>;

} // namespace compaction
