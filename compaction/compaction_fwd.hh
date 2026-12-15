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

// Whether a major compaction postpones, while it runs, the regular compactions
// of the shard - in all tables - which merge fewer sstables than it does (see
// compaction_manager::can_register_compaction()).
using postpone_smaller_compactions = seastar::bool_class<struct postpone_smaller_compactions_tag>;

// How a major compaction differs from one which the user asks for.
struct major_compaction_options {
    postpone_smaller_compactions postpone = postpone_smaller_compactions::yes;
};

} // namespace compaction
