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

#include <functional>
#include "dht/i_partitioner_fwd.hh"

class mutation_reader;

namespace compaction {

class compaction_group_view;
class strategy_control;
struct compaction_state;

using owned_ranges_ptr = seastar::lw_shared_ptr<const dht::token_range_vector>;

// Whether a major compaction postpones, while it runs, the regular compactions
// of the shard - in all tables - which merge fewer sstables than it does (see
// compaction_manager::can_register_compaction()).
using postpone_smaller_compactions = seastar::bool_class<struct postpone_smaller_compactions_tag>;

// Whether a major compaction waits for the shard's only slot for maintenance
// operations, which it then holds until it ends (see
// compaction_manager::_maintenance_ops_sem).
using take_maintenance_slot = seastar::bool_class<struct take_maintenance_slot_tag>;

// Wraps the reader of a compaction's input, which merges all its sstables, in
// a reader which drops part of the data: the compaction then doesn't write it
// to its output. Only for data which may be lost, such as a cache's: dropping
// data writes no tombstone, so older versions of it, in sstables which aren't
// compacted, come back. The data isn't compacted yet, so the wrapped reader
// also returns data which tombstones that it returns delete.
//
// The reader may fail with a compaction_stopped_exception, to stop the
// compaction: as when a user stops it, the input sstables which it already
// released stay replaced by its complete output sstables, and the others stay
// as they were. The reader must not end its stream early instead: the
// compaction would then delete all its input.
using input_filter = std::function<mutation_reader(mutation_reader)>;

// How a major compaction differs from one which the user asks for.
struct major_compaction_options {
    postpone_smaller_compactions postpone = postpone_smaller_compactions::yes;
    take_maintenance_slot take_slot = take_maintenance_slot::yes;
    // If set, it also makes the compaction release its input sstables as it
    // reads them, rather than as it writes its output (see
    // compaction_descriptor::filter).
    input_filter filter;
};

} // namespace compaction
