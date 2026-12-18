/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/gate.hh>
#include <seastar/util/bool_class.hh>

namespace compaction {
    class compaction_manager;
    class compaction_group_view;
    class compaction_state;

// Whether to also fence the sstables of the view, see compaction_state::compaction_fence_counter.
using fence_compaction = seastar::bool_class<class fence_compaction_tag>;

class compaction_reenabler {
    compaction_manager& _cm;
    compaction::compaction_group_view* _table;
    // Null if compaction was not disabled, because the manager is stopped (see the constructor),
    // or if moved from.
    compaction::compaction_state* _compaction_state = nullptr;
    seastar::gate::holder _holder;
    fence_compaction _fence;

public:
    compaction_reenabler(compaction_manager&, compaction::compaction_group_view&, fence_compaction fence = fence_compaction::no);
    compaction_reenabler(compaction_reenabler&&) noexcept;

    ~compaction_reenabler();

    compaction::compaction_group_view* compacting_table() const noexcept {
        return _table;
    }
};

}
