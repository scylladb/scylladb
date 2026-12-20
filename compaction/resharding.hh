/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <vector>

#include "sstables/open_info.hh"
#include "utils/chunked_vector.hh"

namespace compaction {

// The shared sstables (represented by their foreign_sstable_open_info) that are resharded together,
// in a single compaction round.
struct reshard_job {
    std::vector<sstables::foreign_sstable_open_info> info_vec;
    uint64_t bytes_on_disk = 0;
};

// A shared sstable to be resharded, with its resharding group (see compaction_strategy::get_resharding_group()).
struct reshard_candidate {
    int64_t group;
    sstables::foreign_sstable_open_info info;
};

using reshard_candidates = utils::chunked_vector<reshard_candidate>;

// Builds the resharding jobs of a table, one at a time, as shards become free to run them.
//
// A job needs free space for its whole input until it's done, as its input is only deleted then. So a job
// is built with the free space budget, minus the space reserved for the running jobs, and the space for
// its input stays reserved until it's done. The free space left is shared equally among the shards that
// aren't running a job, so that as many shards as possible reshard in parallel. A job is also limited to
// max_sstables_per_job sstables, and stops taking sstables once it reaches a shard's fair share of the
// total work, so that the work is spread over all shards when there's enough free space.
//
// Only sstables of the same resharding group are resharded together. The sstables are sorted on their group,
// and then on their first token, so that a job reshards sstables close to each other in the token space, which
// overlap more, leaving less work to reshape. They're taken in that order: a job takes the next sstables of its
// group as long as they fit in its limits. If not
// even the next sstable fits, it's resharded alone if it fits in the free space left, or if no job is running,
// so that resharding always makes progress. Otherwise, the shard has to wait for a running job to be done.
class reshard_job_builder {
    reshard_candidates _sstables;
    // The next sstable to be resharded.
    size_t _next = 0;
    size_t _max_sstables_per_job;
    unsigned _shard_count;
    uint64_t _fair_share;
    unsigned _running_jobs = 0;
    uint64_t _reserved_bytes = 0;
public:
    reshard_job_builder(reshard_candidates sstables, size_t max_sstables_per_job, unsigned shard_count);

    // Whether all sstables were handed out in jobs.
    bool empty() const noexcept {
        return _next == _sstables.size();
    }

    // Returns the next job, built with the given free space budget, or std::nullopt if the shard has to wait
    // for a running job to be done. Must only be called for a shard that isn't running a job, while there
    // are sstables left.
    std::optional<reshard_job> next_job(uint64_t budget);

    // Releases the space reserved for a job, which is done and whose input was deleted.
    void job_done(uint64_t bytes_on_disk) noexcept;
};

}
