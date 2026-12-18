/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <vector>

#include <seastar/core/future.hh>

#include "sstables/open_info.hh"
#include "utils/chunked_vector.hh"

namespace compaction {

// Describes a resharding job: the shared sstables (represented by their foreign_sstable_open_info)
// that are resharded together, in a single compaction round.
struct reshard_job {
    std::vector<sstables::foreign_sstable_open_info> info_vec;
    // Shards owning all of the job's sstables, one of which will run the job.
    std::vector<shard_id> owners;
    uint64_t bytes_on_disk = 0;
    uint64_t uncompressed_data_size = 0;
};

// A table with many shared sstables and little free space can need many jobs.
using reshard_jobs = utils::chunked_vector<reshard_job>;

// Packs the shared sstables to be resharded into jobs. A job is limited to max_job_size bytes on disk, and to
// max_sstables_per_job sstables, but an sstable bigger than max_job_size is resharded alone. The sstables of a job
// must have a common owner shard, which will run the job.
//
// Every job writes an output run to every shard owning its data, so resharding should produce as few jobs as
// possible, but enough for all shards to reshard in parallel. So the sstables are split into as many jobs as the
// shards their size is a fair share of the work for, and more only if the limits above require. The sstables are
// sorted on descending size, and each is added to the smallest job it fits in, which balances the jobs.
seastar::future<reshard_jobs>
make_reshard_jobs(utils::chunked_vector<sstables::foreign_sstable_open_info> source, uint64_t max_job_size, size_t max_sstables_per_job, uint64_t fair_share);

}
