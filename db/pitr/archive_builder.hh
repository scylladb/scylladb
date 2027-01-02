/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <optional>
#include <span>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include "db/commitlog/replay_position.hh"
#include "db/data_key_provider.hh"
#include "db/pitr/archive_format.hh"
#include "mutation/timestamp.hh"
#include "seastarx.hh"

/// Makes what goes into the objects of the archived commitlog, from the
/// commitlog's segments.
///
/// A segment isn't archived as it is, because it has the writes of all the
/// tables, in the order in which they were written. This code reads parts of
/// segments, keeps only the writes of the tables that are archived, groups them
/// by table, and makes from them parts of objects in the format of
/// archive_format.hh. When to do this, which parts to put together in one
/// object, and where to store it, is up to the caller.

namespace db {
class extensions;
}

namespace db::pitr {

/// A part of a commitlog segment that has to be archived.
struct commitlog_range {
    segment_id_type segment;
    // What commitlog::read_log_file_range() accepts.
    uint64_t begin;
    uint64_t end;
    // The segment's synced size isn't known, because it was written before the
    // node started, so `end` is the size of the file. The entries may end
    // before it, as in a replay.
    bool unknown_end = false;
    // The entries before this offset were already archived. They are read only
    // because later entries may use the schemas that are in them.
    uint64_t archived_until = 0;
};

/// How to archive the writes of a table.
struct section_key {
    // Null if the table isn't encrypted.
    lw_shared_ptr<const data_key> key;
};

struct archive_builder_config {
    // Which writes to a table are archived: those with a timestamp before the
    // returned one. None if it is unset.
    std::function<std::optional<api::timestamp_type>(table_id)> archive_before;
    // Called once in each call of build_archive_parts() for each table with
    // writes to archive. If it isn't known whether the table is encrypted, it
    // returns nullopt, and then the writes aren't archived.
    std::function<future<std::optional<section_key>>(table_id)> find_key;
    // Where the segment's file is now. It may be moved until it is opened.
    std::function<future<sstring>(segment_id_type)> segment_path;
    // Called with the parts that reached max_part_size, one by one, in order.
    // Reading waits for it, so that only one such part is in memory.
    std::function<future<>(archive_part)> store;
    const db::extensions* extensions = nullptr;
    size_t max_part_size = 16 << 20;
    // How much of the commitlog to read before returning.
    uint64_t max_read = 128 << 20;
};

struct archive_builder_result {
    // How many of the ranges were done, at least one: everything in them was
    // given to store(), or is in `rest`.
    size_t done = 0;
    // What is left after the parts that were given to store(). May have no
    // sections.
    archive_part rest;
};

/// Reads the writes in the given ranges, and makes parts of archive objects from
/// those of the tables that are archived. A part can have writes from several
/// segments.
///
/// The ranges must all be of segments that the same shard wrote, in the order
/// they were written, and an oversized entry must have all its parts in them or
/// none, as in the result of commitlog::synced_segments().
///
/// It stops after config.max_read, but not in the middle of an oversized entry,
/// so the next call can start from the following range. If it fails, none of the
/// ranges is done.
future<archive_builder_result> build_archive_parts(const archive_builder_config& config, std::span<const commitlog_range> ranges);

}
