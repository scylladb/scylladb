/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "db/pitr/archive_storage.hh"
#include "db/pitr/backup_period.hh"
#include "db/pitr/base_cut.hh"
#include "db_clock.hh"
#include "dht/token.hh"
#include "locator/host_id.hh"
#include "locator/types.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "sstables/types.hh"
#include "utils/chunked_vector.hh"
#include "utils/small_vector.hh"

/// The bases of continuous backup, as they are in the object storage.
///
/// A base is a snapshot of a table that was uploaded, and that says where in
/// the commitlog of each shard are the writes that it may not have (see
/// base_cut.hh). To restore the table to some time, take the latest base from
/// before this time, and then write again only what the archived commitlog has
/// after it. Without bases, every restore would need the archived commitlog
/// from when the table was created.
///
/// base_scheduler.hh takes the bases. This file is about finding and reading
/// them, and base_loader.hh is about loading their sstables into a new table.
namespace db::pitr {

/// The name of a new base. It has the time, so that the names sort by it.
/// Returns another name each time.
sstring make_base_name(db_clock::time_point now);
/// Whether this is a name that make_base_name() returned.
bool is_base_name(std::string_view name);

/// What decides whether a restore can use the base, and what the new table
/// should be like if it does.
struct base_summary {
    sstring name;
    // The base has every write that a replica had at this time, and possibly
    // doesn't have what was deleted before it. So it can be used only to
    // restore the table to this time or later.
    api::timestamp_type time;
    // The latest write timestamp in the base, if it isn't empty.
    std::optional<api::timestamp_type> max_write_timestamp;
    // A new table with this number of tablets, or fewer, can load the sstables
    // of the base as they are: each of them is inside one tablet.
    size_t max_tablets;
};

/// Where in the archived commitlog a restore that uses a base should begin.
struct base_positions {
    // The nodes that were in the cluster. The base has all that each of them
    // wrote until the cut, and possibly some of what is after it. A node that
    // isn't here or in `left_nodes` joined the cluster after the base.
    std::unordered_map<locator::host_id, commitlog_cut> nodes;
    // The nodes that had already left the cluster. The base has all that they
    // wrote.
    std::unordered_set<locator::host_id> left_nodes;
};

struct base {
    struct sstable {
        sstables::sstable_id id;
        sstring toc_name;
        dht::token first_token;
        dht::token last_token;
        int64_t repaired_at;
        int64_t data_size;
        int64_t index_size;
        // The racks where a replica had this sstable, or the same data, as
        // indexes in base::racks.
        utils::small_vector<uint32_t, 4> racks;
    };

    base_summary summary;
    std::vector<locator::endpoint_dc_rack> racks;
    utils::chunked_vector<sstable> sstables;
    base_positions positions;
};

/// Trying to read the base again will not help: its manifest is missing or
/// damaged.
struct bad_base_error : public std::runtime_error {
    using std::runtime_error::runtime_error;
};

/// A base that could not be loaded into a table, when looking for another base
/// for the same table.
struct bad_base {
    sstring name;
    // Its sstables that are missing or damaged. Older bases may also have them.
    std::unordered_set<sstables::sstable_id> sstables;
    // The table already has this number of tablets.
    size_t tablets;
};

/// Finds the base to use for restoring this table to its state at the time
/// `until`, which is in this period of its backup: the latest one from before
/// this time that doesn't have later writes. If they all have later writes,
/// because the clocks or the timestamps that clients chose were wrong, returns
/// the latest one from before this time. Returns nullopt if there is none.
///
/// If `bad` is given, returns instead the latest base which is older than `bad`
/// and has none of its bad sstables. It may have later writes.
future<std::optional<base_summary>> find_base(const archive_storage& storage, const backup_history& source, const backup_period& period, api::timestamp_type until,
        abort_source& as, const bad_base* bad = nullptr);

/// Like find_base(), but returns the base with this name, which the user chose,
/// also if it has later writes. Throws std::invalid_argument if a restore can't
/// use it.
future<base_summary> find_requested_base(const archive_storage& storage, const backup_history& source, const backup_period& period, api::timestamp_type until,
        const sstring& base_name, abort_source& as);

/// Reads the base with this name of a table that had this name. Throws
/// bad_base_error if it can't be used.
future<base> read_base(const archive_storage& storage, std::string_view keyspace_name, std::string_view table_name, const sstring& base_name, abort_source& as);

/// The path of an sstable's directory, relative to the prefix of the location.
std::string base_sstable_prefix(sstables::sstable_id id);

}
