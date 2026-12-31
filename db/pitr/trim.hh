/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <algorithm>
#include <optional>

#include <seastar/core/future.hh>

#include "mutation/frozen_mutation.hh"
#include "mutation/mutation.hh"
#include "mutation/timestamp.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"

/// Restoring the writes of a table only up to a point in time. A point in time
/// is a write timestamp: a restore to `until` keeps what was written with a
/// timestamp of `until` or earlier.
namespace db::pitr {

/// A range of write timestamps, both ends included.
struct timestamp_range {
    api::timestamp_type min = api::max_timestamp;
    api::timestamp_type max = api::min_timestamp;

    bool empty() const noexcept {
        return min > max;
    }
    void update(api::timestamp_type ts) noexcept {
        if (ts != api::missing_timestamp) {
            min = std::min(min, ts);
            max = std::max(max, ts);
        }
    }
};

/// Returns the range of the write timestamps of all the cells, row markers and
/// tombstones in the mutation. It is empty if the mutation writes nothing.
///
/// The mutation may have a huge number of cells, so this yields. The mutation
/// must stay alive until the returned future resolves.
future<timestamp_range> write_timestamps(const frozen_mutation&);

/// Returns the part of the mutation that was written at `until` or earlier.
///
/// `m` should come from a single write to the table, and not be merged from
/// several ones: besides everything newer than `until`, this drops a tombstone
/// whose timestamp is exactly `until` if the same row also has something with
/// the timestamp `until + 1`. A write that replaces the previous contents of a
/// row or a collection, such as Alternator's PutItem or CQL's `SET m = {...}`,
/// is made of new data and of a tombstone that is older by 1, and doesn't cover
/// the new data. Keeping only the tombstone would lose the previous contents,
/// although at the time `until` they were not replaced yet. A deleted cell is
/// handled like a tombstone here.
///
/// If `after` is given, also drops what was written at `after` or earlier.
///
/// The mutation may have a huge number of rows, so this yields. `m` must stay
/// alive until the returned future resolves.
future<mutation> trim(const mutation& m, api::timestamp_type until, api::timestamp_type after = api::missing_timestamp);

/// Returns what a write to a table did after the time `after`, if it is given,
/// and until the time `until`, as a mutation of
/// `schema`, or nullopt if it did nothing by then. `mapping` describes the
/// columns of the schema version that `fm` uses, which may be different from
/// `schema`: data of columns that `schema` doesn't have is dropped. `fm` and
/// `mapping` must stay alive until the returned future resolves.
future<std::optional<mutation>> unfreeze_until(const frozen_mutation& fm, const column_mapping& mapping,
        schema_ptr schema, api::timestamp_type until, api::timestamp_type after = api::missing_timestamp);

}
