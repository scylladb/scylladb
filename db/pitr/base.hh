/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <string_view>

#include <seastar/core/sstring.hh>

#include "db_clock.hh"
#include "seastarx.hh"

/// The bases of continuous backup, as they are in the object storage.
///
/// A base is a snapshot of a table that was uploaded, and that says where in
/// the commitlog of each shard are the writes that it may not have (see
/// base_cut.hh). To restore the table to some time, take the latest base from
/// before this time, and then write again only what the archived commitlog has
/// after it. Without bases, every restore would need the archived commitlog from
/// when the table was created.
///
/// base_scheduler.hh takes the bases, and this file has their names.
namespace db::pitr {

/// The name of a new base. It has the time, so that the names sort by it.
/// Returns another name each time.
sstring make_base_name(db_clock::time_point now);
/// Whether this is a name that make_base_name() returned.
bool is_base_name(std::string_view name);

}
