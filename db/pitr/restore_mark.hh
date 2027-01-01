/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/sstring.hh>

#include "seastarx.hh"

class schema;

namespace db::pitr {

/// A tag in the schema of a table that a point-in-time restore is filling. The
/// end of the restore removes it. Its value is a JSON object with the options
/// that the table gets at that time, because it can't have them earlier. For
/// example: {"tombstone_gc": {"mode": "immediate"}}. It also has the
/// indexes and the names of the views that are built at the end of the restore.
extern const sstring RESTORING_TAG_KEY;

/// Whether the table is being restored. Until the restore ends the table has
/// only a part of its data, so users can't use it. CQL checks this when a
/// statement is prepared, and not when it is executed (except for TRUNCATE).
/// Alternator checks it in each request, with the cached
/// replica::table::is_being_restored().
bool is_being_restored(const schema& s);

/// Throws if the table is being restored.
void check_not_being_restored(const schema& s);

}
