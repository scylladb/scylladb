/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/restore_mark.hh"

#include <fmt/format.h>

#include "db/tags/utils.hh"
#include "exceptions/exceptions.hh"
#include "schema/schema.hh"

namespace db::pitr {

const sstring RESTORING_TAG_KEY("system:restoring");

bool is_being_restored(const schema& s) {
    return db::find_tag(s, RESTORING_TAG_KEY).has_value();
}

void check_not_being_restored(const schema& s) {
    if (is_being_restored(s)) {
        throw exceptions::invalid_request_exception(fmt::format(
                "Table {}.{} is being restored, and can't be used until the restore ends. "
                "See its status in system.table_restores", s.ks_name(), s.cf_name()));
    }
}

}
