/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/sharded.hh>

namespace seastar::httpd {
class routes;
}

namespace db::pitr {
class archiver;
}

namespace api {

void set_continuous_backup(seastar::httpd::routes& r, seastar::sharded<db::pitr::archiver>& archiver);
void unset_continuous_backup(seastar::httpd::routes& r);

}
