/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/sharded.hh>

#include "schema/schema_fwd.hh"

namespace seastar::http {
struct request;
}

namespace seastar::httpd {
class routes;
}

namespace cql3 {
class query_processor;
}

namespace db::pitr {
class history_uploader;
class replayer;
class restorer;
}

namespace api {

/// /storage_service/continuous_backup/...
void set_continuous_backup(seastar::httpd::routes& r, seastar::sharded<db::pitr::replayer>& replayer,
        seastar::sharded<db::pitr::history_uploader>& history_uploader);
void unset_continuous_backup(seastar::httpd::routes& r);

/// /storage_service/tablets/restorable_range.
void set_restorable_range(seastar::httpd::routes& r, seastar::sharded<cql3::query_processor>& qp);
void unset_restorable_range(seastar::httpd::routes& r);

/// Handles /storage_service/tablets/restore with the parameter point_in_time.
/// Returns the id of the new table, which is also the id of the restore's task.
seastar::future<table_id> restore_to_point_in_time(seastar::http::request& req, seastar::sharded<db::pitr::restorer>& restorer, cql3::query_processor& qp);

}
