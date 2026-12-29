/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "continuous_backup.hh"

#include "api/api.hh"
#include "api/api-doc/storage_service.json.hh"
#include "db/pitr/archiver.hh"

namespace api {

namespace ss = httpd::storage_service_json;
using namespace json;
using namespace seastar::httpd;

void set_continuous_backup(routes& r, sharded<db::pitr::archiver>& archiver) {
    ss::continuous_backup_sync.set(r, [&archiver] (std::unique_ptr<http::request>) -> future<json_return_type> {
        co_await archiver.local().sync_node();
        co_return json_void();
    });
}

void unset_continuous_backup(routes& r) {
    ss::continuous_backup_sync.unset(r);
}

}
