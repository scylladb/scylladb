/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "db/pitr/node_object.hh"

#include <fmt/format.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/iostream.hh>
#include <seastar/util/closeable.hh>
#include <seastar/util/short_streams.hh>

#include "sstables/object_storage_client.hh"
#include "utils/log.hh"
#include "utils/rjson.hh"

namespace db::pitr {

static std::string key_prefix(const location& loc) {
    return archive_key(loc, "nodes/");
}

std::string node_object_key(const location& loc, locator::host_id host) {
    return fmt::format("{}{}", key_prefix(loc), host);
}

std::string to_json(const node_object& object, unsigned shards) {
    auto doc = rjson::empty_object();
    rjson::add(doc, "version", rjson::value(json_format_version));
    rjson::add(doc, "dc", rjson::from_string(object.dc));
    rjson::add(doc, "rack", rjson::from_string(object.rack));
    rjson::add(doc, "shards", rjson::value(shards));
    rjson::add(doc, "archived_until_ms", rjson::value(int64_t(object.archived_until.time_since_epoch().count())));
    return rjson::print(doc);
}


}
