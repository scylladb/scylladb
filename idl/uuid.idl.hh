/*
 * Copyright 2016-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
import utils.uuid;
#include "schema/schema_fwd.hh"
#include "query/query_id.hh"
import locator.host_id;
#include "tasks/types.hh"
#include "service/session.hh"

namespace utils {
class UUID final {
    int64_t get_most_significant_bits();
    int64_t get_least_significant_bits();
};
}

class tasks::task_id final {
    utils::UUID uuid();
};

class table_id final {
    utils::UUID uuid();
};

class table_schema_version final {
    utils::UUID uuid();
};

class query_id final {
    utils::UUID uuid();
};

namespace locator {

class host_id final {
    utils::UUID uuid();
};

} // namespace locator

