/*
 * Copyright 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "utils/log.hh"
#include "alternator/auth.hh"
#include <fmt/format.h>

namespace alternator {

// Currently unused, but Scylla refuses to start if its options set the log
// level of a logger which doesn't exist, so removing it can break users.
static logging::logger alogger("alternator-auth");

std::expected<lw_shared_ptr<const auth::cache::role_record>, api_error> find_login_role(const auth::service& auth_service, std::string_view role_name) {
    auto role = auth_service.get_cached_role(role_name);
    if (!role) {
        return std::unexpected(api_error::unrecognized_client(fmt::format("User not found: {}", role_name)));
    }
    if (!role->can_login) {
        // This is a valid role name, but has "login=False" so should not be
        // usable for authentication (see #19735).
        return std::unexpected(api_error::unrecognized_client(fmt::format("Role {} has login=false so cannot be used for login", role_name)));
    }
    return role;
}

}
