/*
 * Copyright 2019-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <expected>
#include <string_view>
#include "alternator/error.hh"
#include "auth/service.hh"

namespace alternator {

// Find the role which a request wants to authenticate as. Returns an error if
// this role doesn't exist, or has LOGIN = false. The role is taken from
// auth::cache, which each node updates when it learns of a change to a role, so
// a new password or LOGIN = false also stops a client which is already using
// this role.
std::expected<lw_shared_ptr<const auth::cache::role_record>, api_error> find_login_role(const auth::service& auth_service, std::string_view role_name);

}
