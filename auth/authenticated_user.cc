/*
 * Copyright (C) 2016-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

module;

import std;

module scylla:auth.authenticated_user_impl;

import :auth.authenticated_user;
import :seastarx;

namespace auth {

authenticated_user::authenticated_user(std::string_view name)
        : name(sstring(name)) {
}

static const authenticated_user the_anonymous_user{};

const authenticated_user& anonymous_user() noexcept {
    return the_anonymous_user;
}

}
