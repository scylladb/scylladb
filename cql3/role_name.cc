/*
 * Copyright (C) 2017-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

module;

import std.compat;
#include <cctype>

module scylla:cql3.role_name_impl;

import :cql3.role_name;
import :seastarx;

namespace cql3 {

role_name::role_name(sstring name, preserve_role_case p) : _name(std::move(name)) {
    if (p == preserve_role_case::no) {
        std::transform(_name.begin(), _name.end(), _name.begin(), [](unsigned char c){ return std::tolower(c); });
    }
}

std::ostream& operator<<(std::ostream& os, const role_name& r) {
    os << r.to_string();
    return os;
}

}
