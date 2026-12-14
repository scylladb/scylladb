/*
 * Copyright (C) 2017-present ScyllaDB
 *
 * Modified by ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.1 and Apache-2.0)
 */

export module cql3.role_name;

import std.compat;
import seastarx;

// Attached to the global module: ordinary translation units define what
// this declares.
export extern "C++" {

namespace cql3 {

enum class preserve_role_case { yes, no };

class role_name final {
    sstring _name;

public:
    role_name(sstring name, preserve_role_case);

    std::string_view to_string() const noexcept {
        return _name;
    }
};

std::ostream& operator<<(std::ostream&, const role_name&);

}

} // export
