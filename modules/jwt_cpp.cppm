/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// C++20 module interface unit for cpp-jwt.
//
// cpp-jwt's headers include standard library headers (<memory>, <string>,
// ...) textually. Keeping them inside this module's global module fragment
// lets translation units that `import std;` use cpp-jwt without also
// including the standard library textually.
//
// Like the rapidjson module, this works around a libstdc++ bug
// (https://gcc.gnu.org/bugzilla/show_bug.cgi?id=129252): in C++26 mode, a
// textual <memory> after `import std;` fails in <bits/indirect.h>.

module;

#include "import_std.hh"

// Use cpp-jwt's bundled nlohmann/json rather than a system one.
#define CPP_JWT_USE_VENDORED_NLOHMANN_JSON
#include <jwt/jwt.hpp>

export module jwt_cpp;

export namespace jwt {
    using jwt::jwt_object;
}

export namespace jwt::params {
    using jwt::params::algorithm;
    using jwt::params::secret;
    using jwt::params::headers;
    using jwt::params::payload;
}
