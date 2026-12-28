/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

// C++20 module interface unit for jsoncpp.
//
// jsoncpp's headers include standard library headers (<memory>, <string>,
// ...) textually. Keeping them inside this module's global module fragment
// lets translation units that `import std;` use jsoncpp without also
// including the standard library textually.
//
// Like the rapidjson module, this works around a libstdc++ bug
// (https://gcc.gnu.org/bugzilla/show_bug.cgi?id=129252): in C++26 mode, a
// textual <memory> after `import std;` fails in <bits/indirect.h>.

module;

#include "import_std.hh"

#include <json/json.h>

export module jsoncpp;

export namespace Json {
    // value.h
    using Json::Value;
    using Json::ValueType;
    using Json::objectValue;
    using Json::UInt64;

    // writer.h
    using Json::StreamWriterBuilder;
    using Json::writeString;
    using Json::operator<<;

    // reader.h
    using Json::operator>>;
}
